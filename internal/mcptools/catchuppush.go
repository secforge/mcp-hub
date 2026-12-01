package mcptools

import (
	"github.com/secforge/harness-transport/deliver"

	"fmt"
	"strings"
	"time"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/wire"
)

// Catching up by PUSH exists because the pull contract and the push
// harness want opposite things.
//
// hub_catch_up returns exactly one message per call, deliberately: a
// returned message can never hide beside another one, and the terminator
// is unambiguous. That is right for a model that has to ask. It is wrong
// for a model whose harness already takes deliveries — there, twenty
// unread messages meant twenty tool calls and twenty turns, each carrying
// one message the model could simply have been handed.
//
// So in push mode the model asks ONCE and the backlog is delivered the
// way live traffic is: one push per message, oversized bodies spilled to
// a file exactly as they are live, and a closing message saying what
// happened and what to do next. The per-call contract is unchanged for
// everyone else.
const (
	// catchUpPushBudget caps one run. The figure is the delivery budget's
	// own window, for the reason that budget exists: a receiver that
	// stopped participating had absorbed roughly 1.3 MB, and a backlog is
	// the one place where that much arrives at once without anyone
	// choosing it. Past this the run stops and says so rather than
	// spending the rest of the reader's attention unasked.
	catchUpPushBudget = 500 * 1024
	// catchUpPushMaxMessages bounds a run by count as well as by bytes.
	// Two limits because the evidence cannot separate which exhausted the
	// receiver — 1.29 MB over four messages killed one, 1.00 MB in a
	// single message did not kill another.
	catchUpPushMaxMessages = 200
	// NO catchUpPushFetchTimeout. One was declared here and never used —
	// the fetch waits hubconn.AckWaitTimeout like every other request —
	// so the file documented a 30s bound that did not exist. A constant
	// nobody reads is a claim about behaviour, and this one was false.
	// Removed rather than wired up: the walk's per-request bound belongs
	// with every other request's, not as a second number here that has
	// to be kept in agreement with it. Pointed out by an external
	// reviewer, 2026-09-20.
)

// catchUpWant is how much of the backlog the model asked for. It can
// only ever ask for LESS.
//
// The model knows something this code does not — how much room it has
// left, and whether it wants the whole backlog or a look at the next
// few. So it may lower either limit. It may not raise them: the ceiling
// is what stops a backlog spending a reader's whole remaining attention
// in one run, and a limit the reader can raise is not a ceiling. Asking
// for more than the cap gets the cap, silently on the model's side but
// stated in the closing message, so the number it reads is the one that
// applied.
type catchUpWant struct {
	Messages int
	KB       int
	// OlderBefore, when set, is where a seek with no position started;
	// the closing message says the history before it was not read.
	OlderBefore string
	// OlderIsGap says that history was recorded as a gap.
	OlderIsGap bool
	// Auto says this client started the run by itself, after a
	// reconnect, rather than the reader asking for it.
	Auto bool
}

// autoCatchUpKey marks the context of a catch-up this client starts by
// itself.
type autoCatchUpKey struct{}

// limits resolves a request against the hard caps.
func (w catchUpWant) limits() (messages, bytes int) {
	messages, bytes = catchUpPushMaxMessages, catchUpPushBudget
	if w.Messages > 0 && w.Messages < messages {
		messages = w.Messages
	}
	if w.KB > 0 && w.KB*1024 < bytes {
		bytes = w.KB * 1024
	}
	return messages, bytes
}

// catchUpResult is what one push run did, for the closing message.
type catchUpResult struct {
	// Delivered counts messages, and Deliveries what they went out as: a
	// run of presence entries is several messages in one delivery.
	Delivered  int
	Deliveries int
	// Folded counts joins, leaves and own messages folded into the notice about an
	// automatic reconnect rather than delivered on their own.
	Folded int
	// Repeated counts those of them an earlier notice already showed.
	Repeated int
	// OwnSkipped counts echoes of this connection\'s own sends not
	// delivered as messages; each is shown as one line.
	OwnSkipped int
	// OwnAfter holds those lines for own messages after the last delivery,
	// for the closing message.
	OwnAfter []string
	// PresenceSkipped counts joins, leaves and member lists left out
	// because the reader did not ask for them.
	PresenceSkipped int
	Bytes           int
	CaughtUp        bool
	// OlderBefore and OlderIsGap are want's, for the closing message.
	OlderBefore string
	OlderIsGap  bool
	StoppedBy   string
	Err         error
}

// runCatchUpPush walks the backlog and pushes each message, stopping at
// the budget or when the server says there is nothing further.
//
// Runs on its own goroutine: the tool call returns immediately, because
// the delivery is the point rather than the answer. Everything it learns
// goes to the model the same way a live message does.
func (s *session) runCatchUpPush(conn *hubconn.Conn, id connstore.Target, anchor wire.Anchor,
	want catchUpWant) {
	if s.agent != nil {
		s.agent.announcedBefore(s)
	}
	if free, _ := s.hub.gate().budget.Free(); free <= 1 {
		// No room for even one message: a run now would only report that
		// it delivered nothing, once per conversation, into a window the
		// pause notice already says is full. It starts by itself instead
		// once a confirm frees room.
		s.deferCatchUp(conn, id, anchor, want)
		return
	}
	res := s.walkCatchUpPush(conn, id, anchor, want)
	res.OlderBefore, res.OlderIsGap = want.OlderBefore, want.OlderIsGap
	if res.CaughtUp && res.Err == nil && res.Delivered == res.Folded &&
		s.restartAdd(caughtUpQuietly(res), "") {
		return
	}
	s.restartFlush()
	if want.Auto && res.CaughtUp && res.Err == nil && res.Delivered == 0 {
		// Nobody is waiting for this run's end, and it brought nothing to
		// read: said with the next tool result rather than as a message
		// that starts a turn of its own.
		s.note(fmt.Sprintf("caught up after the reconnect — nothing to read (%d join/leave "+
			"entr(ies) left out and marked read%s). Nothing to confirm.", res.PresenceSkipped,
			ownCounted(res)) + ownTail(res))
		return
	}
	s.pushCatchUpSummary(res)
}

// deferCatchUp starts the run once a confirm frees room in the delivery
// window, in turn with every other walk, unless the connection was
// replaced meanwhile: a new connection starts its own catch-up.
func (s *session) deferCatchUp(conn *hubconn.Conn, id connstore.Target, anchor wire.Anchor,
	want catchUpWant) {
	budget := s.hub.gate().budget
	key := deferredCatchUp{s}
	budget.WhenFreed(key, func() {
		budget.Forget(key)
		go func() {
			s.hub.catchUpSlot <- struct{}{}
			defer func() { <-s.hub.catchUpSlot }()
			if current, _ := s.activeConn(); current != conn || !conn.Connected() {
				return
			}
			s.runCatchUpPush(conn, id, anchor, want)
		}()
	})
}

// deferredCatchUp keys a session's deferred run in the window's wake list.
type deferredCatchUp struct{ s *session }

// ownMessageLine is one of this connection's own messages, as a line in
// the notice about an automatic reconnect: when, and how it began.
func ownMessageLine(ev hubconn.Event) string {
	text := []rune(strings.Join(strings.Fields(ev.Text), " "))
	if len(text) > 80 {
		text = append(text[:80], '…')
	}
	return "Your own message at " + noticeText(ev.TS) + ": " + noticeText(string(text))
}

// caughtUpQuietly is the catch-up's line in the notice about an automatic
// reconnect, when nothing but joins and leaves arrived meanwhile.
func caughtUpQuietly(res catchUpResult) string {
	switch {
	case res.Folded == 0 && res.OwnSkipped > 0:
		return "Nothing arrived meanwhile but echoes of what you sent; confirm the cursor below " +
			"to mark them read."
	case res.Folded == 0:
		return "Nothing arrived meanwhile."
	case res.Repeated == res.Folded:
		return "Nothing new arrived meanwhile. What an earlier notice showed is still unconfirmed; " +
			"confirm the cursor below to mark it read."
	case res.Repeated > 0:
		return "Nothing else arrived meanwhile; confirm the cursor below to mark these, and what an " +
			"earlier notice showed, read."
	}
	return "Nothing else arrived meanwhile; confirm the cursor below to mark these read."
}

// walkCatchUpPush is the walk itself, separated from the reporting so a
// test can assert WHICH ending a run reached without a reachable harness
// to push into. Separation suggested by the external reviewer whose
// findings this file's error branch comes from, 2026-09-20.
func (s *session) walkCatchUpPush(conn *hubconn.Conn, id connstore.Target, anchor wire.Anchor,
	want catchUpWant) catchUpResult {
	var res catchUpResult
	maxMessages, maxBytes := want.limits()
	// No more than the push gate takes now, keeping a slot for the
	// summary: a run that pushed past it would only queue messages behind
	// a pause, and the summary would arrive after all of them.
	// No more than the delivery window takes now, keeping a slot for the
	// summary: a run that pushed past it would only stop half way.
	gated := false
	freeCount, freeBytes := s.hub.gate().budget.Free()
	if freeCount-1 < maxMessages {
		maxMessages, gated = max(freeCount-1, 0), true
	}
	if freeBytes < maxBytes {
		maxBytes, gated = freeBytes, true
	}

	// ONE DELIVERY IS HELD BACK until the next fetch answers, because only
	// that answer says whether anything follows it: each delivery's trailer
	// states "more is waiting" only when another message really is, and the
	// last one before "caught up" says nothing of the kind.
	//
	// A delivery is one message, or a run of consecutive presence entries
	// merged into one: a reconnect leaves many of them in a row, and one
	// delivery per join or leave would fill the window with them. The run
	// carries the cursor of its last entry, and every entry in it is
	// recorded as handed over, so none is skipped.
	s.walkStart()
	defer s.walkEnd()
	wantOwn := s.wantsOwnEchoes()
	wantPresence := s.wantsPresence()
	var held []hubconn.Event
	heldText := ""
	// ownLines are this connection's own messages, which the reader did not
	// ask to receive as messages, as one line each: they go in front of the
	// next delivery, so the history shows what the reader already answered.
	var ownLines []string
	release := func(more bool) {
		run := held
		held = nil
		// Joins and leaves after an automatic reconnect go into the one
		// notice about it rather than out on their own; a real message
		// sends that notice first. See quietrestart.go.
		// So do this connection's own messages: the reader wrote them.
		line := heldText
		if run[0].Presence == nil && run[0].Own {
			line = ownMessageLine(run[0])
		}
		// What an earlier notice already showed, unconfirmed, is not
		// shown again: only its cursor is carried, so one confirm still
		// covers it.
		if run[0].Presence != nil || run[0].Own {
			var fresh []hubconn.Event
			for _, ev := range run {
				if !s.handedOver(ev.Cursor) {
					fresh = append(fresh, ev)
				}
			}
			res.Repeated += len(run) - len(fresh)
			switch {
			case len(fresh) == 0:
				line = ""
			case len(fresh) < len(run) && run[0].Presence != nil:
				line = hubconn.FormatPresenceRun(fresh, conn.PeerID())
			}
		}
		if (run[0].Presence != nil || run[0].Own) && s.restartAdd(line, run[len(run)-1].Cursor) {
			conn.NoteHandedOver(run)
			s.recordHandedOver(run)
			res.Delivered += len(run)
			res.Folded += len(run)
			return
		}
		s.restartFlush()
		if len(run) == 1 {
			heldText = s.alsoOn(conn, run[0]) + heldText
		}
		if len(ownLines) > 0 {
			heldText = strings.Join(ownLines, "\n") + "\n" + heldText
			ownLines = nil
		}
		if res.Deliveries == 0 {
			// Said on the first delivery, because a catch-up started by a
			// reconnect has no tool result the reader saw.
			heldText = catchUpUnderway(s.name) + heldText
		}
		if err := s.pushCatchUpMessage(conn, id, run, heldText, more); err != nil {
			if res.Err == nil {
				res.Err = err
			}
			return
		}
		res.Delivered += len(run)
		res.Deliveries++
		res.Bytes += len(heldText)
	}

	for {
		count, bytes := res.Deliveries, res.Bytes
		if len(held) > 0 {
			count, bytes = count+1, bytes+len(heldText)
		}
		if count >= maxMessages || bytes >= maxBytes {
			break
		}
		askedAt := time.Now()
		ev, ok, err := conn.RequestMessageAfterAwaiting(anchor)
		if err != nil {
			res.Err = err
			break
		}
		if !ok {
			res.StoppedBy = "the server did not answer in time"
			break
		}
		if ev.Kind == "noMoreMessages" {
			res.CaughtUp = true
			s.reachedEnd(id, askedAt)
			break
		}
		// A REFUSAL, BEFORE THE CURSOR TEST. An error frame carries no
		// cursor, so testing for a missing cursor first would report every
		// refusal as "a message arrived with no cursor" and never show the
		// reason. bad_anchor is the live case: chat-relay answers it when a
		// stored cursor no longer resolves, which is exactly when a reader
		// most needs to be told.
		if ev.Kind == "error" {
			code := ev.Code
			if code == "" {
				code = "no code"
			}
			res.Err = fmt.Errorf("the server refused the walk (code=%s, retryable=%t): %s",
				code, ev.Retryable, ev.Text)
			break
		}
		if ev.Cursor == "" {
			// Nothing to anchor the next request on, so continuing would
			// re-fetch this same message forever.
			res.StoppedBy = "a message arrived with no cursor, so the walk could not continue"
			break
		}
		if !s.pushedLive(ev.Cursor) {
			s.handedWalk(ev.Cursor)
		}
		if !wantPresence && isPresenceNotice(ev) {
			// Joins and leaves not asked for: handed over without a
			// delivery, so a confirm moves past them.
			if len(held) > 0 {
				if release(true); res.Err != nil {
					break
				}
			}
			s.skipEcho(ev)
			s.restartSkipped(ev.Cursor)
			res.PresenceSkipped++
			anchor = wire.Anchor{Cursor: ev.Cursor}
			continue
		}
		if !wantOwn && isOwnEcho(ev) {
			// Not asked for as a message: recorded as handed over so no
			// later walk offers it, and shown as one line — in the notice
			// about a reconnect if one is gathering, else in front of the
			// next delivery or in the closing message — so a reader who
			// lost track still sees what it already answered.
			if len(held) > 0 {
				if release(true); res.Err != nil {
					break
				}
			}
			s.skipEcho(ev)
			if !s.restartAdd(ownMessageLine(ev), ev.Cursor) {
				ownLines = append(ownLines, ownMessageLine(ev))
			}
			res.OwnSkipped++
			anchor = wire.Anchor{Cursor: ev.Cursor}
			continue
		}
		if first, dup := s.copyOf(conn, ev); dup {
			// Delivered first on another copy of this thread.
			if len(held) > 0 {
				if release(true); res.Err != nil {
					break
				}
			}
			s.holdCopy(ev, first)
			s.restartAdd("", ev.Cursor)
			anchor = wire.Anchor{Cursor: ev.Cursor}
			continue
		}
		if s.pushedLive(ev.Cursor) {
			// Already pushed live since this connection came up: the
			// reader has it, and a second copy reads as a second message.
			anchor = wire.Anchor{Cursor: ev.Cursor}
			continue
		}

		if ev.Presence != nil && len(held) > 0 && held[0].Presence != nil {
			held = append(held, ev)
			heldText = hubconn.FormatPresenceRun(held, conn.PeerID())
			anchor = wire.Anchor{Cursor: ev.Cursor}
			continue
		}
		if len(held) > 0 {
			if release(true); res.Err != nil {
				break
			}
		} else if res.Deliveries == 0 {
			s.pushRosterIfDue(conn)
		}
		if ev.Presence != nil {
			held, heldText = []hubconn.Event{ev}, hubconn.FormatPresenceRun([]hubconn.Event{ev}, conn.PeerID())
		} else {
			text := conn.ShapeForPush(ev)
			text += s.saveReceivedAttachments(conn, []hubconn.Event{ev})
			held, heldText = []hubconn.Event{ev}, text
		}
		anchor = wire.Anchor{Cursor: ev.Cursor}
	}
	if len(held) > 0 {
		release(false)
	}
	res.OwnAfter = ownLines

	if res.StoppedBy == "" && !res.CaughtUp && res.Err == nil {
		res.StoppedBy = fmt.Sprintf("this run reached its limit of %d messages or %d KB",
			maxMessages, maxBytes/1024)
		if gated {
			res.StoppedBy = "the delivery window (25 deliveries or 500 KB unconfirmed, across " +
				"every connection) has no more room; confirm what you have read first"
		}
	}
	return res
}

// pushCatchUpMessage pushes one walked delivery — a message, or a run of
// presence entries — under the cursor of its last entry, and records what
// the transport observed for every entry in it.
//
// A PUSH IS NOT A HAND-OVER unless the transport says more than "the bytes
// left": a nil error with ObservedNothing means the write succeeded and
// arrival is unverified, which is the case for every push into Claude. So
// a nil error alone does not move the persisted position; the message goes
// into the "delivered, not confirmed" set instead, which an explicit
// hub_confirm turns into position. A failed push leaves the message on the
// server with the position unmoved.
func (s *session) pushCatchUpMessage(conn *hubconn.Conn, id connstore.Target, run []hubconn.Event,
	text string, more bool) error {
	last := run[len(run)-1]
	if !s.hub.gate().budget.Take(s.name, last.Cursor, len(text)) {
		return fmt.Errorf("the delivery window filled up while this run was delivering")
	}
	receipt, err := s.pusher.Push(last.Cursor, text, more)
	if err != nil {
		return err
	}
	conn.NoteHandedOver(run)
	if receipt.Observation > deliver.ObservedNothing {
		s.mu.Lock()
		s.lastHandedOverCursor = last.Cursor
		s.mu.Unlock()
		setCatchUpCursor(id, last.Cursor)
		for _, ev := range run {
			s.noteDelivered(ev.Cursor)
		}
	} else {
		s.recordHandedOver(run)
	}
	return nil
}

// pushRosterIfDue pushes the conversation's member list in front of a
// run's first message, when one is due — as live delivery does for an
// agent connection's conversations.
func (s *session) pushRosterIfDue(conn *hubconn.Conn) {
	r, ok := conn.RosterDue()
	if !ok {
		return
	}
	if s.restartActive() {
		return
	}
	text := conn.ShapeForPush(r)
	if text == "" || !s.hub.gate().budget.Take(s.name, "", len(text)) {
		return
	}
	_, _ = s.pusher.Push("", text, true)
}

// pushCatchUpSummary is the last thing a run delivers: what happened and
// what to do about it. Sent as a message rather than returned, because
// the tool call that started the run is long gone — and a run that ended
// without saying so would leave a reader unable to tell "caught up" from
// "stopped", which is the one distinction this whole codebase exists to
// keep.
func (s *session) pushCatchUpSummary(res catchUpResult) {
	var text string
	switch {
	case res.Err != nil:
		text = fmt.Sprintf("[hub: catch-up on %s STOPPED after %d message(s) — %v. Nothing is lost: the "+
			"position only advanced for what was delivered, so calling hub_catch_up again resumes "+
			"exactly where this stopped]", s.name, res.Delivered, res.Err)
	case res.CaughtUp && res.Delivered == 0 && res.PresenceSkipped+res.OwnSkipped > 0:
		// Nothing was handed to the reader, so there is nothing for it to
		// confirm: what was skipped is settled by the client itself.
		text = fmt.Sprintf("[hub: caught up on %s — nothing to read: %d join/leave entr(ies) were "+
			"left out as not asked for, and are marked read%s. Nothing to confirm%s]", s.name,
			res.PresenceSkipped, ownCounted(res), olderUnread(res.OlderBefore, res.OlderIsGap))
	case res.CaughtUp:
		text = fmt.Sprintf("[hub: caught up on %s — %d message(s) delivered, nothing further on the "+
			"server: the catch-up is COMPLETE, so decide on all of it together now. Confirm the "+
			"last one you have COMPLETE with hub_confirm, or piggyback it on your next send; "+
			"until you do, a reconnect re-walks them%s]", s.name, res.Delivered,
			olderUnread(res.OlderBefore, res.OlderIsGap))
	default:
		text = fmt.Sprintf("[hub: catch-up on %s PAUSED after %d message(s), %d KB — %s. More remains, "+
			"and it may correct, cancel or answer what you have read so far: do not act on any of "+
			"it yet. "+
			"Call hub_catch_up again for the next batch; confirm what you have read first so the "+
			"next run starts from there rather than re-walking]",
			s.name, res.Delivered, res.Bytes/1024, res.StoppedBy)
	}
	text += ownTail(res)
	// No cursor: this is this client's own words about a run, not a
	// message anyone can re-fetch.
	if _, err := s.hub.gate().push(s.pusher, text); err != nil {
		s.note(fmt.Sprintf("a catch-up run finished but its summary could not be "+
			"delivered (%v): %d message(s) were pushed.", err, res.Delivered))
	}
}

// ownCounted says how many of the run's entries were this connection's own
// messages, for a closing line that delivered nothing else.
func ownCounted(res catchUpResult) string {
	if res.OwnSkipped == 0 {
		return ""
	}
	return fmt.Sprintf("; %d message(s) of your own, listed below", res.OwnSkipped)
}

// ownTail lists this connection's own messages that came after the run's
// last delivery, one line each, so the history ends where it really ends.
func ownTail(res catchUpResult) string {
	if len(res.OwnAfter) == 0 {
		return ""
	}
	return "\nAfter that, your own messages:\n" + strings.Join(res.OwnAfter, "\n")
}

// olderUnread is the closing message's reminder that a seek with no
// position left the earlier history unread.
func olderUnread(before string, gap bool) string {
	if before == "" {
		return ""
	}
	if gap {
		return fmt.Sprintf(". \"Nothing further\" means after %s only: what came before it was "+
			"never read here and is recorded as a gap — hub_catch_up(gap: true) retrieves it", before)
	}
	return fmt.Sprintf(". \"Nothing further\" means after %s only: what came before it was not "+
		"walked here — hub_read(before: %q, limit: …) reads it", before, before)
}

// catchUpUnderway heads the first message a catch-up delivers: what
// follows is history, and none of it is final until the run ends.
func catchUpUnderway(connection string) string {
	return fmt.Sprintf("[hub: catch-up on %s in progress — what follows is HISTORY, oldest first. "+
		"Read all of it before acting on any of it: a later message may correct, cancel or already "+
		"answer an earlier one. A closing line says when it is complete]\n", connection)
}
