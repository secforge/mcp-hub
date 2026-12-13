package mcptools

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/harness"
	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/sanitize"
	"github.com/secforge/mcp-hub/internal/waiter"
)

// session is one hub connection and everything that describes only that
// connection: where it is, where its reader has got to, and what it would
// take to bring it back.
//
// One process holds several of these, and the reason they are a struct
// rather than fields on the Hub is not tidiness. A reading position, a
// "nothing precedes this" claim, and a set of cursors witnessed live are
// all statements about ONE message stream. Shared between two connections
// they become statements about neither: a confirmation on one would
// advance a position on the other, and cursors from two servers are
// opaque, so nothing downstream could notice.
//
// name is the address. It is chosen by the caller at connect, never
// derived, and never reused while a connection holds it — see Hub.open.
type session struct {
	name string
	// settling counts confirms running in the background, which write the
	// stored read position; hub_disconnect waits until it is zero, so none
	// lands after the connection was given up or forgotten.
	settling settleCount
	// ownEchoes says the reader asked, at hub_connect, to be delivered a
	// link's echo of what this connection itself sent.
	ownEchoes bool
	// presence says the reader asked, at hub_connect, to be told when
	// others join or leave; without it only hub_peers and a directed send
	// say who is here.
	presence bool
	// failSaid is the last reconnect failure pushed, and failSaidAt when.
	failSaid   string
	failSaidAt time.Time
	// sentIDs outlives each Conn of this connection; see hubconn.SentIDs.
	sentIDs *hubconn.SentIDs
	// sinceConfirm is everything this connection handed over since its
	// last confirm, in order; see copies.go.
	sinceConfirm []handed
	// unordered says sinceConfirm is incomplete, so nothing is confirmed
	// on the reader's behalf until a confirm of its own empties it.
	unordered bool
	// walkAt is where a running catch-up walk inserts into sinceConfirm:
	// what it walks arrived while this client was away, after what was
	// handed over before and before what arrives live meanwhile. -1 when
	// no walk runs.
	walkAt int
	// hub is the process this connection belongs to, for the things that
	// are genuinely process-wide: the queued notes (one reader), the
	// harness push target, the delivery budget.
	hub *Hub
	// agent and conv are set for a conversation carried by an agent
	// connection: the agent that opens, reopens and ends it, and the
	// server's handle for it. Such a session never dials or reconnects by
	// itself; its agent does both.
	agent *agentSession
	conv  string

	// mu guards everything below. Needed because, unlike a tool call,
	// conn.OnActivity's disconnect callback runs on the Conn's own read
	// goroutine and can clear these at any moment.
	//
	// Lock order: Hub.mu before session.mu, never the reverse. The Hub
	// lock only ever covers the session map, so nothing needs to take it
	// while holding this one.
	mu sync.Mutex
	// everConnected distinguishes the two ways conn is nil: a session
	// that has not dialled yet, and one whose connection has ended. They
	// look identical and want opposite handling — the first must not have
	// its name taken away by a second connect, the second must release
	// it — so the difference is recorded rather than guessed at.
	everConnected bool
	conn          *hubconn.Conn
	// connTarget is the connstore.Target this connection was reached
	// through, so teardown can mark it disconnected in the store —
	// zero-valued for a connection not tracked there at all
	// (teams_relay_connect; see handleTeamsRelayConnect).
	connTarget connstore.Target
	// catchUpID is this connection's stable identity for
	// lastHandedOverCursor's persistence — set once per successful
	// connect via setCatchUpKey. The zero value (Valid() false) means
	// "nothing to key persistence on".
	catchUpID connstore.Target
	// lastHandedOverCursor is the contiguous high-water mark of message
	// positions actually handed to the model — "the last position before
	// which everything has been handed over", never just "the newest
	// position seen". See handleCatchUp for the full rationale
	// (advance-only-on-hand-over, not on-fetch).
	lastHandedOverCursor string
	// knownContiguous records that this connection has been told, by its
	// server, that nothing precedes live traffic: a catch-up walk that
	// answered "caught up", or a connect reporting nothing behind and no
	// recorded gap.
	//
	// It is what makes auto-confirming a live message safe. A returning
	// tool call IS delivery to the model, so a synchronous hand-over is
	// exactly the confirmation hub_confirm would give. What it cannot do
	// on its own is prove the message FOLLOWS the last confirmed one:
	// cursors are opaque, so a client holding two of them cannot tell
	// whether anything sits between. Advancing anyway would silently skip
	// that middle, which is the one failure this mechanism exists to
	// prevent. Knowing the gap is empty is the missing premise, and only
	// the server can supply it.
	knownContiguous bool
	// liveThrough says this connection has read to the end of its
	// conversation and nothing has arrived since, so the time until it
	// drops holds nothing unread: the drop moves the record's read-through
	// mark. A message pushed live clears it.
	liveThrough bool
	// seekedSinceConnect records that this connection has already seeked
	// past a large backlog, so it does so at most once. Conn.Behind() is a
	// connect-time snapshot that never moves, so without this every
	// subsequent hub_catch_up would see the same large number, seek again,
	// and overwrite the recorded gap.
	seekedSinceConnect bool
	// handedOverAhead is the set of Msg.Cursor values confirmed handed to
	// the model at a position AHEAD of lastHandedOverCursor's contiguous
	// mark. handleCatchUp checks this before showing a message: one
	// already in this set was already shown live, so catch-up advances
	// past it instead of showing a duplicate. Persisted alongside the
	// cursor, and fully cleared on every hub_confirm, so it stays bounded
	// by traffic since the last confirm rather than by the whole
	// conversation's history.
	handedOverAhead map[string]bool
	// delivered/deliveredOrder remember which cursors THIS connection has
	// handed to the model, most recent last. They exist for one check: a
	// cursor confirmed against the wrong connection would advance a
	// position past messages nobody read, and nothing about the cursor
	// itself could reveal that — they are opaque, and two servers' cursors
	// are not comparable. Who delivered it is knowable, so it is kept.
	delivered      map[string]bool
	deliveredOrder []string
	// live is the cursors this connection pushed live since it last
	// connected, so a catch-up walk does not push them a second time. Only
	// live ones: what an earlier catch-up delivered is delivered again on
	// request, which is how a message cut off in transit is recovered.
	live      map[string]bool
	liveOrder []string

	// redialLink/redialName are what a graceful restart needs in order to
	// come back without the model having to act. Held only after a
	// successful connect, and cleared by an explicit hub_disconnect — a
	// caller that chose to leave must not be dragged back in.
	redialLink string
	redialName string
	// redialTarget is the connstore.Target the successful connect
	// actually resolved, kept so a reconnect reuses it rather than
	// recomputing one. Recomputing happens off a background context with
	// no MCP session in it, so the roots the first connect asked for are
	// unavailable and the answer falls back to this process's working
	// directory — a DIFFERENT project whenever the two differ, whose
	// identity for the same link is somebody else's.
	redialTarget connstore.Target
	// reconnecting guards against two automatic attempts overlapping.
	reconnecting bool
	// reconnectGen ends the loop currently running. A manual hub_connect
	// bumps it and takes over, which is why the loop compares it rather
	// than only checking whether the link is still set: a caller dialling
	// by hand is not a caller leaving, so the link stays exactly where it
	// is and something else has to say "stop".
	reconnectGen int
	// reconnectAt is when the pending automatic attempt is due. Without it
	// every tool answers a planned outage with a bare "not connected",
	// which is true and useless: it reads identically to a hub that is
	// simply gone.
	reconnectAt time.Time

	// pusher delivers this connection's events into the harness under this
	// connection's name, and inbox is the address replies to it come back
	// to. One of each per connection: the attribution a reader sees and
	// the address they answer have to describe the same conversation, or
	// answering a message answers a different one.
	//
	// Both are nil where the harness offers no messaging socket, or where
	// binding failed — in which case hub_send remains the way to speak,
	// which is what it was before.
	pusher *harness.Pusher
	inbox  *harness.Inbox

	// restart gathers what an automatic reconnect brings that is not a
	// message into one notice; downTimer says the connection is down once
	// the reconnect is overdue, and downNotified that it was said. Both
	// timer fields are guarded by mu. See quietrestart.go.
	restart      restartNote
	downTimer    *time.Timer
	downNotified bool
	// downSince is when the connection dropped, for how long it was away.
	downSince time.Time
	// restartPeers is who was here when the connection dropped, and
	// restartDelay the reconnect the server announced: peers coming back
	// within the restart are not news.
	restartPeers []hubconn.PeerInfo
	restartDelay time.Duration

	// attachMu guards attachDir/attachSeq — the local temp directory
	// received attachments are saved into and a counter for unique
	// filenames within it. Separate from mu since the paths that touch it
	// don't otherwise need the connection state.
	attachMu  sync.Mutex
	attachDir string
	attachSeq int
}

// maxSessions caps how many connections one process holds at once.
//
// Not a resource limit — eight sockets and eight websockets are nothing.
// It is an attention limit: every connection delivers into the same
// reader, they share one delivery budget, and a ninth conversation buys
// nothing that the eight are not already competing for. A cap is the
// honest way to say that, rather than letting the budget quietly starve
// whichever connection happens to be slowest.
const maxSessions = 8

// validSessionName accepts the name a connection will be addressed by.
// Deliberately narrow: this string is typed back by a model into every
// later call, so anything that invites a near-miss — whitespace, case
// variation, punctuation that renders differently in two places — is
// refused at the one moment a refusal is cheap.
func validSessionName(name string) error {
	switch {
	case name == "":
		return fmt.Errorf("a connection needs a name — it is how every later call refers to it")
	case len(name) > 32:
		return fmt.Errorf("%q is too long for a name (max 32)", name)
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-', r == '_':
		default:
			return fmt.Errorf("%q: a name is lowercase letters, digits, - and _ (got %q)", name, r)
		}
	}
	return nil
}

// open registers a new session under name, or refuses.
//
// A name already in use is refused rather than reattached to the existing
// connection. "Connect me as X" when X exists means one of two things —
// reconnect that one, or a second connection whose name collided — and
// they want opposite handling. Guessing wrong reattaches a caller to a
// conversation it did not ask for, or replaces one it was still reading.
func (h *Hub) open(name string) (*session, error) {
	if err := validSessionName(name); err != nil {
		return nil, err
	}
	// A connection that died without a clean hub_disconnect still holds
	// its name until something notices — normally the read goroutine's own
	// teardown, but a drop during connect's setup can leave it sitting
	// there. Reclaim it here rather than making a caller disconnect
	// something that is already gone: "already open" would be true of the
	// map and false of the world.
	if prev, err := h.session(name); err == nil && prev.agent != nil {
		return nil, fmt.Errorf("%q is a conversation of the agent connection %q, which opens and "+
			"reopens it — pick another name", name, prev.agent.name)
	}
	if prev, err := h.session(name); err == nil {
		conn, _ := prev.activeConn()
		prev.mu.Lock()
		pending, dialled := prev.reconnecting, prev.everConnected
		prev.mu.Unlock()
		switch {
		case pending:
			// Left alone: the refusal below explains it, and tearing down
			// what a reconnect is holding is exactly what must not happen.
		case conn == nil && !dialled:
			// Mid-dial, not dead. Taking this name would strand the
			// connect that is holding it.
		case conn == nil:
			h.close(name)
		case !conn.Connected():
			prev.teardownIfCurrent(conn)
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.agents[name]; ok {
		return nil, fmt.Errorf("a connection named %q is already open (an agent connection) — "+
			"disconnect it first, or pick another name; this is never silently reattached", name)
	}
	if prev, ok := h.sessions[name]; ok && prev.agent != nil {
		// Checked again under the lock: one could have been opened since.
		return nil, fmt.Errorf("%q is a conversation of the agent connection %q, which opens and "+
			"reopens it — pick another name", name, prev.agent.name)
	}
	if prev, ok := h.sessions[name]; ok {
		// A name held by an automatic reconnect YIELDS to the caller.
		// Every drop is retried now, so refusing here would make the
		// ordinary case — a reader that noticed the drop and dialled —
		// wait out a backoff of up to a minute for an attempt that is
		// doing exactly what it just asked for. The loop is cancelled and
		// this connect proceeds; what the loop was holding (the stored
		// identity, the follower kept across the gap) is held by the
		// session, not by the loop, so nothing is stranded by ending it.
		prev.mu.Lock()
		pending := prev.reconnecting || !prev.reconnectAt.IsZero()
		stillConnected := prev.conn != nil
		if pending && !stillConnected {
			// Ends the loop: it checks this before every attempt, and a
			// caller dialling by hand is not a caller leaving, so the
			// redial link stays exactly where it is.
			prev.reconnectGen++
			prev.reconnecting, prev.reconnectAt = false, time.Time{}
		}
		prev.mu.Unlock()
		if pending && !stillConnected {
			// h.mu is held here, so the map is edited directly rather
			// than through h.close, which takes it.
			delete(h.sessions, name)
		} else {
			return nil, fmt.Errorf("a connection named %q is already open — disconnect it first, "+
				"or pick another name; this is never silently reattached to the existing one", name)
		}
	}
	if n := h.countedLocked(); n >= maxSessions {
		return nil, fmt.Errorf("already holding %d connections (%s) — the limit is %d; "+
			"disconnect one first", n, h.summaryLocked(), maxSessions)
	}
	return h.registerLocked(name, nil, ""), nil
}

// registerLocked adds a session under name. Caller holds h.mu and has
// checked the name is free.
func (h *Hub) registerLocked(name string, agent *agentSession, conv string) *session {
	if h.sessions == nil {
		h.sessions = map[string]*session{}
	}
	s := &session{name: name, hub: h, agent: agent, conv: conv, sentIDs: hubconn.NewSentIDs(), walkAt: -1}
	h.restoredLocked(name)
	// Built HERE, before anything can run against this session. Assigning
	// it later raced the connection's own goroutines, which read it to
	// decide whether an arriving event can be delivered.
	//
	// Pointed at whatever thread the last request came from, since a
	// connection opened by that request would otherwise have no target
	// until an unrelated later call arrived. h.mu is already held, so
	// lastMeta is read directly rather than through adoptInto.
	s.pusher = harness.OpenAs(name)
	if len(h.lastMeta) > 0 {
		_ = s.pusher.Adopt(h.lastMeta)
	}
	h.sessions[name] = s
	return s
}

// countedLocked is how many connections count against maxSessions: every
// ordinary one and every agent connection as one. An agent's
// conversations are not counted — how many are shared with it is the
// server's decision, made in its UI, and not one this client may cap.
// Caller holds h.mu.
func (h *Hub) countedLocked() int {
	n := len(h.agents)
	for _, s := range h.sessions {
		if s.agent == nil {
			n++
		}
	}
	return n
}

// summaryLocked names what is open, short enough to quote in an error
// even with a thousand conversations open: ordinary connections by name,
// each agent connection by name with its count of conversations.
// Caller holds h.mu.
func (h *Hub) summaryLocked() string {
	var parts []string
	perAgent := map[*agentSession]int{}
	for _, n := range h.names() {
		if s := h.sessions[n]; s.agent != nil {
			perAgent[s.agent]++
		} else {
			parts = append(parts, n)
		}
	}
	agents := make([]string, 0, len(h.agents))
	for n := range h.agents {
		agents = append(agents, n)
	}
	sort.Strings(agents)
	for _, n := range agents {
		parts = append(parts, fmt.Sprintf("%s (agent connection, %d conversations open)", n, perAgent[h.agents[n]]))
	}
	return strings.Join(parts, ", ")
}

// session resolves a name to its connection, or explains what is open.
//
// An unknown name is an error rather than a fallback to "the only one
// open", including when exactly one is. A caller that did not say which
// connection it meant has not been understood, and the one time that is
// cheap to say so is now: answering from the only open connection teaches
// the habit of omitting the name, which fails silently the moment a
// second connection exists.
func (h *Hub) session(name string) (*session, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if s, ok := h.sessions[name]; ok {
		return s, nil
	}
	if ag, ok := h.agents[name]; ok {
		return nil, ag.notAConversation()
	}
	if h.restoring {
		return nil, fmt.Errorf("no connection named %q yet — this client was restarted and is "+
			"reconnecting what the previous run held right now; try again in a few seconds", name)
	}
	// SAID HERE as well as pushed at startup: a session whose harness does
	// not show pushes learns of the restart only from a call that fails.
	if len(h.previousRun) > 0 {
		return nil, fmt.Errorf("no connection named %q — this client was RESTARTED, and the previous "+
			"run held %s, which this one has not restored. Reconnect what you still want with "+
			"hub_connect (hub_list_connections shows each link and the name it was opened as; for "+
			"a conversation of an agent connection, reconnect the agent), then hub_catch_up", name,
			strings.Join(h.previousRun, ", "))
	}
	if len(h.sessions) == 0 && len(h.agents) == 0 {
		return nil, fmt.Errorf("no connection named %q — not connected to anything; hub_connect "+
			"opens a connection and gives it a name", name)
	}
	return nil, fmt.Errorf("no connection named %q — open: %s. hub_list_connections lists every "+
		"conversation by name", name, h.summaryLocked())
}

// restoredLocked takes a name off the previous run's list once a
// connection is open under it again. Caller holds h.mu.
func (h *Hub) restoredLocked(name string) {
	for i, n := range h.previousRun {
		if n == name {
			h.previousRun = append(h.previousRun[:i], h.previousRun[i+1:]...)
			return
		}
	}
}

// rememberMeta keeps the most recent request's _meta so a connection
// opened later can be pointed at the same harness thread.
//
// IN MEMORY ONLY, and deliberately. It names which harness thread is
// talking to this process right now; it is not an identity, not a
// credential, and a value from a previous run describes a thread that no
// longer exists — persisting it would mean a restarted process
// confidently delivering into somewhere nobody is listening.
func (h *Hub) rememberMeta(meta map[string]any) {
	if len(meta) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastMeta = meta
}

// close forgets a session entirely, so its name is free again.
func (h *Hub) close(name string) {
	h.mu.Lock()
	delete(h.sessions, name)
	h.mu.Unlock()
}

// names lists the open connections, sorted so two calls read the same.
// Caller holds h.mu.
func (h *Hub) names() []string {
	out := make([]string, 0, len(h.sessions))
	for n := range h.sessions {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// allSessions snapshots every open session, for the paths that genuinely
// address all of them at once — a shutdown, or a note that has to say
// what happened across connections rather than to one.
func (h *Hub) allSessions() []*session {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]*session, 0, len(h.sessions))
	for _, n := range h.names() {
		out = append(out, h.sessions[n])
	}
	return out
}

// activeConn returns this session's connection and wait socket, or (nil,
// nil) when it is not connected.
// activeConn returns this session's connection and the wait socket
// serving it, or (nil, …) when it is not connected.
//
// The waiter is the PROCESS's, not this session's: a pull harness runs
// one `wait` process and cannot run one per connection, so every
// connection is carried on the one socket and identified by name in what
// it writes. See waiter.attached.
func (s *session) activeConn() (*hubconn.Conn, *waiter.Waiter) {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	return conn, s.hub.currentWaiter()
}

// setActiveConn records a newly established connection. target identifies
// it in connstore for later teardown bookkeeping — the zero Target for a
// connection kind connstore doesn't track at all.
func (s *session) setActiveConn(conn *hubconn.Conn, w *waiter.Waiter, target connstore.Target) {
	s.mu.Lock()
	s.everConnected = true
	s.conn, s.connTarget = conn, target
	s.mu.Unlock()
	// Attached under this connection's name, so every line the reader
	// receives says which conversation it belongs to.
	w.SetSource(s.name, conn)
}

// setCatchUpKey records id as this connection's stable identity for
// hub_catch_up's persisted position, and loads whatever was previously
// stored under it (nothing, for a first-ever connection to this identity)
// — called once per successful connect, after setActiveConn.
//
// Every call resets lastHandedOverCursor to match id, even when id is
// unchanged: reconnecting re-reads the persisted value rather than
// trusting what is already in memory, so another process sharing the same
// identity (or an external edit to the store) cannot silently diverge from
// what is on disk.
func (s *session) setCatchUpKey(id connstore.Target) {
	var cs connstore.CatchUpState
	var ok bool
	var err error
	if id.Link != "" {
		cs, ok, err = connstore.GetCatchUp(id)
	}
	s.adoptCatchUp(id, cs, ok, err)
}

// adoptCatchUp is setCatchUpKey with the stored state already read — by a
// caller that read many entries at once rather than one file read each.
func (s *session) adoptCatchUp(id connstore.Target, cs connstore.CatchUpState, ok bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.catchUpID = id
	s.live, s.liveOrder = nil, nil
	s.lastHandedOverCursor = ""
	s.seekedSinceConnect = false
	// Nothing is known about what precedes live traffic until a server
	// says so. Assuming otherwise on a fresh connection is how a backlog
	// gets skipped.
	s.knownContiguous = false
	s.liveThrough = false
	// handedOverAhead's entries are cursors witnessed live for THIS
	// connection's message stream — carrying them into a DIFFERENT
	// identity would be a stale-cursor bleed. So start from nil, then load
	// whatever this exact identity persisted: a reconnect to the SAME
	// conversation restores the set, a switch to a different one starts
	// clean.
	s.handedOverAhead = nil
	if id.Link != "" {
		// A READ FAILURE IS NOT A FRESH START. Starting from no position
		// because the store could not be READ walks a backlog again at
		// best, and skips one wherever something else moves the
		// position. The two are opposite situations and only one of them
		// is an ordinary first connection, so the failure is said rather
		// than absorbed.
		switch {
		case err != nil:
			s.note(fmt.Sprintf("this client could not read its own record of where it had got "+
				"to (%v), so it does not know this connection's read position. It has NOT "+
				"assumed the start: call hub_catch_up, which will say what the server thinks "+
				"you are missing, before relying on anything being already seen.", err))
		case ok:
			s.lastHandedOverCursor = cs.Cursor
			if len(cs.Ahead) > 0 {
				s.handedOverAhead = make(map[string]bool, len(cs.Ahead))
				for _, c := range cs.Ahead {
					s.handedOverAhead[c] = true
				}
			}
		}
	}
}

// clearActiveConn unconditionally forgets whatever connection this session
// holds and returns it plus the connstore.Target it was reached through,
// for an explicit hub_disconnect — which should tear down what is active
// right now, regardless of which Conn instance a caller happens to hold.
func (s *session) clearActiveConn() (*hubconn.Conn, *waiter.Waiter, connstore.Target) {
	s.mu.Lock()
	conn, target := s.conn, s.connTarget
	s.conn, s.connTarget = nil, connstore.Target{}
	s.mu.Unlock()
	s.clearAttachDir()
	return conn, s.hub.currentWaiter(), target
}

// note queues something for the model that has no tool result to go in,
// naming the connection it is about. The name is not decoration: with
// several connections open, "reconnected automatically" is a different
// fact about each one, and a notice that does not say which is a notice
// the reader cannot act on.
func (s *session) note(text string) {
	s.hub.noteAutoReconnect("on " + s.name + ": " + text)
}

// alert says something that happened OUTSIDE any tool call — a drop, an
// automatic reconnect, a reconnect giving up. Queued, such a notice waits
// for the reader's next tool call, which may be an hour away or never, so
// a connection could be down without anybody knowing. Pushed instead
// wherever this connection's harness takes deliveries, and queued only
// when that push does not happen. Never called with s.mu held: a push is
// a socket write.
func (s *session) alert(text string) {
	text = noticeText(text)
	if s.pusher != nil {
		if ok, _ := s.pusher.Available(); ok {
			if _, err := s.hub.gate().push(s.pusher, "[hub: on "+s.name+": "+text+"]"); err == nil {
				return
			}
		}
	}
	s.note(text)
}

// maxNoticeRunes caps one of this client's own notices.
const maxNoticeRunes = 4000

// noticeText makes text safe to frame as one of this client's own
// "[hub: …]" notices. Such a notice routinely carries words the server
// chose — an error, a reason a conversation was removed, a refusal — and a
// server that put a line break and a closing bracket into them could make
// the rest read as a second, separate notice in this client's voice. So
// control characters go, "]" becomes ")", and the length is capped. None
// of this client's own wording uses either.
func noticeText(text string) string {
	return strings.ReplaceAll(sanitize.Text(text, maxNoticeRunes), "]", ")")
}

// forRequest resolves the connection a tool call names, and answers for
// it when there is nothing to act on.
//
// The name is required on every call, including when only one connection
// is open. Resolving it from "the only one" would work today and fail
// silently the first time a second connection exists — by which point the
// habit of leaving it out is established, and the call that used to be
// unambiguous now picks a conversation at random.
func (h *Hub) forRequest(req mcp.CallToolRequest) (*session, *hubconn.Conn, *mcp.CallToolResult) {
	name, err := req.RequireString("connection")
	if err != nil {
		return nil, nil, mcp.NewToolResultError(err.Error())
	}
	s, err := h.session(name)
	if err != nil {
		return nil, nil, mcp.NewToolResultError(err.Error())
	}
	conn, _ := s.activeConn()
	if conn == nil {
		return s, nil, s.notConnected()
	}
	return s, conn, nil
}

// connectionParam is the required name argument every connection-bound
// tool carries.
func connectionParam() mcp.ToolOption {
	return mcp.WithString("connection",
		mcp.Required(),
		mcp.Description("REQUIRED: which connection this acts on — the name you gave it at "+
			"hub_connect. hub_list_connections shows what is open. Always name it, even when "+
			"only one connection is open: there is no default and none is inferred, because a "+
			"call that picks a conversation for you picks the wrong one eventually."))
}

// closeReturnPath gives up this connection's inbox address. Called
// wherever the connection itself is given up: an address that outlives
// its connection accepts replies for a conversation this process is no
// longer in, and nothing would report where they went.
func (s *session) closeReturnPath() {
	if s.inbox != nil {
		_ = s.inbox.Close()
		s.inbox = nil
	}
}

// maxRecentCursors bounds what a connection remembers having delivered.
// The set exists to catch a cursor confirmed against the wrong
// connection, which is a mistake made within a turn or two of seeing the
// message — so a long memory buys nothing and an unbounded one grows for
// the life of the process.
const maxRecentCursors = 1000

// noteDelivered records that this connection handed cursor to the model.
func (s *session) noteDelivered(cursor string) {
	if cursor == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.delivered == nil {
		s.delivered = map[string]bool{}
	}
	if s.delivered[cursor] {
		return
	}
	s.delivered[cursor] = true
	s.deliveredOrder = append(s.deliveredOrder, cursor)
	s.handedLocked(cursor)
	for len(s.deliveredOrder) > maxRecentCursors {
		delete(s.delivered, s.deliveredOrder[0])
		s.deliveredOrder = s.deliveredOrder[1:]
	}
}

// noteLive records that cursor was pushed live on this connection.
func (s *session) noteLive(cursor string) {
	if cursor == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// A message handed over live is not read until it is confirmed: a drop
	// must not record the time it arrived in as read through.
	s.liveThrough = false
	if s.live == nil {
		s.live = map[string]bool{}
	}
	if s.live[cursor] {
		return
	}
	s.live[cursor] = true
	s.liveOrder = append(s.liveOrder, cursor)
	for len(s.liveOrder) > maxRecentCursors {
		delete(s.live, s.liveOrder[0])
		s.liveOrder = s.liveOrder[1:]
	}
}

// pushedLive reports whether cursor was pushed live since the last connect.
func (s *session) pushedLive(cursor string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live[cursor]
}

// hasDelivered reports whether this connection handed cursor over.
func (s *session) hasDelivered(cursor string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.delivered[cursor]
}

// cursorBelongsElsewhere names another open connection that delivered
// this cursor, when this one did not.
//
// Cursors are opaque and not comparable between servers, so a cursor
// confirmed against the wrong connection cannot be detected by looking at
// it — it would simply advance a position past messages nobody read, and
// the next walk would start after them. What CAN be known is who handed
// it over, so that is recorded and asked.
//
// Deliberately silent when no open connection claims it: that includes a
// cursor delivered before a restart, which is a legitimate thing to
// confirm. Only a cursor demonstrably belonging to another live
// connection is refused — a proof, not a suspicion.
func (h *Hub) cursorBelongsElsewhere(mine *session, cursor string) string {
	if cursor == "" {
		return ""
	}
	// THIS connection's own delivery settles it. Two servers can issue
	// the same opaque value, and asking only "did anyone else deliver
	// this" refused a confirm of a cursor this very connection had handed
	// over — the reader was told to confirm what it read, did exactly
	// that, and was turned away. A cursor delivered here is ours whoever
	// else happens to use the same string.
	if mine != nil && mine.hasDelivered(cursor) {
		return ""
	}
	for _, other := range h.allSessions() {
		if other == mine {
			continue
		}
		if other.hasDelivered(cursor) {
			return other.name
		}
	}
	return ""
}

// currentWaiter is the process's wait socket, or nil where none is bound
// (push mode, or a harness that never needed one).
func (h *Hub) currentWaiter() *waiter.Waiter {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.waiter
}

// ensureWaiter binds the process's one wait socket, on the first
// connection that needs it.
//
// One socket, because a pull harness runs one `wait` process and cannot
// run one per connection: a second socket would be a conversation nothing
// is listening to, which is the silence this whole component exists to
// prevent. Connections are told apart by the label on every line rather
// than by which socket carried it.
func (h *Hub) ensureWaiter() (*waiter.Waiter, error) {
	h.mu.Lock()
	if h.waiter != nil {
		w := h.waiter
		h.mu.Unlock()
		return w, nil
	}
	h.mu.Unlock()
	w, err := waiter.Listen()
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.waiter != nil {
		// Another connect bound one while this was listening. Keep the
		// first: a second socket is one nothing was told to read.
		go w.Close()
		return h.waiter, nil
	}
	h.waiter = w
	return w, nil
}

// owns reports whether name still maps to this exact session. A session
// that was closed (hub_disconnect) keeps working as an object while
// anything holds a pointer to it, so "am I still the one" is a question
// only the hub can answer — see reconnectOnce, which must not install a
// live connection into a session the name no longer reaches.
func (h *Hub) owns(s *session) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sessions[s.name] == s
}

// installIfStillWanted publishes conn as this session's connection, but
// only if the session still wants one — the same generation, and a
// redialLink that hub_disconnect has not cleared — decided under the
// lock that does the publishing.
//
// The two-step version of this (validate, then install) left a window an
// external reviewer reproduced on 2026-09-19 with a scheduler hook: a
// disconnect landing between the check and the install found no
// connection to close, because the dial had not installed one yet, and
// the dial then installed a live connection into a session the caller
// had already left. Nothing closed it and nothing could reach it.
//
// hub_disconnect clears redialLink under this same mutex BEFORE it looks
// for a connection to close, which is what makes one lock enough: either
// this runs first and disconnect finds the connection and closes it, or
// disconnect runs first and this sees the cleared link and refuses.
func (s *session) installIfStillWanted(conn *hubconn.Conn, w *waiter.Waiter, target connstore.Target, gen int) bool {
	s.mu.Lock()
	if s.redialLink == "" || s.reconnectGen != gen {
		s.mu.Unlock()
		return false
	}
	s.everConnected = true
	s.conn, s.connTarget = conn, target
	s.mu.Unlock()
	w.SetSource(s.name, conn)
	return true
}

// stillHolds reports whether conn is still this session's connection and
// this dial is still the one speaking for it.
//
// The install is atomic (see installIfStillWanted); what follows it is
// not one operation. A disconnect landing after a successful install
// closes the connection and writes Connected:false to the store, and the
// reconnect then carried on to write Connected:true — the last writer
// wins and the disk claims a connection the caller had explicitly left.
// Found by the same external reviewer, 2026-09-19, immediately after the
// install window was closed.
func (s *session) stillHolds(conn *hubconn.Conn, gen int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conn == conn && s.reconnectGen == gen && s.redialLink != ""
}

// persistConnectedIfStillHolding writes this connection's store entry,
// but ONLY while it is still this session's connection — decided and
// written under one lock hold.
//
// The three-step version (write, then check, then compensate with
// MarkDisconnected) could not be made correct by adding conditions to
// the compensation: unconditional, a stale reconnect marked a NEW live
// session disconnected; conditioned on still owning the name, an
// explicit disconnect with no replacement left Connected:true standing,
// because by then the name was gone. Both are the same error — writing
// on behalf of something you no longer are — and an external reviewer
// pointed out that validating apart from the write just moves the race.
//
// So the write itself is the decision. hub_disconnect clears redialLink
// under this mutex and only afterwards tears the connection down and
// marks the store: either this runs first and the disconnect's own
// MarkDisconnected lands after it, or the disconnect runs first and
// this writes nothing. There is no third ordering and nothing left to
// compensate for.
func (s *session) persistConnectedIfStillHolding(conn *hubconn.Conn, gen int, target connstore.Target, entry connstore.Entry) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != conn || s.reconnectGen != gen || s.redialLink == "" {
		return false
	}
	_ = connstore.Upsert(target, entry)
	return true
}

// settleCount counts background work and waits for it to end. Unlike a
// WaitGroup it may be added to while someone waits, as a confirm that
// settles another does.
type settleCount struct {
	mu   sync.Mutex
	n    int
	idle *sync.Cond
}

func (c *settleCount) start() {
	c.mu.Lock()
	c.n++
	c.mu.Unlock()
}

func (c *settleCount) done() {
	c.mu.Lock()
	c.n--
	if c.n == 0 && c.idle != nil {
		c.idle.Broadcast()
	}
	c.mu.Unlock()
}

// wait returns once nothing counted is running.
func (c *settleCount) wait() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.idle == nil {
		c.idle = sync.NewCond(&c.mu)
	}
	for c.n > 0 {
		c.idle.Wait()
	}
}
