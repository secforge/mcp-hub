package mcptools

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/harness"
)

// reportAbandonedConnections reconnects the connections a PREVIOUS run of
// this client was holding when it ended, and tells the model what it
// reconnected and what it could not.
//
// It exists because of the one gap this client could not close from
// inside a session: when the MCP server process ends, every connection
// ends with it, and the thing that would have reported that died in the
// same instant. Queued notices live in that process's memory. The
// connstore entries are marked cleanly or not at all depending on how far
// shutdown got. Nothing reaches the model.
//
// Measured, 2026-09-16: four connections ended at 15:29:47 and the model
// found out at 16:00, from its user, having spent half an hour reading
// silence as a quiet conversation. Inside a connection, silence now means
// something. About whether there IS a connection, this is what makes it
// mean something.
//
// ONLY what was really open: an entry a run marked connected and never
// let go of. A deliberate hub_disconnect clears the mark, and so does a
// drop the model was told about, so neither comes back. A connection is
// reopened under the name, display name, key file and delivery choices
// it had; one that cannot be (no stored name, a scope that cannot be
// confirmed, a connect that fails) is named in the notice with how to
// reconnect it.
func (h *Hub) reportAbandonedConnections() {
	// Only when this session's scope is certain — see scopeIfKnown,
	// which is the same resolver every tool call uses. Roots cannot be
	// asked for before a request exists, so $PWD may name a different
	// project than the one every later call will use, and reporting
	// another scope's connections is the disclosure this scoping exists
	// to stop.
	project, known := scopeIfKnown()
	if !known {
		h.abandonedPending.Store(true)
		return
	}
	h.reportAbandonedConnectionsFor(project)
}

// predecessorWait is how long a restarted client waits for the run it
// replaces to exit before giving up on reporting its connections.
var predecessorWait = 15 * time.Second

// reportAbandonedConnectionsFor reports, once, the connections a previous
// run in project was holding when it ended.
func (h *Hub) reportAbandonedConnectionsFor(project string) {
	h.reportAbandoned(project, true)
}

// reportAbandoned is reportAbandonedConnectionsFor; waitForPredecessor
// says whether a connection still held by the run this process replaces
// may be waited for.
func (h *Hub) reportAbandoned(project string, waitForPredecessor bool) {
	entries, err := connstore.ListForProject(project)
	if err != nil {
		// Nothing to report FROM is different from nothing to report, and
		// only the first is worth a word — a store that cannot be read is
		// also the store a position is kept in.
		h.noteAutoReconnect(fmt.Sprintf("this client could not read its own record of previous "+
			"connections (%v), so it cannot say whether any were open when it last ran.", err))
		return
	}
	var abandoned []string
	var restore []restoreItem
	var reported []connstore.Target
	// A connect files what it opens under the scope it resolves itself;
	// reopening only where that is this same scope keeps a restore from
	// putting a connection under another project's identity.
	sameScope := projectForConnect(context.Background()) == project
	var predecessors []*connstore.Holder
	defer func() {
		if len(predecessors) > 0 {
			go h.reportAfterPredecessor(project, predecessors)
		}
	}()
	for _, le := range entries {
		// Connected means "a run was holding this and did not
		// deliberately let go". At startup this process has connected
		// nothing, so every such entry belongs to a previous run —
		// which is the whole question, answered without knowing or
		// caring which process it was.
		//
		// A drop clears it, because the model was told while it was
		// running. An explicit disconnect clears it, because that was a
		// decision. A process simply ending does NOT, because that is
		// the case nothing else can report.
		if !le.Entry.Connected {
			continue
		}
		// HELD BY A LIVE PROCESS is not abandoned. Another client in the
		// same project — a second session, or a process started from
		// inside one — shares this store, and reporting its connection as
		// a previous run's, then clearing the mark, would erase live state
		// on the word of a process that never held it. An unknown answer
		// counts as live, for the same reason.
		//
		// Except the run this process REPLACES. An MCP client restarting
		// its server (Claude Code's /mcp reconnect) starts the new process
		// before the old one has exited, so at this moment the old one is
		// still alive — and its connections are about to end with it,
		// unreported. It is told apart from another client by being a
		// child of the same session: it is waited for, and the scan runs
		// again once it is gone.
		if hd := le.Entry.Holder; hd != nil && hd.PID == os.Getpid() {
			// Opened by this process already, by the model or an
			// earlier pass of this scan.
			continue
		}
		if hd := le.Entry.Holder; hd != nil && hd.PID != os.Getpid() && holderLive(hd) {
			if waitForPredecessor && isPredecessor(hd.PID) {
				predecessors = append(predecessors, hd)
			}
			continue
		}
		name := le.Entry.LocalName
		if name == "" {
			name = le.Entry.Topic
		}
		if name == "" {
			name = le.Target.Link
		}
		reported = append(reported, le.Target)
		if le.Entry.LocalName != "" && sameScope {
			restore = append(restore, restoreItem{target: le.Target, entry: le.Entry})
			continue
		}
		abandoned = append(abandoned, name)
	}
	if len(reported) == 0 {
		return
	}
	sort.Strings(abandoned)
	h.mu.Lock()
	h.previousRun = append(h.previousRun, abandoned...)
	h.mu.Unlock()
	// CLEARED once reported, which is what makes "said once" true across
	// restarts rather than only within one.
	//
	// Seen live: an entry left marked by a process killed an hour
	// earlier was reported as something "a previous run was holding",
	// alongside a connection whose session no longer existed at all. The
	// mark says a run held this and never let go; once that has been
	// said, it has been said, and leaving it set turns one fact into a
	// notice that repeats forever and ages into a lie.
	for _, t := range reported {
		_ = connstore.MarkDisconnected(t)
	}
	if len(restore) == 0 {
		h.sayStartup(notRestoredNote(abandoned))
		return
	}
	// The gate is taken HERE, before anything else can run, so a
	// hub_connect arriving while the restore dials waits for it.
	h.restoreGate.Lock()
	h.mu.Lock()
	h.restoring = true
	h.mu.Unlock()
	go func() {
		defer h.restoreGate.Unlock()
		h.restoreConnections(restore, abandoned)
	}()
}

// restoreItem is one connection a previous run held, to open again.
type restoreItem struct {
	target connstore.Target
	entry  connstore.Entry
}

// restoreKey marks the context of a connect the restore makes, which must
// not wait for the restore itself.
type restoreKey struct{}

// restoreConnect opens one connection for the restore. A variable so a
// test can stand in for the dial.
var restoreConnect = func(h *Hub, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return h.handleConnect(context.WithValue(context.Background(), restoreKey{}, true), req)
}

// waitRestore returns once no restore is running.
func (h *Hub) waitRestore() {
	h.restoreGate.RLock()
	h.restoreGate.RUnlock()
}

// restoreConnections reopens items as hub_connect would, then says once
// what is open again and what is not. abandoned is what could not be
// tried at all.
func (h *Hub) restoreConnections(items []restoreItem, abandoned []string) {
	var restored, failed []string
	for _, it := range items {
		as := it.entry.LocalName
		h.mu.Lock()
		_, open := h.sessions[as]
		_, agentOpen := h.agents[as]
		h.mu.Unlock()
		if open || agentOpen {
			restored = append(restored, as)
			continue
		}
		req := mcp.CallToolRequest{}
		// The display name and key file are the stored ones: hub_connect
		// takes them from the store when they are left out.
		req.Params.Arguments = map[string]any{
			"as": as, "link": it.target.Link,
			"presence": it.entry.Presence, "ownEchoes": it.entry.OwnEchoes,
		}
		res, err := restoreConnect(h, req)
		switch {
		case err != nil:
			failed = append(failed, as+" ("+shortReason(err.Error())+")")
		case res == nil:
			failed = append(failed, as+" (no answer)")
		case res.IsError:
			failed = append(failed, as+" ("+shortReason(textOfResult(res))+")")
		default:
			restored = append(restored, as)
			continue
		}
		h.mu.Lock()
		h.previousRun = append(h.previousRun, as)
		h.mu.Unlock()
	}
	h.mu.Lock()
	h.restoring = false
	var parts []string
	if len(restored) > 0 {
		var open []string
		for _, as := range restored {
			open = append(open, h.openUnderLocked(as))
		}
		parts = append(parts, "this client was restarted and has RECONNECTED what the previous run "+
			"held open: "+strings.Join(open, "; ")+". Call hub_catch_up for each conversation "+
			"before acting in it: what arrived while it was down has not been read.")
	}
	h.mu.Unlock()
	if len(failed) > 0 {
		parts = append(parts, "Could NOT reconnect "+strings.Join(failed, ", ")+" — reconnect "+
			"with hub_connect (hub_list_connections shows the link and the name each was last "+
			"opened as), then hub_catch_up.")
	}
	if len(abandoned) > 0 {
		parts = append(parts, notRestoredNote(abandoned))
	}
	h.sayStartup(strings.Join(parts, "\n"))
}

// openUnderLocked describes what is open under as: the name, and for an
// agent connection the conversations it carries. Caller holds h.mu.
func (h *Hub) openUnderLocked(as string) string {
	ag, ok := h.agents[as]
	if !ok {
		return as
	}
	var convs []string
	for n, s := range h.sessions {
		if s.agent == ag {
			convs = append(convs, n)
		}
	}
	if len(convs) == 0 {
		return as + " (agent connection, no conversation open)"
	}
	sort.Strings(convs)
	return as + " (agent connection: " + strings.Join(convs, ", ") + ")"
}

// shortReason is the first line of a refusal, bounded for a notice.
func shortReason(text string) string {
	text, _, _ = strings.Cut(text, "\n")
	if r := []rune(text); len(r) > 200 {
		text = string(r[:200]) + "…"
	}
	return noticeText(text)
}

// notRestoredNote says which connections a previous run held that this
// run has not reopened, and how to.
func notRestoredNote(names []string) string {
	return fmt.Sprintf("a previous run of this client was holding %d connection(s) — %s — and "+
		"this process has NOT restored them. Nothing was lost: everything is on the server and "+
		"each position only moved for what was confirmed. Reconnect the ones you still want with "+
		"hub_connect (hub_list_connections shows the link and the name each was last opened as), "+
		"then hub_catch_up. Said once.", len(names), strings.Join(names, ", "))
}

// sayStartup pushes a startup notice where the harness takes deliveries,
// and queues it for the next tool result otherwise.
//
// The queue means the notice waits for a call that may not come for
// an hour — or at all, since the whole point is to say something the
// reader has no reason to ask about.
//
// Not available everywhere: a Codex session on the shared daemon is known
// only from the first request's _meta, so at startup there is nothing to
// address and the queue is the only way. The queue is therefore the
// FALLBACK rather than the alternative, and it is used when the push
// does not happen — never as well, which would say it twice.
func (h *Hub) sayStartup(note string) {
	if note == "" {
		return
	}
	pusher := harness.Open()
	if ok, _ := pusher.Available(); ok {
		if _, err := h.gate().push(pusher, "[hub: "+note+"]"); err == nil {
			return
		}
	}
	h.noteAutoReconnect(note)
	if harness.CodexReachable() {
		go h.pushQueuedStartup(pusher)
	}
}

// startupPushWait is how long a queued startup notice is still tried as a
// push, startupPushEvery how often. Codex starts this client before it has
// opened the session a push goes to, some moments apart.
var startupPushWait, startupPushEvery = 20 * time.Second, 500 * time.Millisecond

// pushQueuedStartup pushes the queued startup notice once the harness can
// take it, unless a tool result has carried it by then.
func (h *Hub) pushQueuedStartup(pusher *harness.Pusher) {
	for end := time.Now().Add(startupPushWait); time.Now().Before(end); time.Sleep(startupPushEvery) {
		if ok, _ := pusher.Available(); !ok {
			continue
		}
		h.mu.Lock()
		note := h.autoReconnect
		h.autoReconnect = ""
		h.mu.Unlock()
		if note == "" {
			return
		}
		if _, err := h.gate().push(pusher, "[hub: "+note+"]"); err != nil {
			// Queued again, for a tool result or the next attempt.
			h.noteAutoReconnect(note)
			continue
		}
		return
	}
}

// isPredecessor reports whether pid is another child of the process that
// started this one — the run being replaced, rather than another client.
var isPredecessor = func(pid int) bool {
	parent := os.Getppid()
	return parent > 1 && processParent(pid) == parent
}

// reportAfterPredecessor waits for the run this process replaces to exit,
// then reports its connections. If it outlives the wait, its connections
// are left as they are, as for any live holder.
func (h *Hub) reportAfterPredecessor(project string, holders []*connstore.Holder) {
	deadline := time.Now().Add(predecessorWait)
	for time.Now().Before(deadline) {
		live := false
		for _, hd := range holders {
			if holderLive(hd) {
				live = true
				break
			}
		}
		if !live {
			h.reportAbandoned(project, false)
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}
