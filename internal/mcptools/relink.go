package mcptools

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/hubconn"
)

// freshLinkAgent reads the agent id a server writes into a fresh link it
// issues an existing agent: "agentUrl#token&agent=<id>". at is the link
// before its fragment.
func freshLinkAgent(link string) (at, id string, ok bool) {
	at, frag, found := strings.Cut(link, "#")
	if !found {
		return "", "", false
	}
	parts := strings.Split(frag, "&")
	for _, part := range parts[1:] {
		if v, isID := strings.CutPrefix(part, "agent="); isID && v != "" {
			return at, v, true
		}
	}
	return "", "", false
}

// storedAgentFor finds the agent connection stored in project that the
// fresh link names: the same endpoint, the same agent id, and a secret to
// present. The fresh link itself never matches.
func storedAgentFor(project, link string) (connstore.Target, connstore.Entry, bool) {
	at, id, ok := freshLinkAgent(link)
	if !ok {
		return connstore.Target{}, connstore.Entry{}, false
	}
	entries, err := connstore.ListForProject(project)
	if err != nil {
		return connstore.Target{}, connstore.Entry{}, false
	}
	for _, le := range entries {
		endpoint, _, _ := strings.Cut(le.Target.Link, "#")
		if le.Entry.Agent && le.Entry.PeerID == id && endpoint == at && le.Target.Link != link &&
			le.Entry.ReconnectSecret != "" {
			return le.Target, le.Entry, true
		}
	}
	return connstore.Target{}, connstore.Entry{}, false
}

// relinkRefusal is what a fresh link that was not taken answers.
func relinkRefusal(why string) *mcp.CallToolResult {
	return mcp.NewToolResultError(why + " Nothing was changed: the agent keeps the link it had.")
}

// relinkOpenAgent takes a fresh link for an agent connection that is open
// in this client: it dials the link with the agent's identity, and only
// when the server answers as that agent does the agent move to it, with
// its conversations, names and read positions. nil when the link names no
// open agent.
func (h *Hub) relinkOpenAgent(ctx context.Context, req mcp.CallToolRequest) *mcp.CallToolResult {
	link := req.GetString("link", "")
	target := targetForLink(ctx, link)
	if dir := req.GetString("projectDir", ""); dir != "" && filepath.IsAbs(dir) {
		target.Project = connstore.NormalizeProject(dir)
	}
	from, stored, ok := storedAgentFor(target.Project, link)
	if !ok {
		return nil
	}
	var ag *agentSession
	for _, a := range h.allAgents() {
		if a.targetNow() == from {
			ag = a
		}
	}
	if ag == nil {
		return nil
	}
	ag.mu.Lock()
	if ag.relinking || ag.leaving {
		ag.mu.Unlock()
		return relinkRefusal(fmt.Sprintf("Agent connection %q is being switched or closed right now.", ag.name))
	}
	ag.relinking = true
	ag.mu.Unlock()
	conn, a, err := hubconn.DialAny(link, hubconn.DialOptions{
		ReconnectSecret: stored.ReconnectSecret, AgentID: stored.PeerID, Name: ag.display,
	})
	if res := checkRelinkDial(conn, a, err, stored.PeerID); res != nil {
		return ag.relinkFailed(res)
	}

	// The store and the agent switch together, under opMu, so nothing
	// opens a conversation under the old link in between, and an agent
	// closed while the link was dialled stays closed.
	ag.opMu.Lock()
	ag.mu.Lock()
	leaving := ag.leaving
	ag.mu.Unlock()
	if leaving {
		ag.opMu.Unlock()
		a.Close()
		ag.mu.Lock()
		ag.relinking = false
		ag.mu.Unlock()
		return relinkRefusal(fmt.Sprintf("Agent connection %q was closed while the fresh link was "+
			"being dialled.", ag.name))
	}
	if err := connstore.Relink(target.Project, from.Link, link); err != nil {
		ag.opMu.Unlock()
		a.Close()
		return ag.relinkFailed(relinkRefusal(fmt.Sprintf("The fresh link answered as this agent, but "+
			"it could not be stored: %v.", err)))
	}
	ag.mu.Lock()
	prev := ag.agent
	// The new socket is the agent's before relinking ends, so the old
	// one's close is stale by then; the new generation ends any
	// reconnect of the old link still under way.
	ag.agent = a
	ag.link, ag.target = link, target
	ag.relinking = false
	ag.gen++
	ag.mu.Unlock()
	opened, failed := ag.install(a)
	ag.opMu.Unlock()
	a.OnEvent(func(ev hubconn.AgentEvent) { ag.handleEvent(a, ev) })
	if prev != nil {
		prev.Close()
	}
	_ = connstore.Upsert(target, connstore.Entry{
		PeerID: a.AgentID(), Name: a.Name(), LocalName: ag.name, ReconnectSecret: stored.ReconnectSecret,
		LastConnectedAt: time.Now().UTC(), Connected: true, Holder: selfHolder(), Agent: true,
		Realm: stored.Realm, Presence: ag.presence, OwnEchoes: ag.ownEchoes,
	})
	text := fmt.Sprintf("Agent connection %q now uses the fresh link. Its identity, its conversations "+
		"under the same names and their read positions are kept; %d conversation(s) are open.",
		ag.name, len(opened))
	if len(failed) > 0 {
		text += fmt.Sprintf(" %d could not be opened; hub_list_connections says why.", len(failed))
	}
	return mcp.NewToolResultText(text)
}

// relinkFailed ends a relink that did not happen. The agent keeps its
// link; if the dial cost it its socket all the same (the server closes a
// superseded one), what follows is what follows any drop, and the answer
// says so instead of claiming nothing changed.
func (ag *agentSession) relinkFailed(res *mcp.CallToolResult) *mcp.CallToolResult {
	ag.mu.Lock()
	ag.relinking = false
	prev := ag.agent
	ag.mu.Unlock()
	if prev == nil || prev.Connected() {
		return res
	}
	reason, permanent := prev.PermanentFailure()
	ag.scheduleReconnect(prev)
	if permanent {
		return mcp.NewToolResultError(fmt.Sprintf("The fresh link was not taken, and agent connection "+
			"%q lost its socket meanwhile (%s), so it has ended. Connect the fresh link again.",
			ag.name, reason))
	}
	return res
}

// checkRelinkDial accepts a dial of a fresh link only if it answered as
// the agent agentID; otherwise it closes what the dial opened and says why.
func checkRelinkDial(conn *hubconn.Conn, a *hubconn.Agent, err error, agentID string) *mcp.CallToolResult {
	if err != nil {
		return relinkRefusal(fmt.Sprintf("The fresh link could not be connected with this agent's "+
			"identity: %v.", err))
	}
	if a == nil {
		if conn != nil {
			conn.Close()
		}
		return relinkRefusal("The fresh link answered as a single conversation, not as an agent.")
	}
	if a.AgentID() != agentID {
		a.Close()
		return relinkRefusal(fmt.Sprintf("The fresh link answered as agent %s, not as the stored agent "+
			"%s it names.", a.AgentID(), agentID))
	}
	return nil
}
