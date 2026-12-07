//go:build livetest

package mcptools

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/hubconn"
)

// TestLiveAgentUpgrade moves a throwaway session on a real server into a
// new agent, from a store and scope of its own. HUB_LIVE_JOIN is the
// server's join URL without a fragment, HUB_LIVE_CREATE_TOKEN a token that
// creates a session there.
func TestLiveAgentUpgrade(t *testing.T) {
	join, token := os.Getenv("HUB_LIVE_JOIN"), os.Getenv("HUB_LIVE_CREATE_TOKEN")
	if join == "" || token == "" {
		t.Skip("HUB_LIVE_JOIN and HUB_LIVE_CREATE_TOKEN are not set")
	}
	project := upgradeScope(t)
	link := join + "#" + uuid.NewString()
	from := connstore.Target{Project: project, Link: link}
	secret := uuid.NewString()
	if err := connstore.SetReconnectSecret(from, secret); err != nil {
		t.Fatal(err)
	}

	h := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": "live", "link": link, "createToken": token,
		"topic": "agent upgrade live test", "name": "mcp-hub-livetest"}
	res, err := h.handleConnect(context.Background(), req)
	t.Logf("first connect:\n%s", textOf(res))
	if err != nil || res.IsError || !strings.Contains(textOf(res), "MOVED just now") {
		t.Fatal("the session did not move")
	}
	live := mustSession(t, h, "live")
	if live.agent == nil {
		t.Fatal("live is not a conversation of the agent")
	}
	sent, _ := h.handleSend(context.Background(), sendReq("live", "agent upgrade live test: sent through the agent"))
	t.Logf("send: %s", textOf(sent))
	if sent.IsError {
		t.Fatal("send failed")
	}
	stored, _, _ := connstore.Get(from)
	convEntry, _, _ := connstore.Get(connstore.AgentConvTarget(
		connstore.Target{Project: project, Link: stored.MovedTo.Agent}, stored.MovedTo.Conv))
	agentName := live.agent.name
	h.handleDisconnect(context.Background(), connReqFor(agentName))

	// The old identity, dialled directly, is answered as moved.
	_, _, err = hubconn.DialAny(link, hubconn.DialOptions{ReconnectSecret: secret, AgentID: convEntry.PeerID})
	t.Logf("old identity dialled: %v", err)
	if !hubconn.Moved(err) {
		t.Fatal("the old identity was not answered as moved")
	}

	// A new process opens it through the agent from the old link.
	h2 := NewHub()
	t.Cleanup(func() {
		for _, ag := range h2.allAgents() {
			h2.handleDisconnect(context.Background(), connReqFor(ag.name))
		}
	})
	req.Params.Arguments = map[string]any{"as": "live", "link": link}
	res, err = h2.handleConnect(context.Background(), req)
	t.Logf("second connect:\n%s", textOf(res))
	if err != nil || res.IsError || !strings.Contains(textOf(res), "has MOVED") {
		t.Fatal("the moved link did not open on the agent")
	}
	if s := mustSession(t, h2, "live"); s.agent == nil {
		t.Fatal("live is not on the agent")
	}
}
