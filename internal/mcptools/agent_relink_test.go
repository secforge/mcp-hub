package mcptools

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/agenttest"
	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/wire"
)

// freshLinkFor is the link a server issues an existing agent in place of
// its first one.
func freshLinkFor(srv *agenttest.Server, agentID string) string {
	return srv.AgentURL() + "#fresh-token&agent=" + agentID
}

func connectFresh(h *Hub, as, link string) *mcp.CallToolResult {
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": as, "link": link}
	res, _ := h.handleConnect(context.Background(), req)
	return res
}

func TestAFreshLinkTakesOverTheStoredAgentItNames(t *testing.T) {
	srv := agenttest.New(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	h := NewHub()
	connectAgentForTest(t, h, srv)
	old := h.allAgents()[0].target
	name := childNamed(t, h, "conv-1").name
	h.handleDisconnect(context.Background(), connReqFor("desk"))
	if err := connstore.SetCatchUp(connstore.AgentConvTarget(old, "conv-1"), connstore.CatchUpState{Cursor: "cur-7"}); err != nil {
		t.Fatal(err)
	}

	fresh := freshLinkFor(srv, agenttest.AgentID)
	if res := connectFresh(h, "desk", fresh); res.IsError {
		t.Fatalf("connect with the fresh link: %s", textOf(res))
	}

	hs := srv.Headers()
	first, last := hs[0], hs[len(hs)-1]
	if last.Get("Agent-Secret") != first.Get("Agent-Secret") || last.Get("Agent-Id") != agenttest.AgentID {
		t.Fatalf("the fresh link was not dialled with the stored identity: secret %q (was %q), id %q",
			last.Get("Agent-Secret"), first.Get("Agent-Secret"), last.Get("Agent-Id"))
	}
	if ag := h.allAgents(); len(ag) != 1 || ag[0].linkNow() != fresh {
		t.Fatalf("the agent does not use the fresh link")
	}
	if got := childNamed(t, h, "conv-1").name; got != name {
		t.Fatalf("the conversation came back as %q, was %q", got, name)
	}
	if _, ok, _ := connstore.Get(old); ok {
		t.Fatal("the old link is still stored")
	}
	nt := connstore.Target{Project: old.Project, Link: fresh}
	if cs, ok, _ := connstore.GetCatchUp(connstore.AgentConvTarget(nt, "conv-1")); !ok || cs.Cursor == "" {
		t.Fatalf("the conversation's read position did not move with the agent: %+v", cs)
	}
}

func TestAFreshLinkSwitchesAnOpenAgentInPlace(t *testing.T) {
	srv := agenttest.New(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	srv.SupersedeWith = 4004
	h := NewHub()
	connectAgentForTest(t, h, srv)
	name := childNamed(t, h, "conv-1").name

	fresh := freshLinkFor(srv, agenttest.AgentID)
	res := connectFresh(h, "desk", fresh)
	if res.IsError {
		t.Fatalf("connect with the fresh link: %s", textOf(res))
	}
	ags := h.allAgents()
	if len(ags) != 1 || ags[0].name != "desk" || ags[0].linkNow() != fresh {
		t.Fatalf("expected the one agent \"desk\" on the fresh link")
	}
	s := childNamed(t, h, "conv-1")
	if s.name != name {
		t.Fatalf("the conversation is now %q, was %q", s.name, name)
	}
	waitUntil(t, "the conversation to be open on the fresh link", func() bool {
		c, _ := s.activeConn()
		return c != nil && c.Connected()
	})

	time.Sleep(200 * time.Millisecond)
	if ags := h.allAgents(); len(ags) != 1 {
		t.Fatal("the superseded socket's close ended the agent")
	}
	srv.SupersedeWith = 0
	srv.Drop()
	waitUntil(t, "the agent to reconnect", func() bool { return srv.Dials() == 3 })
	hs := srv.Headers()
	if got := hs[len(hs)-1].Get("Authorization"); !strings.Contains(got, "fresh-token") {
		t.Fatalf("a reconnect after the switch dialled %q, not the fresh link", got)
	}
}

func TestAFreshLinkAnsweredByAnotherAgentChangesNothing(t *testing.T) {
	srv := agenttest.New(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	h := NewHub()
	connectAgentForTest(t, h, srv)
	old := h.allAgents()[0].target
	h.handleDisconnect(context.Background(), connReqFor("desk"))

	srv.AnswerAs = "b0000000-0000-4000-8000-000000000002"
	fresh := freshLinkFor(srv, agenttest.AgentID)
	if res := connectFresh(h, "desk", fresh); !res.IsError {
		t.Fatalf("a fresh link answered by another agent was taken: %s", textOf(res))
	}
	if e, ok, _ := connstore.Get(old); !ok || !e.Agent {
		t.Fatal("the stored agent was changed")
	}
	if _, ok, _ := connstore.Get(connstore.Target{Project: old.Project, Link: fresh}); ok {
		t.Fatal("something was stored under the fresh link")
	}
	if len(h.allAgents()) != 0 {
		t.Fatal("an agent is open")
	}
}

func TestAFreshLinkNamingNoStoredAgentConnectsAsANewOne(t *testing.T) {
	srv := agenttest.New(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	h := NewHub()
	t.Setenv("MCP_HUB_PROJECT_DIR", "/agent-test/"+t.Name())
	res := connectFresh(h, "desk", freshLinkFor(srv, agenttest.AgentID))
	if res.IsError {
		t.Fatalf("connect: %s", textOf(res))
	}
	t.Cleanup(func() { h.handleDisconnect(context.Background(), connReqFor("desk")) })
	if len(h.allAgents()) != 1 {
		t.Fatal("no agent is open")
	}
}

func TestAnAgentClosedWhileItsFreshLinkIsDialledStaysClosed(t *testing.T) {
	srv := agenttest.New(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	h := NewHub()
	connectAgentForTest(t, h, srv)
	hold := make(chan struct{})
	srv.HoldDial = hold
	before := len(srv.Headers())
	done := make(chan *mcp.CallToolResult, 1)
	go func() { done <- connectFresh(h, "desk", freshLinkFor(srv, agenttest.AgentID)) }()
	waitUntil(t, "the fresh link's dial to arrive", func() bool { return len(srv.Headers()) > before })
	h.handleDisconnect(context.Background(), connReqFor("desk"))
	srv.HoldDial = nil
	close(hold)
	res := <-done
	if !res.IsError {
		t.Fatalf("a relink of a closed agent was reported as done: %s", textOf(res))
	}
	if len(h.allAgents()) != 0 || len(h.allSessions()) != 0 {
		t.Fatal("the closed agent came back")
	}
}

func TestADroppedAgentGivenAFreshLinkIsNotEndedByItsOldOne(t *testing.T) {
	srv := agenttest.New(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	h := NewHub()
	connectAgentForTest(t, h, srv)
	srv.RefuseToken = "agent-token"
	srv.Drop()
	waitUntil(t, "the agent to notice the drop", func() bool {
		ag := h.allAgents()[0]
		ag.mu.Lock()
		defer ag.mu.Unlock()
		return ag.reconnecting
	})
	if res := connectFresh(h, "desk", freshLinkFor(srv, agenttest.AgentID)); res.IsError {
		t.Fatalf("connect with the fresh link: %s", textOf(res))
	}
	time.Sleep(3 * time.Second)
	ags := h.allAgents()
	if len(ags) != 1 || ags[0].linkNow() != freshLinkFor(srv, agenttest.AgentID) {
		t.Fatal("the agent on the fresh link was ended")
	}
	s := childNamed(t, h, "conv-1")
	if c, _ := s.activeConn(); c == nil || !c.Connected() {
		t.Fatal("its conversation is not open")
	}
}
