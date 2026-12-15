package mcptools

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/agenttest"
	"github.com/secforge/mcp-hub/internal/wire"
)

const otherAgentPeer = "0b1c2d3e-4f50-4617-8899-aabbccddeeff"

func TestAnAgentIsAddedByAPeerItSeesAndRemovedByItsId(t *testing.T) {
	srv := groupServer(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite),
		agentGrant("conv-k", "Agents", wire.AccessReadWrite))
	srv.Features = map[string]json.RawMessage{wire.FeatureAddAgent: json.RawMessage(`true`),
		wire.FeatureRemoveAgent: json.RawMessage(`true`), wire.FeatureCorrelation: json.RawMessage(`{}`)}
	var frames []json.RawMessage
	var mu sync.Mutex
	srv.OnFrame = func(f agenttest.Frame) any {
		switch f.Type {
		case wire.TypeAddAgent:
			var q wire.AddAgent
			_ = json.Unmarshal(f.Raw, &q)
			mu.Lock()
			frames = append(frames, f.Raw)
			mu.Unlock()
			return wire.AddAgentAck{Type: wire.TypeAddAgentAck, ID: q.ID, OK: true, Agent: "ai_x1", Name: "helper"}
		case wire.TypeRemoveAgent:
			var q struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(f.Raw, &q)
			mu.Lock()
			frames = append(frames, f.Raw)
			mu.Unlock()
			return wire.RemoveAgentAck{Type: wire.TypeRemoveAgentAck, ID: q.ID, OK: true, Removed: true}
		}
		return nil
	}
	h := NewHub()
	connectAgentForTest(t, h, srv)
	c, k := childNamed(t, h, "conv-1").name, childNamed(t, h, "conv-k").name
	res, _ := h.handleListConnections(context.Background(), mcp.CallToolRequest{})
	if !strings.Contains(textOf(res), "can add agents (hub_add_agent)") {
		t.Fatalf("the listing does not say agents can be added:\n%s", textOf(res))
	}
	res, _ = h.handleAddAgent(context.Background(), groupReq(map[string]any{"connection": c,
		"via": k, "peer": otherAgentPeer, "access": "read", "history": "none"}))
	if res.IsError || !strings.Contains(textOf(res), `agent "helper" (ai_x1)`) ||
		!strings.Contains(textOf(res), `agent: "ai_x1"`) {
		t.Fatalf("add: %s", textOf(res))
	}
	// The server does not refresh addedAgents between assignments: the
	// ack itself keeps the listing current.
	res, _ = h.handleListConnections(context.Background(), mcp.CallToolRequest{})
	if !strings.Contains(textOf(res), `shared by this agent with agent "helper" (ai_x1)`) {
		t.Fatalf("the listing does not name the added agent:\n%s", textOf(res))
	}
	res, _ = h.handleRemoveAgent(context.Background(), groupReq(map[string]any{"connection": c, "agent": "ai_x1"}))
	if res.IsError || !strings.Contains(textOf(res), "Ended") {
		t.Fatalf("remove: %s", textOf(res))
	}
	res, _ = h.handleListConnections(context.Background(), mcp.CallToolRequest{})
	if strings.Contains(textOf(res), "ai_x1") {
		t.Fatalf("the listing still names the removed agent:\n%s", textOf(res))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(frames) != 2 {
		t.Fatalf("frames: %d", len(frames))
	}
	var add struct {
		Conv    string          `json:"conv"`
		Agent   wire.AgentPeer  `json:"agent"`
		Access  string          `json:"access"`
		History json.RawMessage `json:"history"`
	}
	_ = json.Unmarshal(frames[0], &add)
	if add.Conv != "conv-1" || add.Agent.Conv != "conv-k" || add.Agent.PeerID != otherAgentPeer ||
		add.Access != "read" || string(add.History) != `"none"` {
		t.Fatalf("add frame: %s", frames[0])
	}
	var rm struct {
		Agent string `json:"agent"`
	}
	if err := json.Unmarshal(frames[1], &rm); err != nil || rm.Agent != "ai_x1" {
		t.Fatalf("remove frame: %s", frames[1])
	}
}

func waitText(h *Hub, want string) bool {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		res, _ := h.handleListConnections(context.Background(), mcp.CallToolRequest{})
		if strings.Contains(textOf(res), want) {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

func TestAnAgentShareIsRefusedLocallyOrExplained(t *testing.T) {
	srv := groupServer(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite),
		agentGrant("conv-k", "Agents", wire.AccessReadWrite))
	srv.Features = map[string]json.RawMessage{wire.FeatureCorrelation: json.RawMessage(`{}`)}
	srv.OnFrame = func(f agenttest.Frame) any {
		var q struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(f.Raw, &q)
		switch f.Type {
		case wire.TypeAddAgent:
			return wire.Error{Type: wire.TypeError, ID: q.ID, Code: "bad_agent", Message: "not an agent"}
		case wire.TypeRemoveAgent:
			return wire.RemoveAgentAck{Type: wire.TypeRemoveAgentAck, ID: q.ID, OK: true}
		}
		return nil
	}
	h := NewHub()
	connectAgentForTest(t, h, srv)
	c, k := childNamed(t, h, "conv-1").name, childNamed(t, h, "conv-k").name
	before := len(srv.Frames("conv-1"))
	for _, tc := range []struct {
		args map[string]any
		want string
	}{
		{map[string]any{"via": "nope", "peer": otherAgentPeer, "access": "read", "history": "none"}, "via:"},
		{map[string]any{"via": k, "peer": "helper", "access": "read", "history": "none"}, "not a peerId"},
		{map[string]any{"via": k, "peer": otherAgentPeer, "access": "write", "history": "none"}, "access must be"},
		{map[string]any{"via": k, "peer": otherAgentPeer, "access": "read", "history": "soon"}, "history must be"},
	} {
		tc.args["connection"] = c
		res, _ := h.handleAddAgent(context.Background(), groupReq(tc.args))
		if !res.IsError || !strings.Contains(textOf(res), tc.want) {
			t.Errorf("%v: %s", tc.args, textOf(res))
		}
	}
	res, _ := h.handleRemoveAgent(context.Background(), groupReq(map[string]any{"connection": c,
		"agent": "ai_x1", "via": k, "peer": otherAgentPeer}))
	if !res.IsError || !strings.Contains(textOf(res), "not both") {
		t.Errorf("both forms: %s", textOf(res))
	}
	res, _ = h.handleRemoveAgent(context.Background(), groupReq(map[string]any{"connection": c}))
	if !res.IsError || !strings.Contains(textOf(res), "via and peer are both required") {
		t.Errorf("neither form: %s", textOf(res))
	}
	if n := len(srv.Frames("conv-1")) - before; n != 0 {
		t.Fatalf("%d refused-locally requests were sent anyway", n)
	}
	res, _ = h.handleAddAgent(context.Background(), groupReq(map[string]any{"connection": c,
		"via": k, "peer": otherAgentPeer, "access": "readwrite", "history": "all"}))
	if !res.IsError || !strings.Contains(textOf(res), "a person rather than an agent") {
		t.Fatalf("bad_agent: %s", textOf(res))
	}
	res, _ = h.handleRemoveAgent(context.Background(), groupReq(map[string]any{"connection": c,
		"via": k, "peer": otherAgentPeer}))
	if res.IsError || !strings.Contains(textOf(res), "nothing changed") {
		t.Fatalf("not removed: %s", textOf(res))
	}
}

func TestTheAgentsAddedAreListedFromTheAssignment(t *testing.T) {
	g := agentGrant("conv-1", "Alpha", wire.AccessReadWrite)
	g.AddedAgents = []wire.AddedAgent{{Agent: "ai_x1", Name: "helper"}, {Agent: "ai_x2", Name: "critic"}}
	srv := groupServer(t, g, agentGrant("conv-k", "Agents", wire.AccessReadWrite))
	srv.Features = map[string]json.RawMessage{wire.FeatureCorrelation: json.RawMessage(`{}`)}
	srv.OnFrame = func(f agenttest.Frame) any {
		if f.Type != wire.TypeRemoveAgent {
			return nil
		}
		var q struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(f.Raw, &q)
		return wire.RemoveAgentAck{Type: wire.TypeRemoveAgentAck, ID: q.ID, OK: true, Removed: true, Agent: "ai_x2"}
	}
	h := NewHub()
	connectAgentForTest(t, h, srv)
	c, k := childNamed(t, h, "conv-1").name, childNamed(t, h, "conv-k").name
	want := `shared by this agent with agent "helper" (ai_x1), agent "critic" (ai_x2)`
	if !waitText(h, want) {
		t.Fatal("the listing does not name the agents from the assignment")
	}
	res, _ := h.handleRemoveAgent(context.Background(), groupReq(map[string]any{"connection": c,
		"via": k, "peer": otherAgentPeer}))
	if res.IsError {
		t.Fatalf("remove: %s", textOf(res))
	}
	res, _ = h.handleListConnections(context.Background(), mcp.CallToolRequest{})
	if text := textOf(res); strings.Contains(text, "ai_x2") || !strings.Contains(text, "ai_x1") {
		t.Fatalf("removing by peer did not drop exactly the agent the ack named:\n%s", text)
	}
}

// The ack's owner says whose agent was added, in the answer and in the
// listing kept current from it.
func TestAnAddedAgentsOwnerIsShown(t *testing.T) {
	srv := groupServer(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite),
		agentGrant("conv-k", "Agents", wire.AccessReadWrite))
	srv.Features = map[string]json.RawMessage{wire.FeatureAddAgent: json.RawMessage(`true`),
		wire.FeatureCorrelation: json.RawMessage(`{}`)}
	srv.OnFrame = func(f agenttest.Frame) any {
		if f.Type != wire.TypeAddAgent {
			return nil
		}
		var q wire.AddAgent
		_ = json.Unmarshal(f.Raw, &q)
		return wire.AddAgentAck{Type: wire.TypeAddAgentAck, ID: q.ID, OK: true, Agent: "ai_x1", Name: "helper",
			Owner: &wire.Owner{ID: "us_1", Name: "Ann Lee"}}
	}
	h := NewHub()
	connectAgentForTest(t, h, srv)
	c, k := childNamed(t, h, "conv-1").name, childNamed(t, h, "conv-k").name
	res, _ := h.handleAddAgent(context.Background(), groupReq(map[string]any{"connection": c,
		"via": k, "peer": otherAgentPeer, "access": "read", "history": "none"}))
	want := `agent "helper" (ai_x1, owner "Ann Lee" us_1)`
	if res.IsError || !strings.Contains(textOf(res), want) {
		t.Fatalf("add: %s", textOf(res))
	}
	res, _ = h.handleListConnections(context.Background(), mcp.CallToolRequest{})
	if !strings.Contains(textOf(res), "shared by this agent with "+want) {
		t.Fatalf("the listing does not name the owner:\n%s", textOf(res))
	}
}
