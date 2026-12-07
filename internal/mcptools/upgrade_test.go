package mcptools

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/agenttest"
	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/wire"
)

// upgradeServer is a fake server holding single links that it offers to
// move into the agent agenttest stands for. The conversation behind link
// token X is "ag_X" on the agent, with agenttest's peer id for it, the
// same on the link as on the agent.
type upgradeServer struct {
	t     *testing.T
	srv   *httptest.Server
	agent *agenttest.Server

	mu      sync.Mutex
	commits map[string]string
	moved   map[string]bool
	headers []http.Header
	// refuse answers every agentUpgrade with this code.
	refuse string
	// agentURL, when set, is the agent address offered in place of the
	// fake agent's own.
	agentURL string
	// dead holds link tokens the server refuses for good, with 403.
	dead map[string]bool
	// sameConv maps a link token to another token whose conversation it
	// is: its move answers "duplicate".
	sameConv map[string]string
}

func newUpgradeServer(t *testing.T) *upgradeServer {
	us := &upgradeServer{t: t, agent: agenttest.New(t), commits: map[string]string{},
		moved: map[string]bool{}, sameConv: map[string]string{}, dead: map[string]bool{}}
	// The agent is served on the links' own origin, as a server does.
	mux := http.NewServeMux()
	mux.Handle("/agent/join", us.agent.Handler())
	mux.HandleFunc("/", us.serve)
	us.srv = httptest.NewServer(mux)
	t.Cleanup(us.srv.Close)
	return us
}

func (us *upgradeServer) link(token string) string {
	return "ws" + strings.TrimPrefix(us.srv.URL, "http") + "/hub/join#" + token
}

func (us *upgradeServer) conv(token string) string {
	us.mu.Lock()
	defer us.mu.Unlock()
	if other, ok := us.sameConv[token]; ok {
		token = other
	}
	return "ag_" + token
}

func (us *upgradeServer) serve(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	us.mu.Lock()
	us.headers = append(us.headers, r.Header.Clone())
	moved := us.moved[token]
	dead := us.dead[token]
	us.mu.Unlock()
	if dead {
		http.Error(w, "this agent was removed from the session", http.StatusForbidden)
		return
	}
	ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer ws.Close()
	if moved {
		ws.WriteJSON(map[string]any{"type": "error", "code": "moved", "message": "moved into an agent"})
		ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(wire.CloseMoved, "moved"))
		return
	}
	conv := us.conv(token)
	features := map[string]json.RawMessage{"correlation": json.RawMessage(`{}`)}
	if strings.Contains(r.Header.Get(wire.ClientFeaturesHeader), wire.ClientFeatureAgentUpgrade) {
		agentURL := us.agentURL
		if agentURL == "" {
			agentURL = "ws" + strings.TrimPrefix(us.srv.URL, "http") + "/agent/join"
		}
		offer, _ := json.Marshal(wire.AgentUpgradeFeature{Realm: "realm-1", AgentURL: agentURL})
		features[wire.FeatureAgentUpgrade] = offer
	}
	topic := "Topic " + token
	ws.WriteJSON(wire.Joined{Type: wire.TypeJoined, PeerID: agenttest.PeerFor(conv), Name: "link " + token,
		ServerVersion: wire.ProtocolVersion, CanSend: true, Topic: &topic, Features: features})
	for {
		var f wire.AgentUpgrade
		_, raw, err := ws.ReadMessage()
		if err != nil {
			return
		}
		if wire.FrameType(raw) != wire.TypeAgentUpgrade || json.Unmarshal(raw, &f) != nil {
			continue
		}
		us.mu.Lock()
		refuse := us.refuse
		_, duplicate := us.sameConv[token]
		us.commits[token] = f.Commit
		us.mu.Unlock()
		if refuse != "" {
			ws.WriteJSON(wire.AgentUpgradeAck{Type: wire.TypeAgentUpgradeAck, ID: f.ID, Code: refuse,
				Error: "refused by the test"})
			continue
		}
		claimed := us.agent.Dials() > 0
		ack := wire.AgentUpgradeAck{Type: wire.TypeAgentUpgradeAck, ID: f.ID, OK: !duplicate, Conv: conv,
			Pending: !claimed}
		if duplicate {
			ack.Code = wire.AgentUpgradeDuplicate
		}
		if !duplicate {
			us.agent.Assign(agentGrant(conv, topic, wire.AccessReadWrite))
		}
		ws.WriteJSON(ack)
		if claimed {
			us.mu.Lock()
			us.moved[token] = true
			us.mu.Unlock()
			ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(wire.CloseMoved, "moved"))
			return
		}
	}
}

func (us *upgradeServer) commit(token string) string {
	us.mu.Lock()
	defer us.mu.Unlock()
	return us.commits[token]
}

func connectLink(t *testing.T, h *Hub, as, link string) (string, bool) {
	t.Helper()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": as, "link": link}
	res, err := h.handleConnect(context.Background(), req)
	if err != nil {
		t.Fatalf("connect %s: %v", as, err)
	}
	return textOf(res), !res.IsError
}

func upgradeScope(t *testing.T) string {
	t.Helper()
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	project := "/upgrade-test/" + strings.ReplaceAll(t.Name(), "/", "_")
	t.Setenv("MCP_HUB_PROJECT_DIR", project)
	return connstore.NormalizeProject(project)
}

func TestLinksMoveIntoTheClientsOwnAgentUnderTheirOwnNames(t *testing.T) {
	project := upgradeScope(t)
	us := newUpgradeServer(t)
	h := NewHub()
	t.Cleanup(func() { h.handleDisconnect(context.Background(), connReqFor("agent")) })
	devLink := us.link("dev")
	devTarget := connstore.Target{Project: project, Link: devLink}
	if err := connstore.SetCatchUp(devTarget, connstore.CatchUpState{Cursor: "100.5"}); err != nil {
		t.Fatal(err)
	}

	text, ok := connectLink(t, h, "dev", devLink)
	if !ok || !strings.Contains(text, "MOVED just now") || !strings.Contains(text, `"dev"`) {
		t.Fatalf("first move: %s", text)
	}
	dev := childNamed(t, h, "ag_dev")
	if dev.name != "dev" || dev.agent == nil || dev.agent.name != "agent" {
		t.Fatalf("dev is %q on %v", dev.name, dev.agent)
	}
	hdrs := us.agent.Headers()
	if len(hdrs) != 1 {
		t.Fatalf("agent dialled %d times", len(hdrs))
	}
	token := strings.TrimPrefix(hdrs[0].Get("Authorization"), "Bearer ")
	if us.commit("dev") != agentCommit(token) || len(token) != 43 {
		t.Fatalf("the commit %q does not commit to the token the agent was dialled with", us.commit("dev"))
	}
	stored, _, _ := connstore.Get(devTarget)
	if stored.MovedTo == nil || stored.MovedTo.Conv != "ag_dev" || stored.ReconnectSecret != "" {
		t.Fatalf("dev's entry after the move: %+v", stored)
	}
	convEntry, _, _ := connstore.Get(connstore.AgentConvTarget(
		connstore.Target{Project: project, Link: stored.MovedTo.Agent}, "ag_dev"))
	if convEntry.CatchUp.Cursor != "100.5" || convEntry.LocalName != "dev" || !convEntry.NameChosen {
		t.Fatalf("the conversation did not take dev's position and name: %+v", convEntry)
	}

	// A second link moves into the agent that is open now.
	text, ok = connectLink(t, h, "ops", us.link("ops"))
	if !ok || !strings.Contains(text, "MOVED just now") {
		t.Fatalf("second move: %s", text)
	}
	if ops := childNamed(t, h, "ag_ops"); ops.name != "ops" {
		t.Fatalf("ops opened as %q", ops.name)
	}
	if us.agent.Dials() != 1 {
		t.Fatalf("the agent was dialled again: %d", us.agent.Dials())
	}

	// The same links again, in a new process: the agent carries both.
	h.handleDisconnect(context.Background(), connReqFor("agent"))
	h2 := NewHub()
	t.Cleanup(func() { h2.handleDisconnect(context.Background(), connReqFor("agent")) })
	text, ok = connectLink(t, h2, "dev", devLink)
	if !ok || !strings.Contains(text, "has MOVED") {
		t.Fatalf("reconnect dev: %s", text)
	}
	if childNamed(t, h2, "ag_dev").name != "dev" || childNamed(t, h2, "ag_ops").name != "ops" {
		t.Fatal("the agent did not open both under their names")
	}
	text, ok = connectLink(t, h2, "ops", us.link("ops"))
	if !ok || !strings.Contains(text, "open already") {
		t.Fatalf("reconnect ops: %s", text)
	}
	if us.agent.Dials() != 2 {
		t.Fatalf("dials %d", us.agent.Dials())
	}
}

func TestAnAgentThatCannotBeDialledLeavesTheLinkAsItWas(t *testing.T) {
	project := upgradeScope(t)
	us := newUpgradeServer(t)
	us.agent.RefuseDial = http.StatusUnauthorized
	h := NewHub()
	t.Cleanup(func() { h.handleDisconnect(context.Background(), connReqFor("dev")) })
	devTarget := connstore.Target{Project: project, Link: us.link("dev")}
	_ = connstore.SetCatchUp(devTarget, connstore.CatchUpState{Cursor: "100.5"})
	text, ok := connectLink(t, h, "dev", us.link("dev"))
	if !ok || !strings.Contains(text, "Connected as peer") || !strings.Contains(text, "stays an ordinary connection") {
		t.Fatalf("connect: %s", text)
	}
	if c, _ := mustSession(t, h, "dev").activeConn(); c == nil || !c.Connected() {
		t.Fatal("the link is not connected")
	}
	stored, _, _ := connstore.Get(devTarget)
	if stored.MovedTo != nil || stored.CatchUp.Cursor != "100.5" || stored.ReconnectSecret == "" {
		t.Fatalf("the link's entry was not restored: %+v", stored)
	}
	entries, _ := connstore.ListForProject(project)
	for _, le := range entries {
		if strings.HasSuffix(le.Target.Link, "#ag_dev") {
			t.Fatalf("the conversation's entry stayed: %+v", le)
		}
	}
}

func TestARefusedMoveLeavesTheLinkConnected(t *testing.T) {
	upgradeScope(t)
	us := newUpgradeServer(t)
	us.refuse = "revoked"
	h := NewHub()
	t.Cleanup(func() { h.handleDisconnect(context.Background(), connReqFor("dev")) })
	text, ok := connectLink(t, h, "dev", us.link("dev"))
	if !ok || !strings.Contains(text, "refused the move") || !strings.Contains(text, "revoked") {
		t.Fatalf("connect: %s", text)
	}
	if us.agent.Dials() != 0 {
		t.Fatal("the agent was dialled")
	}
}

func TestASecondLinkToTheSameConversationIsReportedUnderItsName(t *testing.T) {
	upgradeScope(t)
	us := newUpgradeServer(t)
	us.sameConv["copy"] = "dev"
	h := NewHub()
	t.Cleanup(func() { h.handleDisconnect(context.Background(), connReqFor("agent")) })
	if text, ok := connectLink(t, h, "dev", us.link("dev")); !ok {
		t.Fatalf("dev: %s", text)
	}
	text, ok := connectLink(t, h, "copy", us.link("copy"))
	if !ok || !strings.Contains(text, `open already as "dev"`) {
		t.Fatalf("copy: %s", text)
	}
	if childNamed(t, h, "ag_dev").name != "dev" {
		t.Fatal("the conversation lost its name")
	}
}

func TestAMovedLinkThisClientHasNoRecordOfSaysSo(t *testing.T) {
	upgradeScope(t)
	us := newUpgradeServer(t)
	us.moved["elsewhere"] = true
	h := NewHub()
	text, ok := connectLink(t, h, "x", us.link("elsewhere"))
	if ok || !strings.Contains(text, "MOVED") || !strings.Contains(text, "no record") {
		t.Fatalf("connect: %s", text)
	}
}

func mustSession(t *testing.T, h *Hub, name string) *session {
	t.Helper()
	s, err := h.session(name)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestLinksConnectedAtOnceMoveIntoOneAgent(t *testing.T) {
	project := upgradeScope(t)
	us := newUpgradeServer(t)
	h := NewHub()
	t.Cleanup(func() { h.handleDisconnect(context.Background(), connReqFor("agent")) })
	var wg sync.WaitGroup
	for _, name := range []string{"dev", "ops", "qa"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if text, ok := connectLink(t, h, name, us.link(name)); !ok {
				t.Errorf("%s: %s", name, text)
			}
		}()
	}
	wg.Wait()
	for _, name := range []string{"dev", "ops", "qa"} {
		if s := childNamed(t, h, "ag_"+name); s.name != name {
			t.Errorf("%s opened as %q", name, s.name)
		}
	}
	if us.agent.Dials() != 1 {
		t.Fatalf("the agent was dialled %d times", us.agent.Dials())
	}
	entries, _ := connstore.ListForProject(project)
	agents := 0
	for _, le := range entries {
		if le.Entry.Agent {
			agents++
		}
	}
	if agents != 1 {
		t.Fatalf("%d agent entries", agents)
	}
}

func TestALinkNamedLikeTheAgentKeepsItsName(t *testing.T) {
	upgradeScope(t)
	us := newUpgradeServer(t)
	h := NewHub()
	t.Cleanup(func() {
		for _, ag := range h.allAgents() {
			h.handleDisconnect(context.Background(), connReqFor(ag.name))
		}
	})
	if text, ok := connectLink(t, h, "dev", us.link("dev")); !ok {
		t.Fatalf("dev: %s", text)
	}
	// A new process: the agent is not open, and this link asks for the
	// name the agent is stored under.
	h.handleDisconnect(context.Background(), connReqFor("agent"))
	h2 := NewHub()
	t.Cleanup(func() {
		for _, ag := range h2.allAgents() {
			h2.handleDisconnect(context.Background(), connReqFor(ag.name))
		}
	})
	if text, ok := connectLink(t, h2, "agent", us.link("ops")); !ok {
		t.Fatalf("ops: %s", text)
	}
	if s := childNamed(t, h2, "ag_ops"); s.name != "agent" {
		t.Fatalf("ops opened as %q", s.name)
	}
}

func TestAnAgentOnAnotherServerIsNeverCommittedTo(t *testing.T) {
	upgradeScope(t)
	us := newUpgradeServer(t)
	us.agentURL = "wss://elsewhere.example/agent/join"
	h := NewHub()
	t.Cleanup(func() { h.handleDisconnect(context.Background(), connReqFor("dev")) })
	text, ok := connectLink(t, h, "dev", us.link("dev"))
	if !ok || !strings.Contains(text, "agent on another server") {
		t.Fatalf("connect: %s", text)
	}
	if us.commit("dev") != "" {
		t.Fatal("a commit was sent")
	}
}

func TestARealmIsReusedOnlyWithItsAgentAddress(t *testing.T) {
	upgradeScope(t)
	first, second := newUpgradeServer(t), newUpgradeServer(t)
	h := NewHub()
	t.Cleanup(func() {
		for _, ag := range h.allAgents() {
			h.handleDisconnect(context.Background(), connReqFor(ag.name))
		}
	})
	if text, ok := connectLink(t, h, "one", first.link("one")); !ok {
		t.Fatalf("one: %s", text)
	}
	// The second server claims the first one's realm.
	if text, ok := connectLink(t, h, "two", second.link("two")); !ok {
		t.Fatalf("two: %s", text)
	}
	if first.commit("one") == second.commit("two") {
		t.Fatal("the second server was given the first server's commit")
	}
}

func TestAnAgentOnAnotherPortIsAnotherServer(t *testing.T) {
	for link, agent := range map[string]string{
		"wss://relay.example/hub/join#x":     "wss://relay.example:8443/agent/join",
		"ws://127.0.0.1:1000/hub/join#x":     "ws://127.0.0.1:2000/agent/join",
		"wss://relay.example/hub/join#x#y":   "ws://relay.example/agent/join",
		"wss://Relay.example:443/hub/join#x": "wss://relay.example/agent/join",
	} {
		want := strings.HasPrefix(link, "wss://Relay")
		if sameServer(link, agent) != want {
			t.Errorf("sameServer(%q, %q) = %t", link, agent, !want)
		}
	}
}

func TestStoredLinksMoveWithoutASession(t *testing.T) {
	project := upgradeScope(t)
	us := newUpgradeServer(t)
	other := connstore.NormalizeProject("/upgrade-test/other-" + strings.ReplaceAll(t.Name(), "/", "_"))
	store := func(p, token, name string, held bool) connstore.Target {
		target := connstore.Target{Project: p, Link: us.link(token)}
		e := connstore.Entry{ReconnectSecret: "secret-" + token, LocalName: name, PeerID: agenttest.PeerFor("ag_" + token)}
		if held {
			e.Connected, e.Holder = true, selfHolder()
		}
		if err := connstore.Upsert(target, e); err != nil {
			t.Fatal(err)
		}
		return target
	}
	dev := store(project, "dev", "dev", false)
	held := store(project, "held", "held", true)
	elsewhere := store(other, "ops", "ops", false)

	var dry strings.Builder
	if failed := MoveStoredLinks(&dry, "", true, false); failed != 0 || !strings.Contains(dry.String(), `"dev"`) ||
		!strings.Contains(dry.String(), "held by a running client") || strings.Contains(dry.String(), "secret") {
		t.Fatalf("dry run (%d):\n%s", failed, dry.String())
	}
	if us.agent.Dials() != 0 {
		t.Fatal("the dry run dialled")
	}

	var out strings.Builder
	if failed := MoveStoredLinks(&out, "", false, false); failed != 0 {
		t.Fatalf("move (%d):\n%s", failed, out.String())
	}
	t.Logf("\n%s", out.String())
	for _, target := range []connstore.Target{dev, elsewhere} {
		if e, _, _ := connstore.Get(target); e.MovedTo == nil {
			t.Fatalf("%s did not move:\n%s", target.Link, out.String())
		}
	}
	if e, _, _ := connstore.Get(held); e.MovedTo != nil {
		t.Fatal("the held link was moved")
	}
	for _, p := range []string{project, other} {
		if _, e, ok, _ := connstore.RealmAgent(p, "realm-1",
			"ws"+strings.TrimPrefix(us.srv.URL, "http")+"/agent/join"); !ok || e.Connected {
			t.Fatalf("%s: agent found=%t connected=%t", p, ok, e.Connected)
		}
	}
}

func TestAMovedLinkTakesTheKeyFileItsConversationKeeps(t *testing.T) {
	project := upgradeScope(t)
	from := connstore.Target{Project: project, Link: "wss://relay.example/hub/join#s"}
	agent := connstore.Target{Project: project, Link: "wss://relay.example/agent/join#T"}
	key := t.TempDir() + "/conv.key"
	if _, _, err := connstore.Move(from, agent, "ag_s", connstore.Entry{KeyFile: key, LocalName: "s"}); err != nil {
		t.Fatal(err)
	}
	stored, _, _ := connstore.Get(from)
	h := NewHub()
	if !h.movedKeyFile(stored, project, key) {
		t.Fatal("the conversation's own key file was refused")
	}
	if h.movedKeyFile(stored, project, t.TempDir()+"/other.key") {
		t.Fatal("another key file was taken")
	}
	text, ok := connectLinkKey(t, h, "s", from.Link, t.TempDir()+"/other.key")
	if ok || !strings.Contains(text, "different one") {
		t.Fatalf("connect with another key: %s", text)
	}
}

func connectLinkKey(t *testing.T, h *Hub, as, link, keyFile string) (string, bool) {
	t.Helper()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": as, "link": link, "keyFile": keyFile}
	res, err := h.handleConnect(context.Background(), req)
	if err != nil {
		t.Fatalf("connect %s: %v", as, err)
	}
	return textOf(res), !res.IsError
}

func TestDeadLinksAreForgottenAndOnlyThey(t *testing.T) {
	project := upgradeScope(t)
	us := newUpgradeServer(t)
	us.dead["gone"] = true
	store := func(token string) connstore.Target {
		target := connstore.Target{Project: project, Link: us.link(token)}
		if err := connstore.Upsert(target, connstore.Entry{ReconnectSecret: "s-" + token, LocalName: token}); err != nil {
			t.Fatal(err)
		}
		return target
	}
	gone, dev := store("gone"), store("dev")
	var out strings.Builder
	if failed := MoveStoredLinks(&out, "", false, true); failed != 0 {
		t.Fatalf("failed %d:\n%s", failed, out.String())
	}
	if _, ok, _ := connstore.Get(gone); ok || !strings.Contains(out.String(), "FORGOTTEN") {
		t.Fatalf("the dead link stayed:\n%s", out.String())
	}
	if e, ok, _ := connstore.Get(dev); !ok || e.MovedTo == nil {
		t.Fatalf("the live link did not move:\n%s", out.String())
	}
}
