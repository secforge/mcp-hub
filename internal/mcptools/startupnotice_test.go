package mcptools

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/harness-transport/deliver"
	"github.com/secforge/mcp-hub/internal/agenttest"
	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/harness"
	"github.com/secforge/mcp-hub/internal/wire"
)

// failRestoreConnects makes every connect the restore tries fail without
// dialling, for the tests about what is said when one cannot be reopened.
func failRestoreConnects(t *testing.T) {
	t.Helper()
	prev := restoreConnect
	restoreConnect = func(*Hub, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultError("refused in test\nsecond line"), nil
	}
	t.Cleanup(func() { restoreConnect = prev })
}

// A connection a previous run held open is opened again, under the name,
// link and delivery choices it had, and the model is told it is open and
// still has to be caught up on.
func TestAPreviousRunsConnectionIsReopenedAsItWas(t *testing.T) {
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	target := connstore.Target{Link: "wss://example/hub/join#restore", Project: connstore.CurrentProject()}
	if err := connstore.Upsert(target, connstore.Entry{
		LocalName: "relay", Name: "mcp-hub", Connected: true, Presence: true, OwnEchoes: true,
	}); err != nil {
		t.Fatal(err)
	}
	var got []map[string]any
	prev := restoreConnect
	restoreConnect = func(_ *Hub, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		got = append(got, req.GetArguments())
		return mcp.NewToolResultText("connected"), nil
	}
	t.Cleanup(func() { restoreConnect = prev })

	h := &Hub{}
	h.reportAbandonedConnections()
	h.waitRestore()
	if len(got) != 1 {
		t.Fatalf("connects: %v", got)
	}
	args := got[0]
	if args["as"] != "relay" || args["link"] != target.Link || args["presence"] != true || args["ownEchoes"] != true {
		t.Fatalf("connect arguments: %v", args)
	}
	note := h.takeAutoReconnectNote()
	if !strings.Contains(note, "RECONNECTED") || !strings.Contains(note, "relay") ||
		!strings.Contains(note, "hub_catch_up") || strings.Contains(note, "NOT") {
		t.Fatalf("note: %s", note)
	}
	if len(h.previousRun) != 0 || h.restoring {
		t.Fatalf("previousRun=%v restoring=%v", h.previousRun, h.restoring)
	}
}

// A connection without a stored name cannot be reopened under the name
// the model knows it by, so it is named in the notice as before.
func TestAConnectionWithoutANameIsReportedNotReopened(t *testing.T) {
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	target := connstore.Target{Link: "wss://example/hub/join#nameless", Project: connstore.CurrentProject()}
	if err := connstore.Upsert(target, connstore.Entry{Topic: "Ops", Connected: true}); err != nil {
		t.Fatal(err)
	}
	prev := restoreConnect
	restoreConnect = func(*Hub, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		t.Error("a connection without a name was dialled")
		return mcp.NewToolResultText("connected"), nil
	}
	t.Cleanup(func() { restoreConnect = prev })
	h := &Hub{}
	h.reportAbandonedConnections()
	h.waitRestore()
	if note := h.takeAutoReconnectNote(); !strings.Contains(note, "Ops") || !strings.Contains(note, "NOT restored") {
		t.Fatalf("note: %s", note)
	}
}

// A hub_connect the model makes while the restore runs waits for it, so
// the two never race for one name.
func TestAHubConnectWaitsForTheRestore(t *testing.T) {
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	target := connstore.Target{Link: "wss://example/hub/join#wait", Project: connstore.CurrentProject()}
	if err := connstore.Upsert(target, connstore.Entry{LocalName: "relay", Connected: true}); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	prev := restoreConnect
	restoreConnect = func(*Hub, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		<-release
		return mcp.NewToolResultError("refused in test"), nil
	}
	t.Cleanup(func() { restoreConnect = prev })
	h := NewHub()
	h.reportAbandonedConnections()
	if _, err := h.session("relay"); err == nil || !strings.Contains(err.Error(), "reconnecting") {
		t.Fatalf("a call naming a connection during the restore: %v", err)
	}
	done := make(chan struct{})
	go func() {
		h.handleConnect(context.Background(), mcp.CallToolRequest{})
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("hub_connect went ahead while the restore was running")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("hub_connect still waiting after the restore ended")
	}
}

// End to end: an agent connection the previous run held comes back with
// its conversations, its presence choice and its name.
func TestAnAgentConnectionComesBackAfterARestart(t *testing.T) {
	srv := agenttest.New(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	t.Setenv("MCP_HUB_PROJECT_DIR", "/agent-test/"+t.Name())
	first := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": "desk", "link": srv.Link(), "name": "Desk agent", "presence": true}
	if res, err := first.handleConnect(context.Background(), req); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	first.Shutdown()
	// The run that held it is gone: another process's pid, long exited.
	dead := exec.Command("true")
	if err := dead.Run(); err != nil {
		t.Fatal(err)
	}
	target := connstore.Target{Link: srv.Link(), Project: connstore.CurrentProject()}
	e, ok, _ := connstore.Get(target)
	if !ok || !e.Connected || !e.Presence {
		t.Fatalf("stored after the first run: ok=%v %+v", ok, e)
	}
	e.Holder = &connstore.Holder{PID: dead.Process.Pid}
	if err := connstore.Upsert(target, e); err != nil {
		t.Fatal(err)
	}

	second := NewHub()
	second.reportAbandonedConnections()
	second.waitRestore()
	t.Cleanup(func() { second.handleDisconnect(context.Background(), connReqFor("desk")) })
	second.mu.Lock()
	ag := second.agents["desk"]
	second.mu.Unlock()
	if ag == nil || !ag.presence {
		t.Fatalf("agent after the restore: %+v", ag)
	}
	childNamed(t, second, "conv-1")
	note := second.takeAutoReconnectNote()
	if !strings.Contains(note, "RECONNECTED") || !strings.Contains(note, "desk (agent connection: ") {
		t.Fatalf("note: %s", note)
	}
}

// The gap this closes: when the MCP process ends, every connection ends
// with it and the thing that would report that dies in the same instant.
// Measured live — four connections ended at 15:29 and the model learned
// of it half an hour later, from its user.
//
// "Connected" is the whole of the test: it means a run was holding this
// and did not deliberately let go, and at startup this process has
// connected nothing, so anything still marked belongs to a previous run.
func TestAPreviousRunsConnectionThatCannotBeReopenedIsReportedOnce(t *testing.T) {
	// A known scope, so the report runs now rather than being deferred
	// until roots answers; without an override nothing knows it at startup.
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	project := connstore.CurrentProject()
	target := connstore.Target{Link: "wss://example/550e8400-e29b-41d4-a716-446655440000", Project: project}
	if err := connstore.Upsert(target, connstore.Entry{
		PeerID: "550e8400-e29b-41d4-a716-446655440000", LocalName: "relay",
		LastConnectedAt: time.Now().UTC(), Connected: true,
	}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	failRestoreConnects(t)
	h := &Hub{}
	h.reportAbandonedConnections()
	h.waitRestore()
	note := h.takeAutoReconnectNote()
	if !strings.Contains(note, "relay (refused in test)") {
		t.Fatalf("expected the notice to name the connection and why, got: %s", note)
	}
	if !strings.Contains(note, "Could NOT reconnect") {
		t.Fatalf("expected it to say it could not be reconnected, got: %s", note)
	}
	// Said once. A notice repeated on every call is one a reader learns
	// to skip, and this one matters exactly once.
	if again := h.takeAutoReconnectNote(); again != "" {
		t.Fatalf("expected nothing further queued, got: %s", again)
	}
}

// A connection given up ON PURPOSE is not reported: that was a decision,
// and repeating it back is nagging about something already done. An
// explicit disconnect clears the mark, which is what says so.
func TestADeliberateDisconnectIsNotReported(t *testing.T) {
	// A known scope, so the report runs now rather than being deferred
	// until roots answers; without an override nothing knows it at startup.
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	project := connstore.CurrentProject()
	target := connstore.Target{Link: "wss://example/550e8400-e29b-41d4-a716-446655440001", Project: project}
	if err := connstore.Upsert(target, connstore.Entry{
		PeerID: "550e8400-e29b-41d4-a716-446655440001", LocalName: "ops",
		LastConnectedAt: time.Now().UTC(), Connected: true,
	}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	if err := connstore.MarkDisconnected(target); err != nil {
		t.Fatalf("MarkDisconnected: %v", err)
	}

	failRestoreConnects(t)
	h := &Hub{}
	h.reportAbandonedConnections()
	h.waitRestore()
	if note := h.takeAutoReconnectNote(); note != "" {
		t.Fatalf("expected silence about a deliberate disconnect, got: %s", note)
	}
}

// A connection that DROPPED is not reported either: the model was told
// while the process was still running, and the mark was cleared then.
// Only what a run was still holding when it ended is news.
func TestADroppedConnectionIsNotReported(t *testing.T) {
	// A known scope, so the report runs now rather than being deferred
	// until roots answers; without an override nothing knows it at startup.
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	project := connstore.CurrentProject()
	target := connstore.Target{Link: "wss://example/550e8400-e29b-41d4-a716-446655440002", Project: project}
	if err := connstore.Upsert(target, connstore.Entry{
		PeerID: "550e8400-e29b-41d4-a716-446655440002", LocalName: "dropped",
		LastConnectedAt: time.Now().UTC(), Connected: false,
	}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	failRestoreConnects(t)
	h := &Hub{}
	h.reportAbandonedConnections()
	h.waitRestore()
	if note := h.takeAutoReconnectNote(); note != "" {
		t.Fatalf("expected silence about a connection that already ended, got: %s", note)
	}
}

// Shutdown must NOT clear the mark. The process ending is exactly the
// case nothing else can report, so clearing it there would make a clean
// exit indistinguishable from a deliberate departure — which is the bug
// the whole notice exists to fix.
func TestShutdownLeavesTheMarkForTheNextRun(t *testing.T) {
	// A known scope, so the report runs now rather than being deferred
	// until roots answers; without an override nothing knows it at startup.
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	src, err := os.ReadFile("tools.go")
	if err != nil {
		t.Fatalf("reading tools.go: %v", err)
	}
	text := string(src)
	i := strings.Index(text, "func (h *Hub) Shutdown()")
	if i < 0 {
		t.Fatal("Shutdown is gone")
	}
	j := strings.Index(text[i:], "\n}\n")
	if j < 0 {
		t.Fatal("could not find the end of Shutdown")
	}
	if strings.Contains(text[i:i+j], "MarkDisconnected") {
		t.Error("Shutdown clears the mark, so a process that simply ended reads as one that left " +
			"on purpose and the next run says nothing")
	}
}

// The notice is PUSHED where the harness takes deliveries, and only
// queued where it does not. Queued, it waits for whatever tool is called
// first — which may be an hour away, or never, since the whole point is
// to say something the reader would otherwise have no reason to ask
// about.
//
// Asserted against the source because the difference is which path runs,
// and exercising the push half needs a live harness socket this suite
// deliberately does not have (see TestMain).
func TestTheStartupNoticeIsPushedWhenItCanBe(t *testing.T) {
	// A known scope, so the report runs now rather than being deferred
	// until roots answers; without an override nothing knows it at startup.
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	src, err := os.ReadFile("startupnotice.go")
	if err != nil {
		t.Fatalf("reading startupnotice.go: %v", err)
	}
	text := string(src)

	push := strings.Index(text, "h.gate().push(pusher,")
	queue := strings.Index(text, "h.noteAutoReconnect(note)")
	if push < 0 {
		t.Fatal("the notice is never pushed — it would wait for a tool call that may not come")
	}
	if queue < 0 {
		t.Fatal("the queued fallback is gone — a harness that cannot be pushed to would hear nothing")
	}
	if push > queue {
		t.Error("the queue comes first, so the push is unreachable or duplicates it")
	}
	// A push that worked must not also queue: the same notice twice is
	// worse than late.
	between := text[push:queue]
	if !strings.Contains(between, "return") {
		t.Error("a successful push does not return, so the notice would be delivered twice")
	}
}

// Said once means ACROSS restarts, not within one. An entry stays marked
// until something clears it, so a notice that only reads the mark reports
// the same connection on every start from then on — and ages into a lie,
// as it did live: a connection killed an hour earlier, whose session no
// longer existed, was announced as something a previous run had just been
// holding.
func TestReportingClearsTheMarkSoItIsNotSaidAgain(t *testing.T) {
	// A known scope, so the report runs now rather than being deferred
	// until roots answers; without an override nothing knows it at startup.
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	project := connstore.CurrentProject()
	target := connstore.Target{Link: "wss://example/550e8400-e29b-41d4-a716-446655440003", Project: project}
	if err := connstore.Upsert(target, connstore.Entry{
		PeerID: "550e8400-e29b-41d4-a716-446655440003", LocalName: "stale",
		LastConnectedAt: time.Now().UTC(), Connected: true,
	}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	failRestoreConnects(t)
	first := &Hub{}
	first.reportAbandonedConnections()
	first.waitRestore()
	if note := first.takeAutoReconnectNote(); !strings.Contains(note, "stale") {
		t.Fatalf("expected the first run to report it, got: %s", note)
	}

	// A later start reads the same store and must say nothing.
	second := &Hub{}
	second.reportAbandonedConnections()
	second.waitRestore()
	if note := second.takeAutoReconnectNote(); note != "" {
		t.Fatalf("expected silence the second time, got: %s", note)
	}
	// And the entry itself survives — only the mark was cleared, so the
	// link, name and read position are all still there to reconnect with.
	stored, ok, _ := connstore.Get(target)
	if !ok {
		t.Fatal("expected the entry to survive being reported")
	}
	if stored.Connected {
		t.Fatal("expected the mark to be cleared once reported")
	}
	if stored.LocalName != "stale" {
		t.Fatalf("expected the name to survive, got %q", stored.LocalName)
	}
}

// A connection another LIVE process holds is not a previous run's. Two
// clients in one project share the store — a second session, or a client
// started from inside one — and the scan must neither report that
// connection nor clear its mark. A dead holder, a pid now running a
// DIFFERENT process (same pid, other start time), or no recorded holder
// at all is reported and cleared as before.
func TestAConnectionHeldByALiveProcessIsLeftAlone(t *testing.T) {
	// A known scope, so the report runs now rather than being deferred
	// until roots answers; without an override nothing knows it at startup.
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	project := connstore.CurrentProject()

	dead := exec.Command("true")
	if err := dead.Run(); err != nil {
		t.Fatalf("run a short-lived process: %v", err)
	}
	parent := os.Getppid()
	if processStart(parent) == "" {
		t.Skip("no process start time on this system; a reused pid cannot be told from a live one")
	}
	cases := map[string]*connstore.Holder{
		"live":    {PID: parent, Start: processStart(parent)},
		"reused":  {PID: parent, Start: "not-the-start-time-it-has"},
		"dead":    {PID: dead.Process.Pid},
		"unknown": nil,
	}
	for name, holder := range cases {
		target := connstore.Target{Link: "wss://example/" + name + "#s", Project: project}
		if err := connstore.Upsert(target, connstore.Entry{
			LocalName: name, LastConnectedAt: time.Now().UTC(), Connected: true, Holder: holder,
		}); err != nil {
			t.Fatalf("Upsert %s: %v", name, err)
		}
	}

	failRestoreConnects(t)
	h := &Hub{}
	h.reportAbandonedConnections()
	h.waitRestore()
	note := h.takeAutoReconnectNote()
	if strings.Contains(note, "live") {
		t.Errorf("a connection a live process holds was reported as abandoned: %s", note)
	}
	for _, name := range []string{"reused", "dead", "unknown"} {
		if !strings.Contains(note, name) {
			t.Errorf("the %s holder's connection was not reported: %s", name, note)
		}
	}
	for name := range cases {
		e, _, _ := connstore.Get(connstore.Target{Link: "wss://example/" + name + "#s", Project: project})
		if want := name == "live"; e.Connected != want {
			t.Errorf("%s: Connected = %v after the scan, want %v", name, e.Connected, want)
		}
	}
}

// The start time is field 22 of /proc/<pid>/stat, counted from after the
// last ')' because the command name may itself contain spaces and
// parentheses.
func TestProcessStartReadsTheStartTimeField(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "4242")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	stat := "4242 (odd) name (x) S 1 4242 4242 0 -1 4194560 100 0 0 0 1 2 0 0 20 0 1 0 987654 12345 67 0\n"
	if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(stat), 0o600); err != nil {
		t.Fatal(err)
	}
	prev := procRoot
	procRoot = root
	t.Cleanup(func() { procRoot = prev })
	if got := processStart(4242); got != "987654" {
		t.Fatalf("processStart = %q, want 987654", got)
	}
	if got := processStart(4343); got != "" {
		t.Fatalf("processStart for a missing pid = %q, want empty", got)
	}
}

// A restarted client starts before the run it replaces has exited, so at
// startup that run still holds its connections. They are reported once it
// is gone; a live holder that is not the predecessor is still left alone.
func TestThePredecessorsConnectionsAreReportedOnceItExits(t *testing.T) {
	t.Setenv("MCP_HUB_PROJECT_DIR", t.TempDir())
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	cmd := exec.Command("sleep", "0.5")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	prev := isPredecessor
	isPredecessor = func(pid int) bool { return pid == cmd.Process.Pid }
	t.Cleanup(func() { isPredecessor = prev })

	project := connstore.CurrentProject()
	target := connstore.Target{Link: "wss://example/pred", Project: project}
	if err := connstore.Upsert(target, connstore.Entry{
		PeerID: "550e8400-e29b-41d4-a716-446655440000", LocalName: "relay", Connected: true,
		Holder: &connstore.Holder{PID: cmd.Process.Pid, Start: processStart(cmd.Process.Pid)},
	}); err != nil {
		t.Fatal(err)
	}

	failRestoreConnects(t)
	h := &Hub{}
	h.reportAbandonedConnections()
	h.waitRestore()
	if note := h.takeAutoReconnectNote(); note != "" {
		t.Fatalf("reported while the predecessor was still running: %s", note)
	}
	cmd.Wait()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if note := h.takeAutoReconnectNote(); note != "" {
			if !strings.Contains(note, "relay") {
				t.Fatalf("note does not name the connection: %s", note)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("the predecessor's connection was never reported after it exited")
}

// lateDeliverer can be delivered into only from the third time it is asked,
// as a Codex session that is still opening.
type lateDeliverer struct {
	recordingDeliverer
	asked    int
	failures int
}

func (l *lateDeliverer) Deliver(ctx context.Context, d deliver.Delivery) (deliver.Receipt, error) {
	if l.failures > 0 {
		l.failures--
		return deliver.Receipt{}, errors.New("closed again")
	}
	return l.recordingDeliverer.Deliver(ctx, d)
}

func (l *lateDeliverer) Available() (bool, string) {
	l.asked++
	return l.asked > 2, "not open yet"
}

func TestAQueuedStartupNoticeIsPushedOnceTheHarnessIsReady(t *testing.T) {
	every := startupPushEvery
	startupPushEvery = time.Millisecond
	defer func() { startupPushEvery = every }()

	h, d := NewHub(), &lateDeliverer{}
	h.noteAutoReconnect("reconnected")
	h.pushQueuedStartup(harness.PusherForTesting(d))
	if d.asked != 3 || len(d.got) != 1 || h.autoReconnect != "" {
		t.Errorf("asked %d times, pushed %v, still queued %q", d.asked, d.got, h.autoReconnect)
	}

	// One failed push is not the end of it.
	h.noteAutoReconnect("reconnected")
	d = &lateDeliverer{failures: 1}
	h.pushQueuedStartup(harness.PusherForTesting(d))
	if len(d.got) != 1 || h.autoReconnect != "" {
		t.Errorf("after a failed push: pushed %v, still queued %q", d.got, h.autoReconnect)
	}

	// A tool result that carried it already has said it.
	d = &lateDeliverer{}
	h.pushQueuedStartup(harness.PusherForTesting(d))
	if len(d.got) != 0 {
		t.Errorf("pushed %v though nothing was queued", d.got)
	}
}
