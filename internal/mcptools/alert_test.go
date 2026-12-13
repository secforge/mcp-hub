package mcptools

import (
	"context"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/connstore"
)

// A client that cannot know its scope at startup — no MCP_HUB_PROJECT_DIR,
// no roots answered yet, as for a Codex caller — reports a previous run's
// connections on the FIRST tool call instead, in that call's result. Before,
// it said nothing at all, ever: a connection that ended with its process
// was gone without a word.
func TestTheStartupReportIsDeferredUntilTheScopeIsKnown(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	t.Setenv("MCP_HUB_PROJECT_DIR", "")
	ResetScopeCacheForTesting()
	t.Cleanup(ResetScopeCacheForTesting)
	target := connstore.Target{Link: "wss://example/hub/join#deferred", Project: connstore.CurrentProject()}
	if err := connstore.Upsert(target, connstore.Entry{
		LocalName: "relay", LastConnectedAt: time.Now().UTC(), Connected: true,
	}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	failRestoreConnects(t)
	h := NewHub()
	h.reportAbandonedConnections()
	h.waitRestore()
	if note := h.takeAutoReconnectNote(); note != "" {
		t.Fatalf("reported before the scope was known: %s", note)
	}
	handler := h.withReconnectNote(func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("tool output"), nil
	})
	// The restore runs beside the call, so its notice rides on this
	// call's result or the next one's, whichever it finishes before.
	first, _ := handler(context.Background(), mcp.CallToolRequest{})
	h.waitRestore()
	res, _ := handler(context.Background(), mcp.CallToolRequest{})
	if got := textOf(first) + "\n" + textOf(res); !strings.Contains(got, "relay") ||
		!strings.Contains(got, "Could NOT reconnect") {
		t.Fatalf("the restore the first tool call started was not reported:\n%s", got)
	}
	res, _ = handler(context.Background(), mcp.CallToolRequest{})
	if got := textOf(res); strings.Contains(got, "NOT reconnect") {
		t.Fatalf("the report was said twice:\n%s", got)
	}
}

// Without a push channel an alert still reaches the reader — queued for
// the next tool call, which is the only route left.
func TestAnAlertWithoutAPushChannelIsQueued(t *testing.T) {
	h := NewHub()
	s, err := h.open("relay")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	s.alert("Connection \"relay\" is DOWN.")
	if note := h.takeAutoReconnectNote(); !strings.Contains(note, "is DOWN") {
		t.Fatalf("the alert was lost: %q", note)
	}
}

// Notices about things that happen OUTSIDE a tool call must be alerts, so
// they are pushed where the harness takes deliveries. Asserted against the
// source, as the startup notice is, because the push half needs a live
// harness socket this suite deliberately does not have.
func TestOutOfCallNoticesArePushedNotOnlyQueued(t *testing.T) {
	src, err := os.ReadFile("tools.go")
	if err != nil {
		t.Fatalf("reading tools.go: %v", err)
	}
	for _, phrase := range []string{
		`is DOWN\.`,
		`ENDED and will NOT be reconnected`,
		`RECONNECTED AUTOMATICALLY`,
		`Automatic reconnect dialled successfully but could`,
	} {
		re := regexp.MustCompile(`(?:s\.(alert|note)\(|down := )fmt\.Sprintf\("(?:[^"\\]|\\.)*` + phrase)
		m := re.FindStringSubmatch(string(src))
		if m != nil && m[1] == "" {
			// Built first, then pushed now or once the reconnect is
			// overdue — both through s.alert.
			if !strings.Contains(string(src), "s.alert(down)") || !strings.Contains(string(src), "s.downLater(delay, gen, down)") {
				t.Errorf("the %q notice is built but not pushed", phrase)
			}
			continue
		}
		if m == nil {
			t.Errorf("no notice matching %q found", phrase)
			continue
		}
		if m[1] != "alert" {
			t.Errorf("the %q notice is queued only (s.note), so it waits for a tool call that may never come", phrase)
		}
	}
}

// A client shutting down closes its connections on purpose and reconnects
// none of them, so it must not announce a drop and an automatic reconnect.
// The next process reports what this one held.
func TestShutdownDoesNotAnnounceADropOrAReconnect(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := startRelayTestServer(t)
	h := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := h.handleConnect(context.Background(), req); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	h.takeAutoReconnectNote()
	h.Shutdown()
	time.Sleep(300 * time.Millisecond)
	if note := h.takeAutoReconnectNote(); strings.Contains(note, "DOWN") || strings.Contains(note, "Reconnecting") {
		t.Fatalf("shutdown announced a drop: %s", note)
	}
}
