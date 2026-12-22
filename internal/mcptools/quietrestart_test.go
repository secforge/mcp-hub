package mcptools

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/wire"
)

// An announced restart that comes back in time, with nothing but joins
// and leaves meanwhile, wakes nobody: nothing is pushed, and what it
// brought waits in front of the next tool result.
func TestARestartThatComesBackInTimeIsNotPushed(t *testing.T) {
	testQuietRestart(t, 3, false, []string{"p3", "UTC: other (6ba7b810-9dad-11d1-80b4-00c04fd430c8).", "Now 1 here at ", "other (6ba7b810-9dad-11d1-80b4-00c04fd430c8): left at the server restart → reconnected",
		"Nothing else arrived meanwhile"})
}

// A backlog past the bound is not walked by itself: the one notice says
// what is waiting instead.
func TestARestartWithALargeBacklogLeavesTheCatchUpToTheReader(t *testing.T) {
	testQuietRestart(t, 150, true, []string{"150 message(s) and notice(s) arrived meanwhile", "call hub_catch_up"})
}

// Once the drop was said, the return is pushed even when it brought
// nothing that asks for the reader: it waits to hear the connection is back.
func TestARestartAfterAnAnnouncedDropIsPushed(t *testing.T) {
	prevGrace, prevMin := downGrace, downMin
	downGrace, downMin = -990*time.Millisecond, 10*time.Millisecond
	defer func() { downGrace, downMin = prevGrace, prevMin }()
	testQuietRestartWith(t, 3, true, true, []string{"Nothing else arrived meanwhile"})
}

func testQuietRestart(t *testing.T, behindAfterRestart int, pushed bool, wants []string) {
	testQuietRestartWith(t, behindAfterRestart, pushed, false, wants)
}

// testQuietRestartWith is testQuietRestart for a drop that was said
// (downSaid) before the connection came back: that notice is delivered
// first, and is not counted as the restart notice.
func testQuietRestartWith(t *testing.T, behindAfterRestart int, pushed, downSaid bool, wants []string) {
	in := newHarnessInbox(t)
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	prevQuiet := restartQuiet
	restartQuiet = 300 * time.Millisecond
	defer func() { restartQuiet = prevQuiet }()

	const self = "550e8400-e29b-41d4-a716-446655440000"
	const other = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	history := []wire.Msg{
		{PeerID: other, Text: "other left", Presence: &wire.Presence{Event: "left", Members: []wire.PresenceMember{{PeerID: other, Name: "other"}}, Cause: "serverRestart"}},
		{PeerID: other, Text: "other reconnected", Presence: &wire.Presence{Event: "reconnected", Members: []wire.PresenceMember{{PeerID: other, Name: "other"}}}},
		{PeerID: self, Own: true, Text: "my note while the server restarted"},
	}
	var mu sync.Mutex
	joins := 0
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		mu.Lock()
		joins++
		first := joins == 1
		mu.Unlock()
		behind := 0
		if !first {
			behind = behindAfterRestart
		}
		raw, _ := json.Marshal(wire.Joined{Type: wire.TypeJoined, PeerID: self, ServerVersion: wire.ProtocolVersion,
			Features: teamsTestFeatures(), Behind: &behind})
		conn.WriteMessage(websocket.TextMessage, raw)
		conn.WriteJSON(wire.Roster{Type: wire.TypeRoster, Members: []wire.RosterMember{{PeerID: self, Name: "t"}, {PeerID: other, Name: "other"}}})
		if first {
			time.Sleep(400 * time.Millisecond)
			conn.WriteJSON(wire.ServerStopping{Type: wire.TypeServerStopping, ReconnectAfter: 1})
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "restarting"))
			time.Sleep(30 * time.Millisecond)
			return
		}
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			if m.Type != wire.TypeMessageAfter {
				continue
			}
			next := 0
			switch m.Cursor {
			case "p1":
				next = 1
			case "p2":
				next = 2
			case "p3":
				next = 3
			}
			if m.Cursor == "" && m.At == "" {
				next = 0
			}
			if next >= len(history) {
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
				continue
			}
			h := history[next]
			h.Type, h.Cursor, h.TS, h.Historical = wire.TypeMsg, []string{"p1", "p2", "p3"}[next], "2026-10-30T12:00:00Z", true
			h.Answers = &wire.Anchor{At: m.At, Cursor: m.Cursor}
			conn.WriteJSON(h)
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#quiet"

	h := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t", "presence": true}
	if res, err := h.handleConnect(context.Background(), req); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	defer h.handleDisconnect(context.Background(), connReqFor(testConn))
	waitUntil(t, "the first member list", func() bool { return in.has("already here") })
	in.mu.Lock()
	before := len(in.got)
	in.mu.Unlock()

	var note string
	waitUntil(t, "the notice about the restart", func() bool {
		if pushed {
			return in.has("Reconnected after the server")
		}
		note += h.takeAutoReconnectNote()
		return strings.Contains(note, "Reconnected after the server") && strings.Contains(note, wants[len(wants)-1])
	})
	time.Sleep(time.Second)
	in.mu.Lock()
	after := append([]string(nil), in.got[before:]...)
	in.mu.Unlock()
	if downSaid {
		if len(after) == 0 || !strings.Contains(after[0], "DOWN") {
			t.Fatalf("the drop was not said first:\n%s", strings.Join(after, "\n---\n"))
		}
		after = after[1:]
	}
	want := 0
	if pushed {
		want = 1
	}
	if len(after) != want {
		t.Fatalf("a restart reached the reader as %d deliveries, want %d:\n%s", len(after), want, strings.Join(after, "\n---\n"))
	}
	if pushed {
		note = after[0]
	}
	for _, want := range append([]string{"Reconnected after the server's announced restart, away"}, wants...) {
		if !strings.Contains(note, want) {
			t.Fatalf("the notice lacks %q:\n%s", want, note)
		}
	}
	// The reader's own message is shown as one line, so the history it
	// reads shows what it already said.
	if strings.Contains(note, "my note while the server restarted") &&
		!strings.Contains(note, "Your own message at ") {
		t.Fatalf("the reader's own message is shown other than as its one line:\n%s", note)
	}
	for _, unwanted := range []string{"DOWN", "shutting down", "RECONNECTED AUTOMATICALLY"} {
		if strings.Contains(note, unwanted) {
			t.Fatalf("the notice still says %q:\n%s", unwanted, note)
		}
	}
}

// A reconnect that is overdue is news: the drop is said then.
func TestAnOverdueReconnectSaysTheConnectionIsDown(t *testing.T) {
	prevGrace, prevMin := downGrace, downMin
	downGrace, downMin = 10*time.Millisecond, 10*time.Millisecond
	defer func() { downGrace, downMin = prevGrace, prevMin }()
	h := NewHub()
	s := &session{name: "relay", hub: h}
	s.reconnecting, s.reconnectGen = true, 3
	s.downLater(10*time.Millisecond, 3, "relay is DOWN")
	waitUntil(t, "the drop to be said", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.downNotified
	})
	if note := h.takeAutoReconnectNote(); !strings.Contains(note, "relay is DOWN") {
		t.Fatalf("note: %q", note)
	}

	back := &session{name: "relay", hub: h}
	back.reconnecting, back.reconnectGen = true, 1
	back.downLater(30*time.Millisecond, 1, "relay is DOWN")
	back.mu.Lock()
	back.reconnecting = false
	back.mu.Unlock()
	time.Sleep(100 * time.Millisecond)
	if back.downNotified || strings.Contains(h.takeAutoReconnectNote(), "DOWN") {
		t.Fatal("a reconnect in time still said the connection was down")
	}
}

// The member list inside the notice is the list itself, not a delivery
// with its own number and brackets.
func TestTheMemberListInTheRestartNoticeIsBare(t *testing.T) {
	got := strings.TrimSuffix(strings.TrimPrefix(hubconn.FormatEvent(hubconn.Event{Kind: "roster"}), "[hub: "), "]")
	if strings.HasPrefix(got, "[") || strings.HasSuffix(got, "]") || !strings.Contains(got, "alone") {
		t.Fatalf("line: %q", got)
	}
}

// A second restart before anything was confirmed does not show again what
// the first notice showed: it names the same cursor and says nothing new
// arrived.
func TestASecondRestartDoesNotRepeatTheFirstNotice(t *testing.T) {
	_ = newHarnessInbox(t)
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	prevQuiet := restartQuiet
	restartQuiet = 300 * time.Millisecond
	defer func() { restartQuiet = prevQuiet }()

	const self = "550e8400-e29b-41d4-a716-446655440000"
	const other = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	history := []wire.Msg{
		{PeerID: other, Text: "other left", Presence: &wire.Presence{Event: "left", Members: []wire.PresenceMember{{PeerID: other, Name: "other"}}, Cause: "serverRestart"}},
		{PeerID: other, Text: "other reconnected", Presence: &wire.Presence{Event: "reconnected", Members: []wire.PresenceMember{{PeerID: other, Name: "other"}}}},
	}
	cursors := []string{"p1", "p2"}
	var mu sync.Mutex
	joins := 0
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		mu.Lock()
		joins++
		n := joins
		mu.Unlock()
		behind := 0
		if n > 1 {
			behind = len(history)
		}
		raw, _ := json.Marshal(wire.Joined{Type: wire.TypeJoined, PeerID: self, ServerVersion: wire.ProtocolVersion,
			Features: teamsTestFeatures(), Behind: &behind})
		conn.WriteMessage(websocket.TextMessage, raw)
		conn.WriteJSON(wire.Roster{Type: wire.TypeRoster, Members: []wire.RosterMember{{PeerID: self, Name: "t"}, {PeerID: other, Name: "other"}}})
		// One writer at a time: the reply loop below and restart() share this
		// socket, and gorilla/websocket allows a single concurrent writer (the
		// race detector caught both writing at once).
		var writing sync.Mutex
		restart := func() {
			writing.Lock()
			conn.WriteJSON(wire.ServerStopping{Type: wire.TypeServerStopping, ReconnectAfter: 1})
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "restarting"))
			writing.Unlock()
			time.Sleep(30 * time.Millisecond)
		}
		if n == 1 {
			time.Sleep(400 * time.Millisecond)
			restart()
			return
		}
		done := make(chan struct{})
		go func() {
			for {
				var m wire.MessageAfter
				if err := conn.ReadJSON(&m); err != nil {
					close(done)
					return
				}
				if m.Type != wire.TypeMessageAfter {
					continue
				}
				next := 0
				for i, c := range cursors {
					if m.Cursor == c {
						next = i + 1
					}
				}
				if next >= len(history) {
					writing.Lock()
					conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
					writing.Unlock()
					continue
				}
				h := history[next]
				h.Type, h.Cursor, h.TS, h.Historical = wire.TypeMsg, cursors[next], "2026-10-30T12:00:00Z", true
				h.Answers = &wire.Anchor{At: m.At, Cursor: m.Cursor}
				writing.Lock()
				conn.WriteJSON(h)
				writing.Unlock()
			}
		}()
		if n == 2 {
			time.Sleep(1500 * time.Millisecond)
			restart()
			return
		}
		<-done
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#quiet2"

	h := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t", "presence": true}
	if res, err := h.handleConnect(context.Background(), req); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	defer h.handleDisconnect(context.Background(), connReqFor(testConn))

	var note string
	waitUntil(t, "two notices about restarts", func() bool {
		note += h.takeAutoReconnectNote()
		return strings.Count(note, "Reconnected after the server") == 2 &&
			strings.Count(note, "These end at cursor p2") == 2
	})
	second := note[strings.LastIndex(note, "Reconnected after the server"):]
	if strings.Contains(second, "left at the server restart") {
		t.Fatalf("the second notice repeats what the first showed:\n%s", note)
	}
	if !strings.Contains(second, "Nothing new arrived meanwhile") {
		t.Fatalf("the second notice does not say nothing new arrived:\n%s", note)
	}
}

// A reconnect that brought only joins and leaves the reader did not ask
// for: the client confirms their position itself, and the notice asks the
// reader to confirm nothing.
func TestARestartWithOnlyUnwantedJoinsAndLeavesAsksNoConfirm(t *testing.T) {
	_ = newHarnessInbox(t)
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	prevQuiet := restartQuiet
	restartQuiet = 300 * time.Millisecond
	defer func() { restartQuiet = prevQuiet }()

	const self = "550e8400-e29b-41d4-a716-446655440000"
	const other = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	history := []wire.Msg{
		{PeerID: other, Text: "other left", Presence: &wire.Presence{Event: "left", Members: []wire.PresenceMember{{PeerID: other, Name: "other"}}, Cause: "serverRestart"}},
		{PeerID: other, Text: "other reconnected", Presence: &wire.Presence{Event: "reconnected", Members: []wire.PresenceMember{{PeerID: other, Name: "other"}}}},
	}
	cursors := []string{"p1", "p2"}
	var mu sync.Mutex
	joins := 0
	acked := map[string]bool{}
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		mu.Lock()
		joins++
		n := joins
		mu.Unlock()
		behind := 0
		if n > 1 {
			behind = len(history)
		}
		raw, _ := json.Marshal(wire.Joined{Type: wire.TypeJoined, PeerID: self, ServerVersion: wire.ProtocolVersion,
			Features: teamsTestFeatures(), Behind: &behind})
		conn.WriteMessage(websocket.TextMessage, raw)
		var writing sync.Mutex
		if n == 1 {
			time.Sleep(400 * time.Millisecond)
			writing.Lock()
			conn.WriteJSON(wire.ServerStopping{Type: wire.TypeServerStopping, ReconnectAfter: 1})
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "restarting"))
			writing.Unlock()
			time.Sleep(30 * time.Millisecond)
			return
		}
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var m wire.MessageAfter
			if json.Unmarshal(data, &m) != nil {
				continue
			}
			if m.Type == wire.TypeAck {
				var a wire.Ack
				json.Unmarshal(data, &a)
				mu.Lock()
				acked[a.AckCursor] = true
				mu.Unlock()
				ok := true
				writing.Lock()
				conn.WriteJSON(wire.Ack{Type: wire.TypeAck, ID: a.ID, AckCursor: a.AckCursor, OK: &ok})
				writing.Unlock()
				continue
			}
			if m.Type != wire.TypeMessageAfter {
				continue
			}
			next := 0
			for i, c := range cursors {
				if m.Cursor == c {
					next = i + 1
				}
			}
			writing.Lock()
			if next >= len(history) {
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
			} else {
				h := history[next]
				h.Type, h.Cursor, h.TS, h.Historical = wire.TypeMsg, cursors[next], "2026-10-30T12:00:00Z", true
				h.Answers = &wire.Anchor{At: m.At, Cursor: m.Cursor}
				conn.WriteJSON(h)
			}
			writing.Unlock()
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#quiet3"

	h := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := h.handleConnect(context.Background(), req); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	defer h.handleDisconnect(context.Background(), connReqFor(testConn))

	var note string
	waitUntil(t, "the notice about the restart and the client's own confirm", func() bool {
		note += h.takeAutoReconnectNote()
		mu.Lock()
		defer mu.Unlock()
		return strings.Contains(note, "Reconnected after the server") && acked["p2"]
	})
	if strings.Contains(note, "These end at cursor") || strings.Contains(note, "hub_confirm") {
		t.Fatalf("the notice asks the reader to confirm unwanted joins and leaves:\n%s", note)
	}
}

// A conversation of an agent connection has no line of its own about the
// restart; when only joins and leaves nobody asked for arrived, its notice
// would be empty, and an empty notice is not said at all.
func TestAnEmptyRestartNoticeSaysNothing(t *testing.T) {
	h := NewHub()
	s := &session{name: "agents", hub: h}
	s.restartArm()
	s.restartLead("")
	s.restartSkipped("p1")
	s.restartFlush()
	if note := h.takeAutoReconnectNote(); note != "" {
		t.Fatalf("an empty notice was said: %q", note)
	}
	if s.restartActive() {
		t.Fatal("the notice is still gathering")
	}
}
