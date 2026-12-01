package mcptools

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/secforge/harness-transport/deliver"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/harness"
	"github.com/secforge/mcp-hub/internal/wire"
)

type recordingDeliverer struct {
	mu   sync.Mutex
	got  []deliver.Delivery
	fail bool
}

func (r *recordingDeliverer) Deliver(_ context.Context, d deliver.Delivery) (deliver.Receipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, d)
	return deliver.Receipt{Observation: deliver.ObservedNothing}, nil
}
func (r *recordingDeliverer) Available() (bool, string)    { return true, "" }
func (r *recordingDeliverer) MaxIntactBytes() (int, error) { return 1 << 20, nil }
func (r *recordingDeliverer) Fits(deliver.Delivery) (bool, int, error) {
	return true, 0, nil
}
func (r *recordingDeliverer) Adopt(map[string]any) error { return nil }
func (r *recordingDeliverer) Close() error               { return nil }

// A catch-up delivery says "more is waiting" only when another message
// really follows it. The last one before the server's "nothing further"
// carries no such claim; a walk stopped by its own limit cannot know, and
// says nothing either.
func TestCatchUpSaysMoreIsWaitingOnlyWhenAnotherMessageFollows(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	const backlog = 3
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			next := 1
			if m.Cursor != "" {
				fmt.Sscanf(m.Cursor, "c%d", &next)
				next++
			}
			if next > backlog {
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
				continue
			}
			conn.WriteJSON(wire.Msg{Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
				Cursor: fmt.Sprintf("c%d", next), Text: fmt.Sprintf("message %d", next),
				TS: "ts", Historical: true, Answers: &wire.Anchor{At: m.At, Cursor: m.Cursor}})
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#more-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	s, err := hub.session(testConn)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	conn, _ := s.activeConn()

	for _, tc := range []struct {
		name     string
		want     catchUpWant
		wantMore []bool
		caughtUp bool
	}{
		{"walked to the end", catchUpWant{}, []bool{true, true, false}, true},
		{"stopped by its own limit", catchUpWant{Messages: 2}, []bool{true, false}, false},
	} {
		rec := &recordingDeliverer{}
		s.pusher = harness.PusherForTesting(rec)
		res := s.walkCatchUpPush(conn, connstore.Target{}, wire.Anchor{}, tc.want)
		if res.Err != nil || res.CaughtUp != tc.caughtUp || res.Delivered != len(tc.wantMore) {
			t.Fatalf("%s: unexpected ending %+v", tc.name, res)
		}
		var more []bool
		for _, d := range rec.got {
			more = append(more, d.More)
		}
		if fmt.Sprint(more) != fmt.Sprint(tc.wantMore) {
			t.Errorf("%s: more flags %v, want %v", tc.name, more, tc.wantMore)
		}
	}
}

// A message pushed live while a catch-up walk was on its way to it is not
// pushed a second time by the walk.
func TestACatchUpSkipsWhatWasAlreadyPushedLive(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.NewJoined("550e8400-e29b-41d4-a716-446655440000", "", "")
		joined.Features = teamsTestFeatures()
		joined.ConversationKind = "group"
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			next := 1
			if m.Cursor != "" {
				fmt.Sscanf(m.Cursor, "c%d", &next)
				next++
			}
			if next > 3 {
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
				continue
			}
			conn.WriteJSON(wire.Msg{Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
				Cursor: fmt.Sprintf("c%d", next), Text: fmt.Sprintf("message %d", next),
				TS: "ts", Historical: true, Answers: &wire.Anchor{At: m.At, Cursor: m.Cursor}})
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#skip-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	s, _ := hub.session(testConn)
	conn, _ := s.activeConn()
	s.noteLive("c2") // pushed live already
	rec := &recordingDeliverer{}
	s.pusher = harness.PusherForTesting(rec)
	res := s.walkCatchUpPush(conn, connstore.Target{}, wire.Anchor{}, catchUpWant{})
	if !res.CaughtUp || res.Delivered != 2 {
		t.Fatalf("walk ended %+v, want caught up after delivering 2", res)
	}
	for _, d := range rec.got {
		if strings.Contains(d.Body, "message 2") {
			t.Fatal("the walk pushed again what had been pushed live")
		}
	}
}

// A catch-up that finds no room at all in the delivery window says
// nothing, rather than "paused after 0 messages" once per conversation,
// and starts by itself once a confirm frees room.
func TestACatchUpWaitsForRoomInsteadOfReportingNothing(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.NewJoined("550e8400-e29b-41d4-a716-446655440000", "", "")
		joined.Features = teamsTestFeatures()
		joined.ConversationKind = "group"
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			if m.Cursor != "" {
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
				continue
			}
			conn.WriteJSON(wire.Msg{Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
				Cursor: "c1", Text: "the waiting message", TS: "ts", Historical: true,
				Answers: &wire.Anchor{At: m.At, Cursor: m.Cursor}})
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#wait-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	s, _ := hub.session(testConn)
	conn, _ := s.activeConn()
	rec := &recordingDeliverer{}
	s.pusher = harness.PusherForTesting(rec)
	budget := hub.gate().budget
	for i := 0; budget.Take("other", fmt.Sprintf("o%d", i), 10); i++ {
	}
	s.runCatchUpPush(conn, connstore.Target{}, wire.Anchor{At: "2026-09-01T00:00:00Z"}, catchUpWant{})
	rec.mu.Lock()
	n := len(rec.got)
	rec.mu.Unlock()
	if n != 0 {
		t.Fatalf("a run with no room pushed %d deliveries: %+v", n, rec.got)
	}
	budget.ReleaseAll()
	deadline := time.Now().Add(5 * time.Second)
	for {
		rec.mu.Lock()
		var bodies []string
		for _, d := range rec.got {
			bodies = append(bodies, d.Body)
		}
		rec.mu.Unlock()
		all := strings.Join(bodies, "\n")
		if strings.Contains(all, "the waiting message") && strings.Contains(all, "caught up on") {
			if strings.Contains(all, "PAUSED") {
				t.Fatalf("reported a pause:\n%s", all)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the run did not start once room was freed:\n%s", all)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A catch-up shows the reader's own messages as one line each — in front
// of the next delivery, or after the last one in the closing message — so
// a request it already answered reads as answered.
func TestACatchUpShowsTheReadersOwnMessagesAsOneLine(t *testing.T) {
	history := []wire.Msg{
		{PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "please send the hours", TS: "2026-12-01T18:00:00Z"},
		{PeerID: "550e8400-e29b-41d4-a716-446655440000", Text: "here are the hours for November", TS: "2026-12-01T18:05:00Z", Own: true},
		{PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "thanks", TS: "2026-12-01T18:06:00Z"},
		{PeerID: "550e8400-e29b-41d4-a716-446655440000", Text: "you are welcome", TS: "2026-12-01T18:07:00Z", Own: true},
	}
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.NewJoined("550e8400-e29b-41d4-a716-446655440000", "", "")
		joined.Features = teamsTestFeatures()
		joined.ConversationKind = "group"
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			next := 0
			if m.Cursor != "" {
				fmt.Sscanf(m.Cursor, "c%d", &next)
			}
			if next >= len(history) {
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
				continue
			}
			h := history[next]
			h.Type, h.Cursor, h.Historical = wire.TypeMsg, fmt.Sprintf("c%d", next+1), true
			h.Answers = &wire.Anchor{At: m.At, Cursor: m.Cursor}
			conn.WriteJSON(h)
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#own-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	s, _ := hub.session(testConn)
	conn, _ := s.activeConn()
	rec := &recordingDeliverer{}
	s.pusher = harness.PusherForTesting(rec)
	s.runCatchUpPush(conn, connstore.Target{}, wire.Anchor{At: "2026-12-01T00:00:00Z"}, catchUpWant{})
	rec.mu.Lock()
	var bodies []string
	for _, d := range rec.got {
		bodies = append(bodies, d.Body)
	}
	rec.mu.Unlock()
	all := strings.Join(bodies, "\n---\n")
	first := strings.Index(all, "Your own message at 2026-12-01T18:05:00Z: here are the hours for November")
	thanks := strings.Index(all, "thanks")
	last := strings.Index(all, "After that, your own messages:\nYour own message at 2026-12-01T18:07:00Z: you are welcome")
	if first < 0 || thanks < 0 || last < 0 || first > thanks || thanks > last {
		t.Fatalf("own messages not shown as lines in their place:\n%s", all)
	}
}
