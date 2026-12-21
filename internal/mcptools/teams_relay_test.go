package mcptools

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/harness"
	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/wire"
)

// startRelayTestServer starts a bare websocket server (not
// wsserver.NewHandler) that captures the handshake headers it received and
// sends a "joined" message, for exercising handleConnect against a
// teams-relay-shaped server without a real one.
// teamsTestFeatures is what a teams server declares so a client
// waits for its per-action acks (sendAck/reactionAck/editAck/deleteAck).
// Every fake server in this file speaks that shape, so they all declare it.
func teamsTestFeatures() map[string]json.RawMessage {
	return map[string]json.RawMessage{
		"actionAcks": json.RawMessage("{}"),
		"reactions":  json.RawMessage("{}"),
		"edit":       json.RawMessage("{}"),
		"delete":     json.RawMessage("{}"),
		// Content a real Teams link declares, so tests that send it are not
		// refused locally for a feature the server they model does have.
		"attachments": json.RawMessage("{}"),
		"mentions":    json.RawMessage("{}"),
		"replyTo":     json.RawMessage("{}"),
	}
}

func startRelayTestServer(t *testing.T) (link string, gotHeaders func() http.Header) {
	t.Helper()
	upgrader := websocket.Upgrader{}
	var captured http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured = r.Header.Clone()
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
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	link = "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	return link, func() http.Header { return captured }
}

// startRelayTestServerWithJoined is startRelayTestServer but sending a
// caller-supplied "joined" message, for exercising the teams-only fields
// (latestCursor, historyLimitMax, canSend, conversationKind, topic).
func startRelayTestServerWithJoined(t *testing.T, joined wire.Joined) (link string) {
	t.Helper()
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
}

func TestTeamsRelayConnectSendsHeadersAndReturnsGuidance(t *testing.T) {
	link, headers := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "tester"}
	res, err := hub.handleConnect(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("hub_connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	if got := headers().Get("Authorization"); got != "Bearer the-link-secret" {
		t.Fatalf("expected Authorization header, got %q", got)
	}
	// The secret is the client's own, so the header must be present and
	// non-empty — its value is never something a caller chose.
	if got := headers().Get("Agent-Secret"); got == "" {
		t.Fatal("expected an Agent-Secret header to be sent")
	}
	if got := headers().Get("Agent-Name"); got != "tester" {
		t.Fatalf("expected Agent-Name header, got %q", got)
	}

	text := textOf(res)
	if !strings.Contains(text, "Connected as peer") {
		t.Fatalf("expected a connected confirmation, got: %s", text)
	}
	if !strings.Contains(text, "mirrors a real chat conversation") {
		t.Fatalf("expected mirrored-conversation guidance, got: %s", text)
	}
	if !strings.Contains(text, "hub_catch_up()") {
		t.Fatalf("expected a mention of hub_catch_up, got: %s", text)
	}
}

// TestHubWaitDoesNotWakeOnOwnMessageAloneButDeliversItAlongside is the
// end-to-end regression test for own-message wake suppression: hub_wait
// must not return while only an own-send echo is buffered, and once a
// real (non-own) message arrives it must deliver both together.
func TestHubWaitDoesNotWakeOnOwnMessageAloneButDeliversItAlongside(t *testing.T) {
	upgrader := websocket.Upgrader{}
	// The reply is sent only once the test has seen hub_wait still
	// blocked on the own message alone, so no timing decides the order.
	sendReply := make(chan struct{})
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

		own := wire.NewBroadcastMsg("550e8400-e29b-41d4-a716-446655440000", "my own echo", "ts1", nil, "", "", nil)
		own.Own = true
		own.ExternalID = "ext-1"
		conn.WriteJSON(own)

		<-sendReply

		reply := wire.NewBroadcastMsg("550e8400-e29b-41d4-a716-446655440001", "their reply", "ts2", nil, "", "", nil)
		conn.WriteJSON(reply)

		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	resultCh := make(chan *mcp.CallToolResult, 1)
	go func() {
		res, _ := hub.handleWait(ctx, connReqFor(testConn))
		resultCh <- res
	}()

	select {
	case res := <-resultCh:
		t.Fatalf("expected hub_wait to stay blocked on an own-only buffer, but it returned: %s", textOf(res))
	case <-time.After(150 * time.Millisecond):
		// expected: still blocked, own message alone isn't wake-worthy
	}
	close(sendReply)

	select {
	case res := <-resultCh:
		text := textOf(res)
		if !strings.Contains(text, "my own echo") || !strings.Contains(text, "their reply") {
			t.Fatalf("expected both the held-back own message and the reply delivered together, got: %s", text)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("hub_wait never returned after the real reply arrived")
	}
}

// startRelayTestServerCapturingClientMessages is startRelayTestServer but
// forwards every raw message the client sends after connecting onto a
// channel, for exercising outbound requests like hub_react/hub_edit.
func startRelayTestServerCapturingClientMessages(t *testing.T) (link string, gotRaw chan []byte) {
	t.Helper()
	upgrader := websocket.Upgrader{}
	gotRaw = make(chan []byte, 8)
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
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			gotRaw <- msg
		}
	}))
	t.Cleanup(srv.Close)
	link = "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	return link, gotRaw
}

// startRelayTestServerEchoingAcks is startRelayTestServer but replies to a
// reaction/edit/msg request with a matching ack immediately — for
// exercising the synchronous claimNextAck path (SendAwaitingAck/
// ReactAwaitingAck/EditMessageAwaitingAck) end to end through the actual
// MCP tool handlers, rather than timing out waiting for one.
func startRelayTestServerEchoingAcks(t *testing.T) (link string) {
	t.Helper()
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
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			typ, err := wire.DecodeType(msg)
			if err != nil {
				continue
			}
			switch typ {
			case wire.TypeReaction:
				var req wire.Reaction
				json.Unmarshal(msg, &req)
				conn.WriteJSON(wire.ReactionAck{
					Type: wire.TypeReactionAck, ExternalID: req.ExternalID,
					Reaction: req.Reaction, Action: req.Action, OK: true,
				})
			case wire.TypeEdit:
				var req wire.Edit
				json.Unmarshal(msg, &req)
				conn.WriteJSON(wire.EditAck{Type: wire.TypeEditAck, ExternalID: req.ExternalID, OK: true})
			case wire.TypeDelete:
				var req wire.Delete
				json.Unmarshal(msg, &req)
				conn.WriteJSON(wire.DeleteAck{Type: wire.TypeDeleteAck, ExternalID: req.ExternalID, OK: true})
			case wire.TypeMsg:
				conn.WriteJSON(wire.SendAck{Type: wire.TypeSendAck, ExternalID: "ext-echo", OK: true})
			}
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
}

func TestHubReactSendsReactionRequest(t *testing.T) {
	link, gotRaw := startRelayTestServerCapturingClientMessages(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	// This server never acks, so the wait genuinely times out here —
	// shorten it so the test doesn't pay the real AckWaitTimeout.
	orig := hubconn.AckWaitTimeout
	hubconn.AckWaitTimeout = 200 * time.Millisecond
	defer func() { hubconn.AckWaitTimeout = orig }()

	reactReq := mcp.CallToolRequest{}
	reactReq.Params.Arguments = map[string]any{"connection": testConn, "externalId": "ext-1", "reaction": "👍", "action": "add"}
	res, err := hub.handleReact(ctx, reactReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_react failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "reaction request sent") || !strings.Contains(textOf(res), "no acknowledgement") {
		t.Fatalf("expected a timeout confirmation, got: %s", textOf(res))
	}

	select {
	case raw := <-gotRaw:
		var r wire.Reaction
		if err := json.Unmarshal(raw, &r); err != nil {
			t.Fatalf("unmarshal sent reaction: %v", err)
		}
		if r.ExternalID != "ext-1" || r.Reaction != "👍" || r.Action != "add" {
			t.Fatalf("unexpected reaction request on the wire: %+v", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received the reaction request")
	}
}

func TestHubReactRejectsInvalidAction(t *testing.T) {
	link, _ := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	reactReq := mcp.CallToolRequest{}
	reactReq.Params.Arguments = map[string]any{"connection": testConn, "externalId": "ext-1", "reaction": "👍", "action": "toggle"}
	res, err := hub.handleReact(ctx, reactReq)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.IsError {
		t.Fatalf("expected an error for an invalid action, got: %+v", res)
	}
}

func TestHubReactErrorsWhenNotConnected(t *testing.T) {
	hub := NewHub()
	res, err := hub.handleReact(context.Background(), connReqFor(testConn))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.IsError || !strings.Contains(textOf(res), "not connected") {
		t.Fatalf("expected a not-connected error, got: %+v", res)
	}
}

func TestHubEditSendsEditRequest(t *testing.T) {
	link, gotRaw := startRelayTestServerCapturingClientMessages(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	orig := hubconn.AckWaitTimeout
	hubconn.AckWaitTimeout = 200 * time.Millisecond
	defer func() { hubconn.AckWaitTimeout = orig }()

	editReq := mcp.CallToolRequest{}
	editReq.Params.Arguments = map[string]any{"connection": testConn, "externalId": "ext-1", "text": "corrected"}
	res, err := hub.handleEdit(ctx, editReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_edit failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "edit request sent") || !strings.Contains(textOf(res), "no acknowledgement") {
		t.Fatalf("expected a timeout confirmation, got: %s", textOf(res))
	}

	select {
	case raw := <-gotRaw:
		var e wire.Edit
		if err := json.Unmarshal(raw, &e); err != nil {
			t.Fatalf("unmarshal sent edit: %v", err)
		}
		if e.ExternalID != "ext-1" || e.Text != "corrected" {
			t.Fatalf("unexpected edit request on the wire: %+v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received the edit request")
	}
}

func TestHubSendWithMentionsSendsMentionsOnTheWire(t *testing.T) {
	link, gotRaw := startRelayTestServerCapturingClientMessages(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	orig := hubconn.AckWaitTimeout
	hubconn.AckWaitTimeout = 200 * time.Millisecond
	defer func() { hubconn.AckWaitTimeout = orig }()

	sendReq := mcp.CallToolRequest{}
	sendReq.Params.Arguments = map[string]any{"connection": testConn,
		"text": "hi @Steffen",
		"mentions": []any{
			map[string]any{"peerId": "550e8400-e29b-41d4-a716-446655440000", "text": "@Steffen"},
		},
	}
	res, err := hub.handleSend(ctx, sendReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_send failed: err=%v result=%+v", err, res)
	}

	select {
	case raw := <-gotRaw:
		var m wire.Msg
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal sent msg: %v", err)
		}
		if len(m.Mentions) != 1 || m.Mentions[0].PeerID != "550e8400-e29b-41d4-a716-446655440000" || m.Mentions[0].Text != "@Steffen" {
			t.Fatalf("unexpected mentions on the wire: %+v", m.Mentions)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received the send")
	}
}

func TestHubSendRejectsMentionWithoutExactlyOneIdentifier(t *testing.T) {
	link, _ := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sendReq := mcp.CallToolRequest{}
	sendReq.Params.Arguments = map[string]any{"connection": testConn,
		"text": "hi",
		"mentions": []any{
			map[string]any{"peerId": "550e8400-e29b-41d4-a716-446655440000", "name": "Steffen"},
		},
	}
	res, err := hub.handleSend(ctx, sendReq)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.IsError || !strings.Contains(textOf(res), "exactly one") {
		t.Fatalf("expected a client-side validation error for two identifiers set, got: %+v", res)
	}
}

func TestHubEditWithMentionsSendsMentionsOnTheWire(t *testing.T) {
	link, gotRaw := startRelayTestServerCapturingClientMessages(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	orig := hubconn.AckWaitTimeout
	hubconn.AckWaitTimeout = 200 * time.Millisecond
	defer func() { hubconn.AckWaitTimeout = orig }()

	editReq := mcp.CallToolRequest{}
	editReq.Params.Arguments = map[string]any{"connection": testConn,
		"externalId": "ext-1",
		"text":       "corrected @Steffen",
		"mentions":   []any{map[string]any{"name": "Steffen"}},
	}
	res, err := hub.handleEdit(ctx, editReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_edit failed: err=%v result=%+v", err, res)
	}

	select {
	case raw := <-gotRaw:
		var e wire.Edit
		if err := json.Unmarshal(raw, &e); err != nil {
			t.Fatalf("unmarshal sent edit: %v", err)
		}
		if len(e.Mentions) != 1 || e.Mentions[0].Name != "Steffen" {
			t.Fatalf("unexpected mentions on the wire: %+v", e.Mentions)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received the edit request")
	}
}

func TestHubConfirmSendsAckAndPersistsCursor(t *testing.T) {
	link, gotRaw := startRelayTestServerCapturingClientMessages(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	confirmReq := mcp.CallToolRequest{}
	confirmReq.Params.Arguments = map[string]any{"connection": testConn, "cursor": "cursor-confirmed"}
	res, err := hub.handleConfirmReceived(ctx, confirmReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_confirm failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "cursor-confirmed") {
		t.Fatalf("expected the confirmed cursor in the result, got: %s", textOf(res))
	}

	select {
	case raw := <-gotRaw:
		var a wire.Ack
		if err := json.Unmarshal(raw, &a); err != nil {
			t.Fatalf("unmarshal sent ack: %v", err)
		}
		if a.AckCursor != "cursor-confirmed" {
			t.Fatalf("unexpected ack on the wire: %+v", a)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received the ack")
	}

	sess := sole(t, hub)
	sess.mu.Lock()
	id := sess.catchUpID
	got := sess.lastHandedOverCursor
	sess.mu.Unlock()
	if got != "cursor-confirmed" {
		t.Fatalf("expected lastHandedOverCursor cursor-confirmed, got %q", got)
	}
	if cs, ok, _ := connstore.GetCatchUp(id); !ok || cs.Cursor != "cursor-confirmed" {
		t.Fatalf("expected persisted catch-up cursor cursor-confirmed, got (%+v, %v)", cs, ok)
	}
}

// TestHubConfirmPrunesHandedOverAhead is the regression test for the leak
// found live, 2026-09-07: handedOverAhead entries recorded before a
// hub_confirm jump were never cleaned up, since hub_confirm moves the
// walk's own starting point straight past them without ever visiting any
// individual one (unlike hub_catch_up's own dedup loop, which deletes
// each entry as it walks over it). Left alone, the persisted set — a
// small connstore file on disk — would grow forever across a long-lived
// session that mostly reads live and only occasionally confirms.
func TestHubConfirmPrunesHandedOverAhead(t *testing.T) {
	link, _ := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	sess.mu.Lock()
	sess.handedOverAhead = map[string]bool{"cursor-a": true, "cursor-b": true}
	id := sess.catchUpID
	sess.mu.Unlock()
	saveHandedOverAhead(id, map[string]bool{"cursor-a": true, "cursor-b": true})
	if loaded := loadHandedOverAhead(id); len(loaded) != 2 {
		t.Fatalf("expected the pre-seeded set to persist, got: %+v", loaded)
	}

	confirmReq := mcp.CallToolRequest{}
	confirmReq.Params.Arguments = map[string]any{"connection": testConn, "cursor": "cursor-confirmed"}
	if res, err := hub.handleConfirmReceived(ctx, confirmReq); err != nil || res.IsError {
		t.Fatalf("hub_confirm failed: err=%v result=%+v", err, res)
	}

	sess = sole(t, hub)
	sess.mu.Lock()
	inMemory := sess.handedOverAhead
	sess.mu.Unlock()
	if len(inMemory) != 0 {
		t.Fatalf("expected handedOverAhead cleared in memory after hub_confirm, got: %+v", inMemory)
	}
	if loaded := loadHandedOverAhead(id); len(loaded) != 0 {
		t.Fatalf("expected the persisted set cleared after hub_confirm, got: %+v", loaded)
	}
}

// TestHubConfirmSurfacesBehindFromServerReply is the mcptools-level
// regression test for chat-relay's server-side extension (found live,
// 2026-09-08): a standalone ack's reply can carry a Behind count
// measured from the position just confirmed, and hub_confirm's result
// text must state it when the server sends one.
func TestHubConfirmSurfacesBehindFromServerReply(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.WriteJSON(wire.NewJoined("550e8400-e29b-41d4-a716-446655440000", "", ""))
		var raw json.RawMessage
		if err := conn.ReadJSON(&raw); err != nil {
			return
		}
		behind := 5
		conn.WriteJSON(wire.Ack{Type: wire.TypeAck, AckCursor: "cursor-confirmed", OK: wire.OK(true), Behind: &behind})
		time.Sleep(2 * time.Second)
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	confirmReq := mcp.CallToolRequest{}
	confirmReq.Params.Arguments = map[string]any{"connection": testConn, "cursor": "cursor-confirmed"}
	res, err := hub.handleConfirmReceived(ctx, confirmReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_confirm failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "up to 5 message(s) remain") {
		t.Fatalf("expected the behind count in the result, got: %s", textOf(res))
	}
}

// The server counts joins and leaves as entries; where it counts the
// messages apart, only those are named as remaining.
func TestHubConfirmNamesOnlyTheMessagesThatRemain(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.WriteJSON(wire.NewJoined("550e8400-e29b-41d4-a716-446655440000", "", ""))
		var raw json.RawMessage
		if err := conn.ReadJSON(&raw); err != nil {
			return
		}
		behind, msgs := 1974, 3
		conn.WriteJSON(wire.Ack{Type: wire.TypeAck, AckCursor: "cursor-confirmed", OK: wire.OK(true), Behind: &behind, BehindMessages: &msgs})
		time.Sleep(2 * time.Second)
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	confirmReq := mcp.CallToolRequest{}
	confirmReq.Params.Arguments = map[string]any{"connection": testConn, "cursor": "cursor-confirmed"}
	res, err := hub.handleConfirmReceived(ctx, confirmReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_confirm failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), " 3 message(s) remain") || strings.Contains(textOf(res), "1974") {
		t.Fatalf("expected only the 3 messages as remaining, got: %s", textOf(res))
	}
}

func TestHubConfirmErrorsWhenNotConnected(t *testing.T) {
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"connection": testConn, "cursor": "cursor-1"}
	res, err := hub.handleConfirmReceived(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.IsError || !strings.Contains(textOf(res), "not connected") {
		t.Fatalf("expected a not-connected error, got: %+v", res)
	}
}

func TestHubConfirmRequiresCursor(t *testing.T) {
	link, _ := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	res, err := hub.handleConfirmReceived(ctx, connReqFor(testConn))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.IsError {
		t.Fatalf("expected an error for a missing cursor, got: %+v", res)
	}
}

// TestHubSendWithConfirmCursorConfirmsBeforeSending is the regression
// test for hub_send's optional "confirmCursor" parameter ("part 1" of
// the message-id/confirm proposal, built 2026-09-08 per the project
// owner's own idea, coordinated live with chat-relay's author and
// customer-portal): passing it must have the exact same effect as
// calling hub_confirm(cursor) first — a standalone ack on the wire
// before the send's own message, and lastHandedOverCursor/
// handedOverAhead updated the same way — without a separate round trip.
func TestHubSendWithConfirmCursorConfirmsBeforeSending(t *testing.T) {
	orig := hubconn.AckWaitTimeout
	hubconn.AckWaitTimeout = 200 * time.Millisecond
	defer func() { hubconn.AckWaitTimeout = orig }()

	link, gotRaw := startRelayTestServerCapturingClientMessages(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	sess.mu.Lock()
	sess.handedOverAhead = map[string]bool{"cursor-a": true}
	id := sess.catchUpID
	sess.mu.Unlock()
	saveHandedOverAhead(id, map[string]bool{"cursor-a": true})

	sendReq := mcp.CallToolRequest{}
	sendReq.Params.Arguments = map[string]any{"connection": testConn, "text": "hi", "confirmCursor": "cursor-confirmed"}
	if res, err := hub.handleSend(ctx, sendReq); err != nil || res.IsError {
		t.Fatalf("hub_send failed: err=%v result=%+v", err, res)
	}

	var a wire.Ack
	select {
	case raw := <-gotRaw:
		if err := json.Unmarshal(raw, &a); err != nil {
			t.Fatalf("unmarshal first wire message: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received anything")
	}
	if a.AckCursor != "cursor-confirmed" {
		t.Fatalf("expected the standalone confirm ack to go out first, got: %+v", a)
	}

	sess = sole(t, hub)
	sess.mu.Lock()
	got := sess.lastHandedOverCursor
	inMemory := sess.handedOverAhead
	sess.mu.Unlock()
	if got != "cursor-confirmed" {
		t.Fatalf("expected lastHandedOverCursor cursor-confirmed, got %q", got)
	}
	if len(inMemory) != 0 {
		t.Fatalf("expected handedOverAhead cleared by the confirm, got: %+v", inMemory)
	}
}

func TestHubEditWithConfirmCursorConfirmsBeforeEditing(t *testing.T) {
	orig := hubconn.AckWaitTimeout
	hubconn.AckWaitTimeout = 200 * time.Millisecond
	defer func() { hubconn.AckWaitTimeout = orig }()

	link, _ := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	editReq := mcp.CallToolRequest{}
	editReq.Params.Arguments = map[string]any{"connection": testConn,
		"externalId": "ext-1", "text": "corrected", "confirmCursor": "cursor-confirmed",
	}
	if res, err := hub.handleEdit(ctx, editReq); err != nil || res.IsError {
		t.Fatalf("hub_edit failed: err=%v result=%+v", err, res)
	}

	sess := sole(t, hub)
	sess.mu.Lock()
	got := sess.lastHandedOverCursor
	sess.mu.Unlock()
	if got != "cursor-confirmed" {
		t.Fatalf("expected lastHandedOverCursor cursor-confirmed, got %q", got)
	}
}

func TestHubSendWithoutConfirmCursorDoesNotConfirm(t *testing.T) {
	orig := hubconn.AckWaitTimeout
	hubconn.AckWaitTimeout = 200 * time.Millisecond
	defer func() { hubconn.AckWaitTimeout = orig }()

	link, _ := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sendReq := mcp.CallToolRequest{}
	sendReq.Params.Arguments = map[string]any{"connection": testConn, "text": "hi"}
	if res, err := hub.handleSend(ctx, sendReq); err != nil || res.IsError {
		t.Fatalf("hub_send failed: err=%v result=%+v", err, res)
	}

	sess := sole(t, hub)
	sess.mu.Lock()
	got := sess.lastHandedOverCursor
	sess.mu.Unlock()
	if got != "" {
		t.Fatalf("expected lastHandedOverCursor untouched without confirmCursor, got %q", got)
	}
}

// TestHubReactReportsAckDirectly is the core regression test for the
// synchronous-ack feature: hub_react must report the actual reactionAck
// (not a generic "sent" confirmation) when one arrives before
// AckWaitTimeout, so a caller learns the real outcome — including
// failure — directly from this call instead of having to separately poll
// wait/hub_receive/hub_wait.
func TestHubReactReportsAckDirectly(t *testing.T) {
	link := startRelayTestServerEchoingAcks(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	reactReq := mcp.CallToolRequest{}
	reactReq.Params.Arguments = map[string]any{"connection": testConn, "externalId": "ext-1", "reaction": "👍", "action": "add"}
	res, err := hub.handleReact(ctx, reactReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_react failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "acknowledged") || !strings.Contains(text, "ext-1") {
		t.Fatalf("expected the reactionAck reported directly, got: %s", text)
	}
	if strings.Contains(text, "reaction request sent") {
		t.Fatalf("expected the real ack, not the fallback confirmation text, got: %s", text)
	}
}

func TestHubEditReportsAckDirectly(t *testing.T) {
	link := startRelayTestServerEchoingAcks(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	editReq := mcp.CallToolRequest{}
	editReq.Params.Arguments = map[string]any{"connection": testConn, "externalId": "ext-1", "text": "corrected"}
	res, err := hub.handleEdit(ctx, editReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_edit failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "acknowledged") || !strings.Contains(text, "ext-1") {
		t.Fatalf("expected the editAck reported directly, got: %s", text)
	}
	if strings.Contains(text, "edit request sent") {
		t.Fatalf("expected the real ack, not the fallback confirmation text, got: %s", text)
	}
}

func TestHubDeleteReportsAckDirectly(t *testing.T) {
	link := startRelayTestServerEchoingAcks(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	delReq := mcp.CallToolRequest{}
	delReq.Params.Arguments = map[string]any{"connection": testConn, "externalId": "ext-1"}
	res, err := hub.handleDelete(ctx, delReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_delete failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "acknowledged") || !strings.Contains(text, "ext-1") {
		t.Fatalf("expected the deleteAck reported directly, got: %s", text)
	}
	if strings.Contains(text, "delete request sent") {
		t.Fatalf("expected the real ack, not the fallback confirmation text, got: %s", text)
	}
}

func TestHubDeleteSendsDeleteRequestAndFallsBackOnTimeout(t *testing.T) {
	link, gotRaw := startRelayTestServerCapturingClientMessages(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	orig := hubconn.AckWaitTimeout
	hubconn.AckWaitTimeout = 200 * time.Millisecond
	defer func() { hubconn.AckWaitTimeout = orig }()

	delReq := mcp.CallToolRequest{}
	delReq.Params.Arguments = map[string]any{"connection": testConn, "externalId": "ext-1"}
	res, err := hub.handleDelete(ctx, delReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_delete failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "delete request sent") || !strings.Contains(textOf(res), "no acknowledgement") {
		t.Fatalf("expected a timeout confirmation, got: %s", textOf(res))
	}

	select {
	case raw := <-gotRaw:
		var d wire.Delete
		if err := json.Unmarshal(raw, &d); err != nil {
			t.Fatalf("unmarshal sent delete: %v", err)
		}
		if d.ExternalID != "ext-1" {
			t.Fatalf("unexpected delete request on the wire: %+v", d)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received the delete request")
	}
}

func TestHubDeleteErrorsWhenNotConnected(t *testing.T) {
	hub := NewHub()
	res, err := hub.handleDelete(context.Background(), connReqFor(testConn))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.IsError || !strings.Contains(textOf(res), "not connected") {
		t.Fatalf("expected a not-connected error, got: %+v", res)
	}
}

func TestHubSendReportsAckDirectlyOnTeamsSession(t *testing.T) {
	link := startRelayTestServerEchoingAcks(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sendReq := mcp.CallToolRequest{}
	sendReq.Params.Arguments = map[string]any{"connection": testConn, "text": "hello teams"}
	res, err := hub.handleSend(ctx, sendReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_send failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "acknowledged") {
		t.Fatalf("expected the sendAck reported directly on a teams session, got: %s", text)
	}
	if text == "sent" {
		t.Fatal("expected the real ack, not the bare plain-session confirmation")
	}
}

// TestHubSendDoesNotWaitOnAPlainHubConnectSession proves the actionAcks
// gate: a server declaring no per-action acks must return the bare "sent"
// confirmation immediately, with no ack-wait latency, since mcp-hub-server
// never emits a sendAck at all.
func TestHubSendDoesNotWaitOnAPlainHubConnectSession(t *testing.T) {
	url := startTestServer(t)
	sessionID := "550e8400-e29b-41d4-a716-446655440000"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": hubLink(url, sessionID)}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sendReq := mcp.CallToolRequest{}
	sendReq.Params.Arguments = map[string]any{"connection": testConn, "text": "hello"}
	start := time.Now()
	res, err := hub.handleSend(ctx, sendReq)
	elapsed := time.Since(start)
	if err != nil || res.IsError {
		t.Fatalf("handleSend failed: err=%v result=%+v", err, res)
	}
	if textOf(res) != "sent" {
		t.Fatalf(`expected the bare "sent" confirmation, got: %s`, textOf(res))
	}
	if elapsed > time.Second {
		t.Fatalf("expected no ack-wait latency on a plain session, took %v", elapsed)
	}
}

func TestHubEditErrorsWhenNotConnected(t *testing.T) {
	hub := NewHub()
	res, err := hub.handleEdit(context.Background(), connReqFor(testConn))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.IsError || !strings.Contains(textOf(res), "not connected") {
		t.Fatalf("expected a not-connected error, got: %+v", res)
	}
}

func TestTeamsRelayConnectSurfacesTeamsFields(t *testing.T) {
	topic := "Support chat"
	joined := wire.NewJoined("550e8400-e29b-41d4-a716-446655440000", "", "")
	joined.CanSend = true
	joined.ConversationKind = "oneOnOne"
	joined.Topic = &topic
	link := startRelayTestServerWithJoined(t, joined)
	ctx := context.Background()

	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link}
	res, err := hub.handleConnect(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("hub_connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	text := textOf(res)
	for _, want := range []string{
		"oneOnOne", `"Support chat"`,
		"Sending is currently permitted", "hub_catch_up()",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("expected result to mention %q, got: %s", want, text)
		}
	}
}

func TestTeamsRelayConnectNotesSendRefused(t *testing.T) {
	joined := wire.NewJoined("550e8400-e29b-41d4-a716-446655440000", "", "")
	joined.CanSend = false
	joined.ConversationKind = "group"
	link := startRelayTestServerWithJoined(t, joined)
	ctx := context.Background()

	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link}
	res, err := hub.handleConnect(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("hub_connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	text := textOf(res)
	if !strings.Contains(text, "NOT currently permitted") {
		t.Fatalf("expected a sending-not-permitted note, got: %s", text)
	}
}

// The secret is mandatory on the wire but managed here, so a caller that
// supplies none still connects — and the minted one is stored, so the next
// connect presents the same one and the identity stays resumable.
func TestTeamsRelayConnectMintsAndStoresASecretWhenCallerGivesNone(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, headers := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link}
	res, err := hub.handleConnect(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("expected the connect to succeed without a caller-supplied secret, got err=%v result=%+v", err, res)
	}
	sent := headers().Get("Agent-Secret")
	if sent == "" {
		t.Fatal("expected an Agent-Secret header to be sent even though the caller supplied none")
	}
	hub.handleDisconnect(ctx, connReqFor(testConn))

	target := connstore.Target{Link: link, Project: connstore.CurrentProject()}
	stored, ok, _ := connstore.Get(target)
	if !ok || stored.ReconnectSecret != sent {
		t.Fatalf("expected the minted secret %q to be stored, got %+v (ok=%v)", sent, stored, ok)
	}

	hub2 := NewHub()
	if res, err := hub2.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("second connect failed: err=%v result=%+v", err, res)
	}
	defer hub2.handleDisconnect(ctx, connReqFor(testConn))
	if got := headers().Get("Agent-Secret"); got != sent {
		t.Fatalf("expected the stored secret %q reused on a later connect, got %q", sent, got)
	}
}

func TestTeamsRelayConnectRejectsLinkWithoutFragment(t *testing.T) {
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn,
		"link": "wss://example.com/relay/join?c=abc",
	}
	res, err := hub.handleConnect(ctx, req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.IsError {
		t.Fatalf("expected an error for a link with no #-delimited secret, got: %+v", res)
	}
}

// TestCatchUpWithNoPriorPositionAndAZeroBehindReportsNothingToCatchUp
// covers the fresh connection a server can actually answer about: no
// lastHandedOverCursor here, and the server states 0 behind — which it
// can only state because it holds a position for this peer. Nothing to
// walk, and saying so is honest.
//
// The absent case is deliberately NOT this test: see
// TestAnAbsentBacklogIsNotReportedAsCaughtUp, which is the same shape
// with the field omitted and the opposite expectation.
func TestCatchUpWithNoPriorPositionAndAZeroBehindReportsNothingToCatchUp(t *testing.T) {
	link := startRelayTestServerWithJoined(t, wire.Joined{
		Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion,
		Behind: wire.BehindCount(0),
	})
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "nothing to catch up") {
		t.Fatalf("expected a nothing-to-catch-up result, got: %s", textOf(res))
	}
}

// TestCatchUpWithPriorPositionSendsMessageAfterWithCursor covers the
// normal walk case: a prior lastHandedOverCursor exists, so the tool
// should send messageAfter{cursor: ...} and, on the answering msg,
// return it as a single-message tool result and advance the persisted
// position to the new message's own cursor.
func TestCatchUpWithPriorPositionSendsMessageAfterWithCursor(t *testing.T) {
	upgrader := websocket.Upgrader{}
	gotReq := make(chan wire.MessageAfter, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		var m wire.MessageAfter
		if err := conn.ReadJSON(&m); err != nil {
			return
		}
		gotReq <- m
		conn.WriteJSON(wire.Msg{
			Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "the next one", TS: "ts1",
			Historical: true, Cursor: "cursor-2", ExternalID: "ext-1",
			Answers: &wire.Anchor{Cursor: "cursor-1"},
		})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	sess.mu.Lock()
	sess.lastHandedOverCursor = "cursor-1"
	sess.mu.Unlock()

	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "the next one") {
		t.Fatalf("expected the returned message text, got: %s", textOf(res))
	}
	if !strings.Contains(textOf(res), "more may remain") {
		t.Fatalf("expected the more-may-remain hint, got: %s", textOf(res))
	}

	select {
	case m := <-gotReq:
		if m.Type != wire.TypeMessageAfter || m.Cursor != "cursor-1" || m.At != "" {
			t.Fatalf("unexpected request: %+v", m)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received the messageAfter request")
	}

	sess = sole(t, hub)
	sess.mu.Lock()
	got := sess.lastHandedOverCursor
	sess.mu.Unlock()
	if got != "cursor-2" {
		t.Fatalf("expected lastHandedOverCursor advanced to cursor-2, got %q", got)
	}
}

// TestCatchUpReportsCaughtUpOnNoMoreMessages covers the terminator: the
// server answering noMoreMessages should produce a distinct "caught up"
// result, and must NOT advance lastHandedOverCursor (nothing was handed
// over).
func TestCatchUpReportsCaughtUpOnNoMoreMessages(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		var m wire.MessageAfter
		if err := conn.ReadJSON(&m); err != nil {
			return
		}
		conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{Cursor: "cursor-1"}))
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	sess.mu.Lock()
	sess.lastHandedOverCursor = "cursor-1"
	sess.mu.Unlock()

	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "caught up") {
		t.Fatalf("expected a caught-up result, got: %s", textOf(res))
	}

	sess = sole(t, hub)
	sess.mu.Lock()
	got := sess.lastHandedOverCursor
	sess.mu.Unlock()
	if got != "cursor-1" {
		t.Fatalf("expected lastHandedOverCursor unchanged at cursor-1, got %q", got)
	}
}

// TestCatchUpSeeksWhenNoPriorCursorButBehindReported covers the seek
// fallback: no lastHandedOverCursor yet, but the server reported Behind
// > 0 at connect — the tool should send messageAfter{at: ...} rather
// than reporting "nothing to catch up".
func TestCatchUpSeeksWhenNoPriorCursorButBehindReported(t *testing.T) {
	upgrader := websocket.Upgrader{}
	gotReq := make(chan wire.MessageAfter, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion,
			Behind: wire.BehindCount(3000), BehindSince: "2026-09-01T09:12:00Z",
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		var m wire.MessageAfter
		if err := conn.ReadJSON(&m); err != nil {
			return
		}
		gotReq <- m
		conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At}))
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "seeking to recent context") {
		t.Fatalf("expected a seek note, got: %s", textOf(res))
	}

	select {
	case m := <-gotReq:
		if m.Type != wire.TypeMessageAfter || m.At == "" || m.Cursor != "" {
			t.Fatalf("expected an at-anchored seek request, got: %+v", m)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received the messageAfter request")
	}
}

// TestTeamsRelayConnectSurfacesBehindWhenServerReportsIt proves the
// connect-time framing states "you were away" as a fact from
// wire.Joined.Behind/BehindSince, rather than leaving the model to
// notice it's missing something.
func TestTeamsRelayConnectSurfacesBehindWhenServerReportsIt(t *testing.T) {
	link := startRelayTestServerWithJoined(t, wire.Joined{
		Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion,
		Behind: wire.BehindCount(3), BehindSince: "2026-09-01T09:12:00Z",
	})
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	res, err := hub.handleConnect(ctx, connReq)
	if err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	text := textOf(res)
	if !strings.Contains(text, "You were away: 3 message") || !strings.Contains(text, "hub_catch_up") {
		t.Fatalf("expected a behind note mentioning hub_catch_up, got: %s", text)
	}
}

// TestTeamsRelayConnectOmitsBehindWhenServerDoesNotReportIt confirms no
// note appears when a server doesn't set Behind (the common case today).
func TestTeamsRelayConnectOmitsBehindWhenServerDoesNotReportIt(t *testing.T) {
	link := startRelayTestServerWithJoined(t, wire.Joined{
		Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion,
	})
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	res, err := hub.handleConnect(ctx, connReq)
	if err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	if strings.Contains(textOf(res), "You were away") {
		t.Fatalf("expected no behind note, got: %s", textOf(res))
	}
}

// TestCatchUpPersistsCursorAcrossHubInstances is the end-to-end version
// of TestSetCatchUpKeyPersistsAcrossHubInstances: a real hub_catch_up
// call against a live connection persists the returned message's cursor,
// and a second *Hub connecting to the same link+project recovers it as
// its starting anchor without ever receiving anything live itself.
func TestCatchUpPersistsCursorAcrossHubInstances(t *testing.T) {
	upgrader := websocket.Upgrader{}
	gotFirstReq := make(chan wire.MessageAfter, 1)
	link := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		var m wire.MessageAfter
		if err := conn.ReadJSON(&m); err != nil {
			return
		}
		gotFirstReq <- m
		conn.WriteJSON(wire.Msg{
			Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "persisted one", TS: "ts1",
			Historical: true, Cursor: "cursor-persisted", ExternalID: "ext-1",
			Answers: &wire.Anchor{Cursor: "cursor-0"},
		})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	link = "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	first := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := first.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	sess := sole(t, first)
	sess.mu.Lock()
	sess.lastHandedOverCursor = "cursor-0"
	sess.mu.Unlock()

	if res, err := first.handleCatchUp(ctx, connReqFor(testConn)); err != nil || res.IsError {
		t.Fatalf("hub_catch_up failed: err=%v result=%+v", err, res)
	}
	first.handleDisconnect(ctx, connReqFor(testConn))

	select {
	case <-gotFirstReq:
	case <-time.After(2 * time.Second):
		t.Fatal("server never received the first messageAfter request")
	}

	// A second, independent *Hub (standing in for a fresh process)
	// connecting to the same link+project should recover cursor-persisted
	// without any live traffic telling it — pure persistence.
	second := NewHub()
	id := targetForLink(ctx, link)
	secondSess, err := second.open(testConn)
	if err != nil {
		t.Fatalf("opening a session on the second hub: %v", err)
	}
	secondSess.setCatchUpKey(id)

	sess = secondSess
	sess.mu.Lock()
	got := sess.lastHandedOverCursor
	sess.mu.Unlock()
	if got != "cursor-persisted" {
		t.Fatalf("expected the second Hub to recover cursor-persisted, got %q", got)
	}
}

// TestCatchUpSkipsMessageAlreadyHandedOverViaHubReceive is the core
// dedup regression test: a message already shown to the model via
// hub_receive (a confirmed synchronous hand-over) must NOT be shown
// again by hub_catch_up — the walk should advance past it silently and
// return the next genuinely new message instead.
func TestCatchUpSkipsMessageAlreadyHandedOverViaHubReceive(t *testing.T) {
	upgrader := websocket.Upgrader{}
	var reqLog []wire.MessageAfter
	var reqMu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)

		// Live traffic: a message the model will see via hub_receive
		// BEFORE ever calling hub_catch_up.
		live := wire.NewBroadcastMsg("6ba7b810-9dad-11d1-80b4-00c04fd430c8", "seen live first", "ts-live", nil, "", "", nil)
		live.Cursor = "cursor-live-1"
		live.ExternalID = "ext-live-1"
		conn.WriteJSON(live)

		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			reqMu.Lock()
			reqLog = append(reqLog, m)
			reqMu.Unlock()
			switch m.Cursor {
			case "cursor-0":
				// First catch-up call walks straight into the message
				// already seen live — must be skipped, not shown again.
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "seen live first", TS: "ts-live",
					Historical: true, Cursor: "cursor-live-1", ExternalID: "ext-live-1",
					Answers: &wire.Anchor{Cursor: "cursor-0"},
				})
			case "cursor-live-1":
				// Second internal step: the genuinely new message beyond it.
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "genuinely new", TS: "ts-new",
					Historical: true, Cursor: "cursor-new-1", ExternalID: "ext-new-1",
					Answers: &wire.Anchor{Cursor: "cursor-live-1"},
				})
			default:
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{Cursor: m.Cursor}))
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	// The model reads live traffic first, via hub_receive — this is what
	// populates handedOverAhead with cursor-live-1.
	deadlinePoll(t, func() bool {
		conn, _ := sole(t, hub).activeConn()
		hasEvents, _ := conn.Peek()
		return hasEvents
	})
	res, err := hub.handleReceive(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_receive failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "seen live first") {
		t.Fatalf("expected the live message via hub_receive, got: %s", textOf(res))
	}

	// Now catch up from a position before it — the walk should skip the
	// already-seen message and return "genuinely new" instead.
	sess := sole(t, hub)
	sess.mu.Lock()
	sess.lastHandedOverCursor = "cursor-0"
	sess.mu.Unlock()

	res, err = hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if strings.Contains(text, "seen live first") {
		t.Fatalf("expected the already-seen message to be skipped, not re-shown, got: %s", text)
	}
	if !strings.Contains(text, "genuinely new") {
		t.Fatalf("expected the genuinely new message, got: %s", text)
	}

	reqMu.Lock()
	got := len(reqLog)
	reqMu.Unlock()
	if got != 2 {
		t.Fatalf("expected exactly 2 internal messageAfter calls (skip + find), got %d: %+v", got, reqLog)
	}
}

// TestHandedOverAheadPersistsAcrossHubInstances is
// TestCatchUpSkipsMessageAlreadyHandedOverViaHubReceive, but with the dedup
// verified across two independent *Hub instances (standing in for a
// process restart/reconnect) rather than within one — the regression test
// for the persistence gap found live, 2026-09-07: handedOverAhead used to
// be in-memory only and reset on every reconnect, so a message shown live
// via hub_receive/hub_wait before a drop would be silently re-presented
// (not skipped) by hub_catch_up after reconnecting, even though the
// hand-over had genuinely already happened.
func TestHandedOverAheadPersistsAcrossHubInstances(t *testing.T) {
	upgrader := websocket.Upgrader{}
	var reqLog []wire.MessageAfter
	var reqMu sync.Mutex
	link := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)

		live := wire.NewBroadcastMsg("6ba7b810-9dad-11d1-80b4-00c04fd430c8", "seen live first", "ts-live", nil, "", "", nil)
		live.Cursor = "cursor-live-1"
		live.ExternalID = "ext-live-1"
		conn.WriteJSON(live)

		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			reqMu.Lock()
			reqLog = append(reqLog, m)
			reqMu.Unlock()
			switch m.Cursor {
			case "cursor-0":
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "seen live first", TS: "ts-live",
					Historical: true, Cursor: "cursor-live-1", ExternalID: "ext-live-1",
					Answers: &wire.Anchor{Cursor: "cursor-0"},
				})
			default:
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{Cursor: m.Cursor}))
			}
		}
	}))
	t.Cleanup(srv.Close)
	link = "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	first := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := first.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}

	deadlinePoll(t, func() bool {
		conn, _ := sole(t, first).activeConn()
		hasEvents, _ := conn.Peek()
		return hasEvents
	})
	res, err := first.handleReceive(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_receive failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "seen live first") {
		t.Fatalf("expected the live message via hub_receive, got: %s", textOf(res))
	}
	first.handleDisconnect(ctx, connReqFor(testConn))

	// A second, independent *Hub connecting to the same key catches up
	// from before the already-seen cursor — it must skip it silently
	// (proving handedOverAhead survived) rather than re-present it.
	// handleConnect calls setCatchUpKey internally, which loads
	// whatever's persisted for this key (including handedOverAhead); the
	// manual lastHandedOverCursor override below simulates "this process
	// had already walked to cursor-0," the same trick
	// TestCatchUpPersistsCursorAcrossHubInstances uses.
	second := NewHub()
	if res, err := second.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("second connect failed: err=%v result=%+v", err, res)
	}
	defer second.handleDisconnect(ctx, connReqFor(testConn))
	sess := sole(t, second)
	sess.mu.Lock()
	sess.lastHandedOverCursor = "cursor-0"
	sess.mu.Unlock()

	res, err = second.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if strings.Contains(text, "seen live first") {
		t.Fatalf("expected the already-seen message to be skipped across the reconnect, got: %s", text)
	}
	if !strings.Contains(text, "caught up") {
		t.Fatalf("expected a clean caught-up result once the only pending message was skipped, got: %s", text)
	}
}

// TestCatchUpSeekRecordsGapAndSurfacesItOnLaterCalls proves the seek-gap
// is persisted as ongoing state — recorded when a real seek happens
// (Behind above the threshold), and still mentioned on a LATER,
// unrelated hub_catch_up call that has nothing to do with creating it.
func TestCatchUpSeekRecordsGapAndSurfacesItOnLaterCalls(t *testing.T) {
	upgrader := websocket.Upgrader{}
	callCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion,
			Behind: wire.BehindCount(3000), BehindSince: "2026-09-01T09:12:00Z",
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			callCount++
			conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	// First call: performs the seek, records the gap.
	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up (seek) failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "now recorded") {
		t.Fatalf("expected the seek's own result to mention the gap being recorded, got: %s", textOf(res))
	}

	// Second call: caught up (noMoreMessages), but the gap from the FIRST
	// call must still be mentioned — it wasn't walked, so it's not gone.
	res, err = hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up (second) failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "caught up") {
		t.Fatalf("expected a caught-up result, got: %s", text)
	}
	if !strings.Contains(text, "2026-09-01T09:12:00Z") {
		t.Fatalf("expected the persisted gap to still be mentioned, got: %s", text)
	}
	// Regression for the stale-wording bug found live, 2026-09-08: the
	// note used to say "not walked by this tool" without ever mentioning
	// hub_catch_up(gap: true) actually existed — left over from before
	// that feature shipped, so a caller reading only this note had no
	// way to learn how to retrieve the gap.
	if !strings.Contains(text, "hub_catch_up(gap: true)") {
		t.Fatalf("expected the note to name hub_catch_up(gap: true), got: %s", text)
	}
}

// TestBehindNoteSurfacesRecordedGapAtConnect proves the gap is also
// surfaced at connect time, not only from hub_catch_up itself — a fresh
// *Hub (a new process) connecting to a link whose key already has a
// persisted gap on record should mention it in the connect result.
func TestBehindNoteSurfacesRecordedGapAtConnect(t *testing.T) {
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
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#secret-1"
	ctx := context.Background()

	id := targetForLink(ctx, link)
	setCatchUpGapFromAt(id, "2026-09-01T09:12:00Z", "2026-09-04T15:00:00Z")

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	res, err := hub.handleConnect(ctx, connReq)
	if err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	text := textOf(res)
	if !strings.Contains(text, "still on record") || !strings.Contains(text, "2026-09-01T09:12:00Z") {
		t.Fatalf("expected the connect result to mention the recorded gap, got: %s", text)
	}
	// Regression for the stale-wording bug found live, 2026-09-08 — see
	// the matching assertion in TestCatchUpSeekRecordsGapAndSurfacesItOnLaterCalls.
	if !strings.Contains(text, "hub_catch_up(gap: true)") {
		t.Fatalf("expected the note to name hub_catch_up(gap: true), got: %s", text)
	}
}

// TestCatchUpGapReportsNoneWhenNoGapRecorded proves hub_catch_up(gap:
// true) is a clean no-op — not an error, not a fall-through to normal
// behavior — when this session has no recorded gap.
func TestCatchUpGapReportsNoneWhenNoGapRecorded(t *testing.T) {
	link, _ := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"connection": testConn, "gap": true}
	res, err := hub.handleCatchUp(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up(gap: true) failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "no recorded gap") {
		t.Fatalf("expected a no-recorded-gap result, got: %s", textOf(res))
	}
}

// TestCatchUpGapWalksThenClearsOnReachingTo is the core regression test
// for the retrieval feature requested directly by the project owner,
// 2026-09-07: a recorded gap used to be purely informational (see
// TestCatchUpSeekRecordsGapAndSurfacesItOnLaterCalls) — nothing could
// actually walk back into it. This proves hub_catch_up(gap: true) walks
// forward from the gap's own start (independent of the normal
// lastHandedOverCursor position), advances AnchorCursor as it goes, and
// clears the gap entirely, without delivering it, at the first message
// whose TS reaches the gap's recorded end.
func TestCatchUpGapWalksThenClearsOnReachingTo(t *testing.T) {
	upgrader := websocket.Upgrader{}
	var reqLog []wire.MessageAfter
	var reqMu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			reqMu.Lock()
			reqLog = append(reqLog, m)
			reqMu.Unlock()
			switch {
			case m.At == "2026-09-01T09:00:00Z":
				// First gap-retrieval step: anchored on the gap's coarse
				// From timestamp (AnchorCursor not set yet).
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "mid-gap message", TS: "2026-09-01T09:05:00Z",
					Historical: true, Cursor: "cursor-gap-1", ExternalID: "ext-gap-1",
					Answers: &wire.Anchor{At: "2026-09-01T09:00:00Z"},
				})
			case m.Cursor == "cursor-gap-1":
				// Second step: precise cursor continuation, the gap's
				// last message.
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "last gap message", TS: "2026-09-01T09:59:59.5Z",
					Historical: true, Cursor: "cursor-gap-2", ExternalID: "ext-gap-2",
					Answers: &wire.Anchor{Cursor: "cursor-gap-1"},
				})
			case m.Cursor == "cursor-gap-2":
				// At the gap's recorded To: where ordinary catch-up
				// began, so it closes the gap without being part of it.
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "first message after the gap", TS: "2026-09-01T10:00:00.25Z",
					Historical: true, Cursor: "cursor-after-gap", ExternalID: "ext-after-gap",
					Answers: &wire.Anchor{Cursor: "cursor-gap-2"},
				})
			default:
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	id := targetForLink(ctx, link)
	// Cleared first: this package shares one connection store, and a
	// closed httptest server's port is reused, so an earlier test's
	// target can be this one's — and that test's gap would be retrieved
	// before this one's.
	resetCatchUpGaps(id)
	setCatchUpGapFromAt(id, "2026-09-01T09:00:00Z", "2026-09-01T10:00:00Z")
	// A later seek's range, which finishing the first must leave in place.
	setCatchUpGapFromAt(id, "2026-09-02T09:00:00Z", "2026-09-02T10:00:00Z")

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	gapReq := mcp.CallToolRequest{}
	gapReq.Params.Arguments = map[string]any{"connection": testConn, "gap": true}

	// Step 1: retrieves the mid-gap message, gap stays recorded with
	// AnchorCursor advanced.
	res, err := hub.handleCatchUp(ctx, gapReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up(gap: true) step 1 failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "mid-gap message") {
		t.Fatalf("expected the mid-gap message, got: %s", text)
	}
	if !strings.Contains(text, "more of the gap") {
		t.Fatalf("expected a not-yet-complete note, got: %s", text)
	}
	if g, ok := loadCatchUpGap(id); !ok || g.AnchorCursor != "cursor-gap-1" {
		t.Fatalf("expected the gap's AnchorCursor to advance to cursor-gap-1, got: %+v (ok=%v)", g, ok)
	}

	// Step 2: retrieves the gap's last message. At one message per call
	// it cannot yet know nothing follows inside the range.
	res, err = hub.handleCatchUp(ctx, gapReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up(gap: true) step 2 failed: err=%v result=%+v", err, res)
	}
	text = textOf(res)
	if !strings.Contains(text, "last gap message") {
		t.Fatalf("expected the last gap message, got: %s", text)
	}

	// Step 3: the next message reaches the gap's own To, which must clear
	// the gap entirely without delivering that message.
	res, err = hub.handleCatchUp(ctx, gapReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up(gap: true) step 3 failed: err=%v result=%+v", err, res)
	}
	text = textOf(res)
	if strings.Contains(text, "first message after the gap") {
		t.Fatalf("the message at the gap's end belongs to ordinary catch-up, yet the gap delivered it: %s", text)
	}
	if !strings.Contains(text, "gap range fully retrieved") {
		t.Fatalf("expected a gap-fully-retrieved note, got: %s", text)
	}
	if !strings.Contains(text, "Still recorded: the range 2026-09-02T09:00:00Z to 2026-09-02T10:00:00Z") {
		t.Fatalf("finishing one range did not name the one still recorded: %s", text)
	}
	if g, ok := loadCatchUpGap(id); !ok || g.FromAt != "2026-09-02T09:00:00Z" {
		t.Fatalf("expected only the walked range cleared and the later one next, got %+v (ok=%v)", g, ok)
	}

	reqMu.Lock()
	got := len(reqLog)
	reqMu.Unlock()
	if got != 3 {
		t.Fatalf("expected exactly 3 messageAfter calls (one per gap step), got %d: %+v", got, reqLog)
	}
}

// TestCatchUpGapRetrievesPeerlessSystemMsg is the end-to-end regression
// test for the bug found live, 2026-09-07/08, coordinating with
// chat-relay's author and customer-portal on the hub:
// hub_catch_up(gap: true) timed out repeatedly and never advanced when
// the next message in the gap was a legitimate peerless system event
// (e.g. chat-relay's "chat renamed" notification, sender null). Root
// cause was in hubconn.decodeEvent, not here — it used to reject any
// "msg" with an empty PeerID as garbage, so the server's fast, correct
// answer never survived decoding to reach the waiting
// RequestMessageAfterAwaiting claim, and the call always hit its 5s
// timeout instead. This proves the fix end-to-end: a gap message with no
// PeerID is retrieved and formatted like any other, and the walk
// continues past it.
func TestCatchUpGapRetrievesPeerlessSystemMsg(t *testing.T) {
	orig := hubconn.AckWaitTimeout
	hubconn.AckWaitTimeout = 200 * time.Millisecond
	defer func() { hubconn.AckWaitTimeout = orig }()

	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			if m.At == "2026-09-01T09:00:00Z" {
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "", Text: "— chat renamed to \"Chat Relay\" —",
					TS: "2026-09-01T09:05:00Z", Historical: true, Cursor: "cursor-gap-1", ExternalID: "ext-gap-1",
					Answers: &wire.Anchor{At: "2026-09-01T09:00:00Z"},
				})
				continue
			}
			conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	id := targetForLink(ctx, link)
	setCatchUpGapFromAt(id, "2026-09-01T09:00:00Z", "2026-09-01T10:00:00Z")

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	gapReq := mcp.CallToolRequest{}
	gapReq.Params.Arguments = map[string]any{"connection": testConn, "gap": true}
	res, err := hub.handleCatchUp(ctx, gapReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up(gap: true) failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "chat renamed") {
		t.Fatalf("expected the peerless gap message to be retrieved (not a timeout), got: %s", text)
	}
	if g, ok := loadCatchUpGap(id); !ok || g.AnchorCursor != "cursor-gap-1" {
		t.Fatalf("expected the gap's AnchorCursor to advance past the peerless message, got: %+v (ok=%v)", g, ok)
	}
}

// TestCatchUpGapDedupBranchPrunesHandedOverAhead is the regression test
// for the pruning gap found live, 2026-09-08, coordinating with
// chat-relay's author and customer-portal on the hub: unlike the
// ordinary (non-gap) walk's own dedup branch, handleCatchUpGap's dedup
// branch used to only READ handedOverAhead (to decide whether to
// advance past a duplicate silently) and never pruned the entry it just
// consumed — so a session doing most of its gap retrieval through
// repeated hub_catch_up(gap: true) calls accumulated dead entries
// without bound (customer-portal reported ~280 of them live). This
// proves the fix: hitting a duplicate during a gap walk now deletes it
// from both the in-memory set and its persisted form, the same way the
// ordinary walk's mirror branch already did.
func TestCatchUpGapDedupBranchPrunesHandedOverAhead(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			switch {
			case m.At == "2026-09-01T09:00:00Z":
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "already seen",
					TS: "2026-09-01T09:05:00Z", Historical: true, Cursor: "cursor-dup-1", ExternalID: "ext-dup-1",
					Answers: &wire.Anchor{At: "2026-09-01T09:00:00Z"},
				})
			default:
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	id := targetForLink(ctx, link)
	setCatchUpGapFromAt(id, "2026-09-01T09:00:00Z", "2026-09-01T10:00:00Z")

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	// Simulate: cursor-dup-1 was already handed over via a prior
	// synchronous call (e.g. ordinary hub_catch_up already delivered it).
	sess := sole(t, hub)
	sess.mu.Lock()
	sess.handedOverAhead = map[string]bool{"cursor-dup-1": true}
	sess.mu.Unlock()
	saveHandedOverAhead(id, map[string]bool{"cursor-dup-1": true})

	gapReq := mcp.CallToolRequest{}
	gapReq.Params.Arguments = map[string]any{"connection": testConn, "gap": true}
	if res, err := hub.handleCatchUp(ctx, gapReq); err != nil || res.IsError {
		t.Fatalf("hub_catch_up(gap: true) failed: err=%v result=%+v", err, res)
	}

	sess = sole(t, hub)
	sess.mu.Lock()
	_, stillPresentInMemory := sess.handedOverAhead["cursor-dup-1"]
	sess.mu.Unlock()
	if stillPresentInMemory {
		t.Fatal("expected cursor-dup-1 to be pruned from in-memory handedOverAhead after the gap walk deduped it")
	}
	if persisted := loadHandedOverAhead(id); persisted["cursor-dup-1"] {
		t.Fatal("expected cursor-dup-1 to be pruned from the persisted handedOverAhead too")
	}
}

// A large backlog is seeked past even when a position IS known — walking
// it one message at a time is the round-trip cost the threshold exists to
// avoid. The skip must be recorded, so it stays both announced and
// retrievable, and it must happen only once: Behind is a connect-time
// snapshot that never moves, so a second seek would overwrite the gap
// record and lose whatever of it had been retrieved.
func TestCatchUpSeeksPastALargeBacklogEvenWithAKnownCursorAndOnlyOnce(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	var mu sync.Mutex
	var anchors []wire.Anchor
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(),
			Behind: wire.BehindCount(3000), BehindSince: "2026-09-01T09:12:00Z",
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			mu.Lock()
			anchors = append(anchors, wire.Anchor{At: m.At, Cursor: m.Cursor})
			mu.Unlock()
			conn.WriteJSON(wire.Msg{
				Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440099",
				Text: "after the seek", Cursor: "cursor-live-1", Historical: true,
				Answers: &wire.Anchor{At: m.At, Cursor: m.Cursor},
			})
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	// A known position, exactly the case that used to walk regardless.
	sess := sole(t, hub)
	sess.mu.Lock()
	sess.lastHandedOverCursor = "cursor-known"
	sess.mu.Unlock()

	first, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || first.IsError {
		t.Fatalf("first catch-up failed: err=%v result=%+v", err, first)
	}
	if !strings.Contains(textOf(first), "seeking to recent context") {
		t.Fatalf("expected a seek past the 3000-message backlog, got: %s", textOf(first))
	}
	if !strings.Contains(textOf(first), "hub_catch_up(gap: true)") {
		t.Fatalf("expected the skipped range to be announced as retrievable, got: %s", textOf(first))
	}

	mu.Lock()
	firstAnchor := anchors[0]
	mu.Unlock()
	if firstAnchor.At == "" || firstAnchor.Cursor != "" {
		t.Fatalf("expected the first request to seek by timestamp, not walk by cursor, got %+v", firstAnchor)
	}

	sess = sole(t, hub)
	sess.mu.Lock()
	id := sess.catchUpID
	sess.mu.Unlock()
	from, to, ok := oldestGap(id)
	if !ok || from != "2026-09-01T09:12:00Z" || to == "" {
		t.Fatalf("expected the skipped range recorded from the server's last-acked position, got from=%q to=%q ok=%v", from, to, ok)
	}

	// Behind is still 3000. A second call must walk from where the seek
	// landed rather than seek again and overwrite the gap.
	second, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || second.IsError {
		t.Fatalf("second catch-up failed: err=%v result=%+v", err, second)
	}
	if strings.Contains(textOf(second), "seeking to recent context") {
		t.Fatalf("expected no second seek, got: %s", textOf(second))
	}
	if from2, to2, ok2 := oldestGap(id); !ok2 || from2 != from || to2 != to {
		t.Fatalf("expected the gap record untouched by the second call, got from=%q to=%q ok=%v", from2, to2, ok2)
	}
}

// With no BehindSince to anchor a gap record, a seek could not be
// announced or retrieved — so a large backlog walks instead. A silent
// skip is the one outcome that is never acceptable here.
func TestCatchUpWalksALargeBacklogWhenTheSkipCouldNotBeRecorded(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	var mu sync.Mutex
	var anchors []wire.Anchor
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		// Behind without BehindSince: the spec requires them together, so
		// this is a server that got it wrong — and being wrong must not
		// cost the model messages it is never told about.
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(),
			Behind: wire.BehindCount(3000),
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			mu.Lock()
			anchors = append(anchors, wire.Anchor{At: m.At, Cursor: m.Cursor})
			mu.Unlock()
			conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	sess.mu.Lock()
	sess.lastHandedOverCursor = "cursor-known"
	sess.mu.Unlock()

	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("catch-up failed: err=%v result=%+v", err, res)
	}
	if strings.Contains(textOf(res), "seeking to recent context") {
		t.Fatalf("expected a walk when the skip could not be recorded, got: %s", textOf(res))
	}
	mu.Lock()
	first := anchors[0]
	mu.Unlock()
	if first.Cursor != "cursor-known" {
		t.Fatalf("expected a walk from the known cursor, got %+v", first)
	}
	sess = sole(t, hub)
	sess.mu.Lock()
	id := sess.catchUpID
	sess.mu.Unlock()
	if _, _, ok := oldestGap(id); ok {
		t.Fatal("expected no gap recorded when nothing was skipped")
	}
}

// Discarding a gap must leave a record, not a hole: "nobody read this
// range, deliberately" has to stay distinguishable from "there was never
// a gap", or the discard reintroduces exactly the silence the gap
// mechanism exists to prevent.
func TestDiscardGapWritesItOffAndRecordsTheDecision(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	sess.mu.Lock()
	id := sess.catchUpID
	sess.mu.Unlock()
	setCatchUpGapFromAt(id, "2026-09-01T09:00:00Z", "2026-09-08T09:00:00Z")

	discardReq := mcp.CallToolRequest{}
	discardReq.Params.Arguments = map[string]any{"connection": testConn, "discardGap": true}
	res, err := hub.handleCatchUp(ctx, discardReq)
	if err != nil || res.IsError {
		t.Fatalf("discard failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "UNREAD") || !strings.Contains(text, "2026-09-01T09:00:00Z") {
		t.Fatalf("expected the result to state plainly what was written off, got: %s", text)
	}

	if _, _, ok := oldestGap(id); ok {
		t.Fatal("expected the open gap to be gone after a discard")
	}
	cs, _, _ := connstore.GetCatchUp(id)
	if len(cs.Discarded) != 1 {
		t.Fatalf("expected the decision recorded, got %+v", cs.Discarded)
	}
	if cs.Discarded[0].From != "2026-09-01T09:00:00Z" || cs.Discarded[0].To != "2026-09-08T09:00:00Z" {
		t.Fatalf("expected the discarded range recorded verbatim, got %+v", cs.Discarded[0])
	}
	if cs.Discarded[0].At.IsZero() {
		t.Fatal("expected the discard to be timestamped")
	}

	// And it must stop nagging: a later catch-up no longer mentions it.
	if again, err := hub.handleCatchUp(ctx, connReqFor(testConn)); err == nil && !again.IsError {
		if strings.Contains(textOf(again), "not yet walked") {
			t.Fatalf("expected no further gap nagging after a discard, got: %s", textOf(again))
		}
	}
}

func TestDiscardGapWithNoGapChangesNothing(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := startRelayTestServer(t)
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	discardReq := mcp.CallToolRequest{}
	discardReq.Params.Arguments = map[string]any{"connection": testConn, "discardGap": true}
	res, err := hub.handleCatchUp(ctx, discardReq)
	if err != nil || res.IsError {
		t.Fatalf("discard failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "nothing to discard") {
		t.Fatalf("expected a plain no-op answer, got: %s", textOf(res))
	}
	sess := sole(t, hub)
	sess.mu.Lock()
	id := sess.catchUpID
	sess.mu.Unlock()
	if cs, _, _ := connstore.GetCatchUp(id); len(cs.Discarded) != 0 {
		t.Fatalf("expected nothing recorded when there was nothing to discard, got %+v", cs.Discarded)
	}
}

// A returning tool call IS delivery to the model, so it should confirm
// itself rather than asking the model to repeat the fact via hub_confirm.
// Without this, a client reading only through blocking calls never
// advanced its position at all: each delivery recorded the cursor as
// merely "seen ahead" while simultaneously satisfying the confirm
// reminder's condition, so the reminder never fired either — the position
// stayed frozen and the ahead set grew without bound.
func TestLiveDeliveryConfirmsItselfOnceKnownCaughtUp(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	live := make(chan string)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(),
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		// ONE WRITER AT A TIME. This fixture answers reads on its own
		// goroutine while the test pushes live messages from another,
		// and a websocket permits exactly one concurrent writer — the
		// same rule the real server obeys with a single write loop.
		// Without this the two raced on the connection's write state,
		// which -race reported against the fixture rather than against
		// anything it was testing.
		var writeMu sync.Mutex
		write := func(v any) {
			writeMu.Lock()
			defer writeMu.Unlock()
			conn.WriteJSON(v)
		}
		go func() {
			for {
				var m wire.MessageAfter
				if err := conn.ReadJSON(&m); err != nil {
					return
				}
				write(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
			}
		}()
		for cursor := range live {
			write(wire.Msg{
				Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440099",
				Text: "live " + cursor, Cursor: cursor,
			})
		}
		<-make(chan struct{})
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	sess := sole(t, hub)
	sess.mu.Lock()
	id := sess.catchUpID
	sess.mu.Unlock()

	// Before anything establishes that nothing precedes live traffic, a
	// delivered live cursor must NOT move the position: the client cannot
	// tell whether something sits between, and guessing would skip it.
	live <- "cursor-before-catchup"
	waitForBufferedEvent(t, hub)
	if _, err := hub.handleReceive(ctx, connReqFor(testConn)); err != nil {
		t.Fatalf("hub_receive: %v", err)
	}
	if cs, _, _ := connstore.GetCatchUp(id); cs.Cursor != "" {
		t.Fatalf("expected no position advance before being told it is contiguous, got %q", cs.Cursor)
	}

	// A catch-up answering "caught up" is the server saying exactly that.
	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("catch-up failed: err=%v result=%+v", err, res)
	}
	// Either phrasing is the server saying nothing precedes live traffic:
	// a walk that reached the end, or no backlog to walk in the first
	// place.
	if !strings.Contains(textOf(res), "caught up") && !strings.Contains(textOf(res), "nothing to catch up") {
		t.Fatalf("expected an answer establishing contiguity, got: %s", textOf(res))
	}

	live <- "cursor-after-catchup"
	waitForBufferedEvent(t, hub)
	if _, err := hub.handleReceive(ctx, connReqFor(testConn)); err != nil {
		t.Fatalf("hub_receive: %v", err)
	}
	cs, _, _ := connstore.GetCatchUp(id)
	if cs.Cursor != "cursor-after-catchup" {
		t.Fatalf("expected the live delivery to confirm itself, got cursor %q", cs.Cursor)
	}
	// And it must not also be left stacked in the ahead set, which is what
	// a reconnect would otherwise have to re-walk.
	for _, c := range cs.Ahead {
		if c == "cursor-after-catchup" {
			t.Fatalf("expected the confirmed cursor removed from ahead, got %v", cs.Ahead)
		}
	}
	close(live)
}

func waitForBufferedEvent(t *testing.T, hub *Hub) {
	t.Helper()
	conn, _ := sole(t, hub).activeConn()
	for i := 0; i < 200; i++ {
		if has, _ := conn.Peek(); has {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no event arrived")
}

// hub_read must not consume a backlog — the position and any recorded gap
// stay put, so asking about the past cannot eat what is still unread. But
// the delivery itself IS recorded: the message reached the model, and a
// later catch-up should skip past it rather than show it twice.
func TestReadRecordsTheDeliveryWithoutConsumingTheBacklog(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	var mu sync.Mutex
	var anchors []wire.Anchor
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(),
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			mu.Lock()
			anchors = append(anchors, wire.Anchor{At: m.At, Cursor: m.Cursor})
			mu.Unlock()
			conn.WriteJSON(wire.Msg{
				Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440099",
				Text: "something said earlier", Cursor: "cursor-old-1", Historical: true,
				Answers: &wire.Anchor{At: m.At, Cursor: m.Cursor},
			})
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	sess.mu.Lock()
	id := sess.catchUpID
	sess.lastHandedOverCursor = "cursor-position"
	sess.knownContiguous = true
	sess.mu.Unlock()
	setCatchUpGapFromAt(id, "2026-09-10T18:00:00Z", "2026-09-10T20:00:00Z")
	before, _, _ := connstore.GetCatchUp(id)

	readReq := mcp.CallToolRequest{}
	readReq.Params.Arguments = map[string]any{"connection": testConn, "at": "2026-09-10T18:30:00Z"}
	res, err := hub.handleRead(ctx, readReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_read failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "something said earlier") {
		t.Fatalf("expected the message back, got: %s", textOf(res))
	}
	if !strings.Contains(textOf(res), "unread position is unchanged") {
		t.Fatalf("expected the result to say the position did not move, got: %s", textOf(res))
	}
	if !strings.Contains(textOf(res), "recorded as delivered") {
		t.Fatalf("expected the result to say the delivery was recorded, got: %s", textOf(res))
	}

	mu.Lock()
	sent := anchors[len(anchors)-1]
	mu.Unlock()
	if sent.At != "2026-09-10T18:30:00Z" || sent.Cursor != "" {
		t.Fatalf("expected the timestamp anchor passed through verbatim, got %+v", sent)
	}

	// Nothing may have moved: not the position, not the seen-ahead set,
	// not the recorded gap.
	after, _, _ := connstore.GetCatchUp(id)
	if after.Cursor != before.Cursor {
		t.Fatalf("expected the position untouched, %q -> %q", before.Cursor, after.Cursor)
	}
	// The one thing that MUST have changed: the delivery is on record, so
	// a later catch-up skips it instead of re-showing it.
	if len(after.Ahead) != len(before.Ahead)+1 {
		t.Fatalf("expected the delivered cursor recorded, %v -> %v", before.Ahead, after.Ahead)
	}
	found := false
	for _, c := range after.Ahead {
		if c == "cursor-old-1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected the read message's own cursor recorded as delivered, got %v", after.Ahead)
	}
	// But the wire-level receipt must NOT point at an old message: that
	// would tell the server this peer is further behind than it is.
	conn, _ := sole(t, hub).activeConn()
	if lc := conn.LastConsumedCursor(); lc == "cursor-old-1" {
		t.Fatal("expected the read NOT to move the server-side read receipt backwards")
	}
	if from, to, ok := oldestGap(id); !ok || from != "2026-09-10T18:00:00Z" || to != "2026-09-10T20:00:00Z" {
		t.Fatalf("expected the gap record untouched, got from=%q to=%q ok=%v", from, to, ok)
	}
	sess = sole(t, hub)
	sess.mu.Lock()
	pos, contiguous := sess.lastHandedOverCursor, sess.knownContiguous
	sess.mu.Unlock()
	if pos != "cursor-position" || !contiguous {
		t.Fatalf("expected in-memory position and contiguity untouched, got %q / %v", pos, contiguous)
	}
}

func TestReadRequiresExactlyOneAnchor(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := startRelayTestServer(t)
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	for _, args := range []map[string]any{
		{},
		{"at": "2026-09-10T18:30:00Z", "after": "cursor-x"},
	} {
		req := connReqFor(testConn)
		if _, ok := args["connection"]; !ok {
			args["connection"] = testConn
		}
		req.Params.Arguments = args
		res, err := hub.handleRead(ctx, req)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !res.IsError || !strings.Contains(textOf(res), "exactly one") {
			t.Fatalf("expected a refusal for args %v, got: %s", args, textOf(res))
		}
	}
}

// pinsTestFeatures is teamsTestFeatures plus pinning, for a server that
// declares it.
func pinsTestFeatures() map[string]json.RawMessage {
	f := teamsTestFeatures()
	f["pins"] = json.RawMessage("{}")
	return f
}

// startPinServer is a fake that answers the pin request/ack pairs and the
// pull, so the client half can be exercised before the real server is up.
// pinnedAtConnect is a pointer so a test can express all three states the
// wire distinguishes: nil for a server with no pinning, a pointer to an
// empty slice for pinning with nothing pinned.
func startPinServer(t *testing.T, features map[string]json.RawMessage, pinnedAtConnect *[]string, pullAnswer []string) string {
	t.Helper()
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: features, Pinned: pinnedAtConnect,
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m map[string]any
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			switch m["type"] {
			case "pin":
				conn.WriteJSON(wire.PinAck{Type: wire.TypePinAck, ExternalID: fmt.Sprint(m["externalId"]), OK: true})
			case "unpin":
				conn.WriteJSON(wire.UnpinAck{Type: wire.TypeUnpinAck, ExternalID: fmt.Sprint(m["externalId"]), OK: true})
			case "pins":
				conn.WriteJSON(wire.PinsResponse{Type: wire.TypePins, List: &pullAnswer, At: "2026-09-11T13:00:00Z"})
			}
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
}

func connectForPins(t *testing.T, link string) (*Hub, context.Context, *mcp.CallToolResult) {
	t.Helper()
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link}
	res, err := hub.handleConnect(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	t.Cleanup(func() { hub.handleDisconnect(ctx, connReqFor(testConn)) })
	return hub, ctx, res
}

func TestPinAndUnpinReportTheServersOwnAnswer(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	hub, ctx, _ := connectForPins(t, startPinServer(t, pinsTestFeatures(), &[]string{}, nil))

	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"connection": testConn, "externalId": "ext-1"}
	res, err := hub.handlePin(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("hub_pin failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "pinned ext-1") {
		t.Fatalf("expected the server's own ack reported, got: %s", textOf(res))
	}
	res, err = hub.handleUnpin(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("hub_unpin failed: err=%v result=%+v", err, res)
	}
	if !strings.Contains(textOf(res), "unpinned ext-1") {
		t.Fatalf("expected the server's own ack reported, got: %s", textOf(res))
	}
}

// A server that declares no pinning gets the request refused locally
// rather than sent into silence — the same division as every other write
// action: the feature decides whether to send, actionAcks decides whether
// to wait.
func TestPinIsRefusedWhereTheServerDeclaresNoPinning(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	hub, ctx, _ := connectForPins(t, startPinServer(t, teamsTestFeatures(), nil, nil))

	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"connection": testConn, "externalId": "ext-1"}
	for name, call := range map[string]func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error){
		"hub_pin": hub.handlePin, "hub_unpin": hub.handleUnpin, "hub_pins": hub.handlePins,
	} {
		start := time.Now()
		res, err := call(ctx, req)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", name, err)
		}
		if !res.IsError || !strings.Contains(textOf(res), "pins") {
			t.Fatalf("%s: expected a local refusal naming the missing feature, got: %s", name, textOf(res))
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("%s: expected an immediate refusal, took %v", name, elapsed)
		}
	}
}

// The pull is the repair path: it reports what the server says now, not
// what this client last heard.
func TestPinsReportsTheServersCurrentSetNotTheConnectSnapshot(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	hub, ctx, connectRes := connectForPins(t,
		startPinServer(t, pinsTestFeatures(), &[]string{"ext-old"}, []string{"ext-new-1", "ext-new-2"}))

	if !strings.Contains(textOf(connectRes), "ext-old") {
		t.Fatalf("expected the connect-time set stated, got: %s", textOf(connectRes))
	}
	if !strings.Contains(textOf(connectRes), "snapshot from connect time") {
		t.Fatalf("expected the connect line to say it is only a snapshot, got: %s", textOf(connectRes))
	}

	res, err := hub.handlePins(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("hub_pins failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "ext-new-1") || !strings.Contains(text, "ext-new-2") {
		t.Fatalf("expected the server's current set, got: %s", text)
	}
	if strings.Contains(text, "ext-old") {
		t.Fatalf("expected the stale connect-time entry NOT to be reported, got: %s", text)
	}
}

// An empty pinned set and no pinning at all are different facts, and the
// connect result must not conflate them.
func TestConnectDistinguishesNothingPinnedFromNoPinningAtAll(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	_, _, empty := connectForPins(t, startPinServer(t, pinsTestFeatures(), &[]string{}, nil))
	if !strings.Contains(textOf(empty), "Nothing is pinned") {
		t.Fatalf("expected an empty set to be stated, got: %s", textOf(empty))
	}

	_, _, unsupported := connectForPins(t, startPinServer(t, teamsTestFeatures(), nil, nil))
	if strings.Contains(textOf(unsupported), "pinned") {
		t.Fatalf("expected no pinning commentary where the server declares none, got: %s", textOf(unsupported))
	}
}

// filterTestFeatures declares the read path and which filters it can
// apply. Passing nil filters declares messageAfter as a bare marker —
// the pull path exists, no filter does — which is a different statement
// from declaring no messageAfter at all.
func filterTestFeatures(filters []string) map[string]json.RawMessage {
	f := teamsTestFeatures()
	if filters == nil {
		f["messageAfter"] = json.RawMessage("{}")
		return f
	}
	payload, _ := json.Marshal(map[string][]string{"filters": filters})
	f["messageAfter"] = payload
	return f
}

// filterServerReply is what a fake server should answer one request with.
// Deliberately expressed as "what to send back" rather than "does it
// match": these tests are about how the client reads an answer, so the
// answers have to be constructible independently of any matching logic —
// including the dishonest ones a real server would never send.
type filterServerReply struct {
	// msg, when non-empty, is returned as the message text.
	msg string
	// applied is echoed as `matching`; nil sends no matching at all,
	// which is how a server that ignored the filter answers.
	applied *wire.Filter
	// errCode, when set, answers with an error instead.
	errCode string
}

func startFilterServer(t *testing.T, features map[string]json.RawMessage,
	reply func(wire.MessageAfter) filterServerReply) (link string, sent func() []wire.MessageAfter) {
	t.Helper()
	upgrader := websocket.Upgrader{}
	var mu sync.Mutex
	var requests []wire.MessageAfter
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: features,
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			mu.Lock()
			requests = append(requests, m)
			mu.Unlock()
			anchor := wire.Anchor{At: m.At, Cursor: m.Cursor}
			rep := reply(m)
			switch {
			case rep.errCode != "":
				conn.WriteJSON(wire.Error{
					Type: wire.TypeError, Code: rep.errCode,
					Message: "refused by the test server", Retryable: false,
				})
			case rep.msg != "":
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440099",
					Text: rep.msg, Cursor: "cursor-filtered-1", Historical: true,
					Answers: &anchor, Matching: rep.applied,
				})
			default:
				conn.WriteJSON(wire.NoMoreMessages{
					Type: wire.TypeNoMoreMessages, Answers: &anchor, Matching: rep.applied,
				})
			}
		}
	}))
	t.Cleanup(srv.Close)
	link = "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	return link, func() []wire.MessageAfter {
		mu.Lock()
		defer mu.Unlock()
		return append([]wire.MessageAfter(nil), requests...)
	}
}

func connectForFilters(t *testing.T, link string) *Hub {
	t.Helper()
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	t.Cleanup(func() { hub.handleDisconnect(ctx, connReqFor(testConn)) })
	return hub
}

func readWith(t *testing.T, hub *Hub, args map[string]any) *mcp.CallToolResult {
	t.Helper()
	req := connReqFor(testConn)
	if _, ok := args["connection"]; !ok {
		args["connection"] = testConn
	}
	req.Params.Arguments = args
	res, err := hub.handleRead(context.Background(), req)
	if err != nil {
		t.Fatalf("hub_read errored: %v", err)
	}
	return res
}

// The filter has to reach the wire as a filter, not be applied locally to
// a full walk — which would fetch everything and discard most of it, the
// exact cost the filter exists to avoid.
func TestReadSendsTheFilterToTheServer(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	applied := wire.Filter{Sender: "peer-42", Query: "release"}
	link, sent := startFilterServer(t, filterTestFeatures([]string{"sender", "query"}),
		func(wire.MessageAfter) filterServerReply {
			return filterServerReply{msg: "the one that matched", applied: &applied}
		})
	hub := connectForFilters(t, link)

	res := readWith(t, hub, map[string]any{
		"at": "2026-09-10T18:30:00Z", "sender": "peer-42", "query": "release"})
	if res.IsError {
		t.Fatalf("unexpected refusal: %s", textOf(res))
	}
	reqs := sent()
	if len(reqs) != 1 {
		t.Fatalf("expected exactly one request, got %d", len(reqs))
	}
	if reqs[0].Sender != "peer-42" || reqs[0].Query != "release" {
		t.Fatalf("expected the filter on the wire, got %+v", reqs[0].Filter)
	}
	if reqs[0].At != "2026-09-10T18:30:00Z" {
		t.Fatalf("expected the anchor alongside the filter, got %+v", reqs[0].Anchor)
	}
	if !strings.Contains(textOf(res), "the one that matched") {
		t.Fatalf("expected the message back, got: %s", textOf(res))
	}
}

// The whole point of `matching`: a filtered terminator says nothing
// further MATCHES, which is not the same claim as no more messages.
// Reading the second as the first ends a walk with unread messages past
// the anchor, silently, looking exactly like success.
func TestFilteredTerminatorIsNotTheUnfilteredOne(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	applied := wire.Filter{Sender: "peer-42"}
	link, _ := startFilterServer(t, filterTestFeatures([]string{"sender", "query"}),
		func(wire.MessageAfter) filterServerReply {
			return filterServerReply{applied: &applied}
		})
	hub := connectForFilters(t, link)

	res := readWith(t, hub, map[string]any{"at": "2026-09-10T18:30:00Z", "sender": "peer-42"})
	got := textOf(res)
	if !strings.Contains(got, "Nothing FURTHER MATCHES") {
		t.Fatalf("expected the filtered terminator, got: %s", got)
	}
	if !strings.Contains(got, "not the same statement") {
		t.Fatalf("expected the distinction spelled out, got: %s", got)
	}
	if strings.Contains(got, "no message after that point") {
		t.Fatalf("expected NOT the unfiltered wording, got: %s", got)
	}
}

// And the same server, asked without a filter, must give the plain
// answer — otherwise the test above passes on wording that is always
// present and proves nothing.
func TestUnfilteredTerminatorStaysPlain(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := startFilterServer(t, filterTestFeatures([]string{"sender", "query"}),
		func(wire.MessageAfter) filterServerReply { return filterServerReply{} })
	hub := connectForFilters(t, link)

	res := readWith(t, hub, map[string]any{"at": "2026-09-10T18:30:00Z"})
	got := textOf(res)
	if !strings.Contains(got, "no message after that point") {
		t.Fatalf("expected the plain terminator, got: %s", got)
	}
	if strings.Contains(got, "MATCHES") {
		t.Fatalf("expected no filter commentary on an unfiltered read, got: %s", got)
	}
}

// A server that ignored the filter sends no `matching`. Its terminator
// then answers a question that was never asked, and must not be reported
// as "nothing from that sender".
func TestUnappliedFilterTerminatorIsNotReportedAsAnAnswer(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := startFilterServer(t, filterTestFeatures(nil),
		func(wire.MessageAfter) filterServerReply { return filterServerReply{} })
	hub := connectForFilters(t, link)

	// The gate is off for this call, so the answer's own absence of
	// `matching` is the only thing that can catch it.
	res := readWith(t, hub, map[string]any{"at": "2026-09-10T18:30:00Z", "sender": "peer-42"})
	if res.IsError {
		// A bare messageAfter marker declares no filters, so the gate
		// refuses ahead of the wire — that is the better outcome, and
		// the refusal must say why rather than just fail.
		if !strings.Contains(textOf(res), "declares no filters") {
			t.Fatalf("expected the refusal to explain itself, got: %s", textOf(res))
		}
		return
	}
	got := textOf(res)
	if !strings.Contains(got, "NOT A COMPLETE ANSWER") {
		t.Fatalf("expected the result to refuse to read as an answer, got: %s", got)
	}
}

// Per-field, because `matching` echoes what was APPLIED: a server that
// honours sender and ignores query must not read as having honoured both.
func TestPartiallyAppliedFilterNamesWhatWasNotApplied(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	applied := wire.Filter{Sender: "peer-42"}
	link, _ := startFilterServer(t, filterTestFeatures([]string{"sender", "query"}),
		func(wire.MessageAfter) filterServerReply {
			return filterServerReply{msg: "from the right sender, text unchecked", applied: &applied}
		})
	hub := connectForFilters(t, link)

	res := readWith(t, hub, map[string]any{
		"at": "2026-09-10T18:30:00Z", "sender": "peer-42", "query": "release"})
	got := textOf(res)
	if !strings.Contains(got, "did not apply the query filter") {
		t.Fatalf("expected the unapplied filter named, got: %s", got)
	}
	if strings.Contains(got, "sender and query") {
		t.Fatalf("expected sender NOT to be reported as unapplied, got: %s", got)
	}
}

// bad_filter and bad_anchor name different halves of the request, and
// retrying the wrong half fixes nothing.
func TestBadFilterSaysTheAnchorWasFine(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := startFilterServer(t, filterTestFeatures([]string{"sender", "query"}),
		func(wire.MessageAfter) filterServerReply {
			return filterServerReply{errCode: "bad_filter"}
		})
	hub := connectForFilters(t, link)

	res := readWith(t, hub, map[string]any{"at": "2026-09-10T18:30:00Z", "query": "ab"})
	got := textOf(res)
	if !res.IsError {
		t.Fatalf("expected a refusal, got: %s", got)
	}
	if !strings.Contains(got, "ANCHOR was fine") {
		t.Fatalf("expected the error to name which half was wrong, got: %s", got)
	}
}

// A filter the server declares it cannot apply is refused before it
// reaches the wire: the answer would look filtered and would not be.
func TestUndeclaredFilterIsRefusedBeforeSending(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, sent := startFilterServer(t, filterTestFeatures([]string{"sender"}),
		func(wire.MessageAfter) filterServerReply { return filterServerReply{} })
	hub := connectForFilters(t, link)

	res := readWith(t, hub, map[string]any{"at": "2026-09-10T18:30:00Z", "query": "release"})
	if !res.IsError || !strings.Contains(textOf(res), "not by \"query\"") {
		t.Fatalf("expected a local refusal naming the filter, got: %s", textOf(res))
	}
	if len(sent()) != 0 {
		t.Fatalf("expected nothing sent to the server, got %d requests", len(sent()))
	}
	// The declared one still works — the gate must narrow, not block.
	if res := readWith(t, hub, map[string]any{"at": "2026-09-10T18:30:00Z", "sender": "peer-42"}); res.IsError {
		t.Fatalf("expected the declared filter to be allowed, got: %s", textOf(res))
	}
}

func TestSingleCharacterQueryIsRefusedLocally(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, sent := startFilterServer(t, filterTestFeatures([]string{"sender", "query"}),
		func(wire.MessageAfter) filterServerReply { return filterServerReply{} })
	hub := connectForFilters(t, link)

	res := readWith(t, hub, map[string]any{"at": "2026-09-10T18:30:00Z", "query": "a"})
	if !res.IsError || !strings.Contains(textOf(res), "at least two characters") {
		t.Fatalf("expected a local refusal, got: %s", textOf(res))
	}
	if len(sent()) != 0 {
		t.Fatalf("expected nothing sent to the server, got %d requests", len(sent()))
	}
}

// A seek can happen while an earlier range is still unwalked — a
// reconnect while behind does exactly that. Each seek keeps its own range:
// replacing the record would lose the earlier one, and widening it into
// one span would make retrieval re-deliver everything read between them.
func TestEachSeekRecordsItsOwnRange(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	id := connstore.Target{Link: "wss://example.test/hub/join#secret", Project: "/p"}

	setCatchUpGapFromAt(id, "2026-09-13T14:40:17Z", "2026-09-13T15:51:22Z")
	setCatchUpGapFromCursor(id, "639249632127954000.44361", "2026-09-14T07:17:34Z")

	gaps := getCatchUpGaps(id)
	if len(gaps) != 2 {
		t.Fatalf("expected two separate ranges, got %+v", gaps)
	}
	if gaps[0].FromAt != "2026-09-13T14:40:17Z" || gaps[0].To != "2026-09-13T15:51:22Z" {
		t.Fatalf("the first range changed: %+v", gaps[0])
	}
	if gaps[1].FromCursor != "639249632127954000.44361" || gaps[1].To != "2026-09-14T07:17:34Z" {
		t.Fatalf("the second range is not its own: %+v", gaps[1])
	}
	if from, _, _ := oldestGap(id); from != "2026-09-13T14:40:17Z" {
		t.Fatalf("retrieval does not start with the oldest range: %q", from)
	}
	if d := describeGaps(gaps); !strings.Contains(d, "2 separate ranges") {
		t.Fatalf("the ranges are not reported separately: %s", d)
	}
}

// Progress on one range and finishing it leave the other range as it was,
// and the next range is what retrieval works on afterwards.
func TestFinishingOneRangeLeavesTheNext(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	id := connstore.Target{Link: "wss://example.test/hub/join#secret", Project: "/p"}

	setCatchUpGapFromAt(id, "2026-09-14T05:35:55Z", "2026-09-14T07:17:34Z")
	setCatchUpGapFromAt(id, "2026-09-14T08:00:00Z", "2026-09-14T09:30:00Z")

	g, _ := loadCatchUpGap(id)
	g.AnchorCursor = "639249632127954000.44361"
	saveCatchUpGap(id, g)
	if got, _ := loadCatchUpGap(id); got.AnchorCursor != g.AnchorCursor {
		t.Fatalf("progress on the first range was not kept: %+v", got)
	}
	if gaps := getCatchUpGaps(id); gaps[1].AnchorCursor != "" {
		t.Fatalf("progress leaked into the second range: %+v", gaps[1])
	}

	clearCatchUpGap(id, g)
	got, ok := loadCatchUpGap(id)
	if !ok || got.FromAt != "2026-09-14T08:00:00Z" || got.To != "2026-09-14T09:30:00Z" {
		t.Fatalf("expected the second range next, got %+v ok=%v", got, ok)
	}
}

// Writing off records every range as its own decision.
func TestDiscardWritesOffEveryRange(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	id := connstore.Target{Link: "wss://example.test/hub/join#secret", Project: "/p"}

	setCatchUpGapFromAt(id, "2026-09-14T05:35:55Z", "2026-09-14T07:17:34Z")
	setCatchUpGapFromAt(id, "2026-09-14T08:00:00Z", "2026-09-14T09:30:00Z")
	if got := discardCatchUpGaps(id); len(got) != 2 {
		t.Fatalf("expected both ranges written off, got %+v", got)
	}
	cs, _, _ := connstore.GetCatchUp(id)
	if len(cs.Gaps) != 0 || len(cs.Discarded) != 2 {
		t.Fatalf("expected no open ranges and two recorded write-offs, got %+v", cs)
	}
}

// A gap fully retrieved is cleared, so the next seek starts clean rather
// than resurrecting a range somebody already walked.
func TestSeekAfterAFullyRetrievedGapStartsClean(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	id := connstore.Target{Link: "wss://example.test/hub/join#secret", Project: "/p"}

	setCatchUpGapFromAt(id, "2026-09-13T14:40:17Z", "2026-09-13T15:51:22Z")
	g, _ := loadCatchUpGap(id)
	clearCatchUpGap(id, g)
	setCatchUpGapFromAt(id, "2026-09-14T05:35:55Z", "2026-09-14T07:17:34Z")

	from, to, ok := oldestGap(id)
	if !ok || from != "2026-09-14T05:35:55Z" || to != "2026-09-14T07:17:34Z" {
		t.Fatalf("expected only the new range, got from=%q to=%q ok=%v", from, to, ok)
	}
}

// End to end: a server that announces its shutdown and closes with 1001
// must read as deliberate, with wait advice — where before this was a
// bare drop indistinguishable from a dead laptop.
func TestGracefulServerRestartReadsAsDeliberateWithWaitAdvice(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	announce := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(),
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		<-announce
		conn.WriteJSON(wire.ServerStopping{Type: wire.TypeServerStopping, ReconnectAfter: 60})
		conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "restarting"))
		time.Sleep(50 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)

	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	conn, _ := sole(t, hub).activeConn()
	close(announce)
	deadline := time.Now().Add(3 * time.Second)
	for conn.Connected() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if conn.Connected() {
		t.Fatal("expected the connection to close")
	}
	if !conn.GracefulShutdown() {
		t.Fatal("expected a 1001 close to read as deliberate")
	}
	text := disconnectedText(conn)
	if !strings.Contains(text, "ON PURPOSE") {
		t.Fatalf("expected the disconnect to say it was deliberate, got: %s", text)
	}
	if !strings.Contains(text, "wait roughly") {
		t.Fatalf("expected wait advice, got: %s", text)
	}
	if d := conn.SuggestedReconnectDelay(); d < 60*time.Second {
		t.Fatalf("expected the advice to respect the server's floor, got %s", d)
	}
}

// And an ordinary drop must stay exactly as ambiguous as it was: silence
// about deliberateness, not a claim that nothing happened.
func TestUnannouncedDropSaysNothingAboutIntent(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	drop := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(),
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		<-drop
		conn.NetConn().Close() // no close frame at all, as a killed process leaves
	}))
	t.Cleanup(srv.Close)

	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	conn, _ := sole(t, hub).activeConn()
	close(drop)
	deadline := time.Now().Add(3 * time.Second)
	for conn.Connected() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if conn.GracefulShutdown() {
		t.Fatal("expected an unannounced drop NOT to read as deliberate")
	}
	if text := disconnectedText(conn); strings.Contains(text, "ON PURPOSE") {
		t.Fatalf("expected no claim about intent for a bare drop, got: %s", text)
	}
}

// The case the two-signal design exists for: a graceful close whose
// announcement never arrived. This is what a busy or truncated reader
// sees, and it must still read as deliberate — just without an estimate.
func TestGracefulCloseWithoutAnAnnouncementStillReadsAsDeliberate(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	stop := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(),
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		<-stop
		// 1001, no serverStopping frame — the announcement was lost.
		conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "restarting"))
		time.Sleep(50 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)

	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	conn, _ := sole(t, hub).activeConn()
	close(stop)
	deadline := time.Now().Add(3 * time.Second)
	for conn.Connected() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !conn.GracefulShutdown() {
		t.Fatal("expected 1001 alone to read as deliberate, with no frame received")
	}
	text := disconnectedText(conn)
	if !strings.Contains(text, "ON PURPOSE") {
		t.Fatalf("expected the disconnect to say it was deliberate, got: %s", text)
	}
	if !strings.Contains(text, "no estimate") {
		t.Fatalf("expected it to say no estimate was given, got: %s", text)
	}
}

// restartOnceServer accepts a connection, closes the first one the way
// the caller asked, and serves the second normally — a server restart,
// as a client experiences it.
func restartOnceServer(t *testing.T, graceful bool, announce int) (link string, joins func() int) {
	t.Helper()
	upgrader := websocket.Upgrader{}
	var mu sync.Mutex
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		mu.Lock()
		n++
		first := n == 1
		mu.Unlock()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(),
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		if !first {
			// Stay up so the reconnect has something to hold.
			time.Sleep(2 * time.Second)
			conn.Close()
			return
		}
		if graceful {
			// Give the client time to finish connect and register its
			// activity callback, so the restart goes through the ORDINARY
			// disconnect path rather than the rare die-during-setup one.
			// Without this the teardown never runs at all and a test
			// asserting the waiter survived would pass for the wrong
			// reason.
			time.Sleep(300 * time.Millisecond)
			if announce > 0 {
				conn.WriteJSON(wire.ServerStopping{Type: wire.TypeServerStopping, ReconnectAfter: announce})
			}
			conn.WriteMessage(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseGoingAway, "restarting"))
			time.Sleep(30 * time.Millisecond)
			conn.Close()
			return
		}
		conn.NetConn().Close()
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret",
		func() int { mu.Lock(); defer mu.Unlock(); return n }
}

func waitFor(t *testing.T, what string, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

// An announced restart is the one case where coming back needs no
// decision: the server said it meant to go and said roughly when it
// would return.
func TestAnnouncedRestartReconnectsAutomaticallyAndSaysSo(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, joins := restartOnceServer(t, true, 1)
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	if !waitFor(t, "reconnect", func() bool { return joins() >= 2 }) {
		t.Fatal("expected the client to reconnect on its own after an announced restart")
	}
	// Waits for the reconnect note itself, not for any note: the "is
	// DOWN" notice is queued first and legitimately so, and the two
	// accumulate into one pending report. Sampling on "something is
	// pending" reads the first half of a report that is still being
	// written.
	if !waitFor(t, "note", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return strings.Contains(hub.autoReconnect, "RECONNECTED AUTOMATICALLY")
	}) {
		t.Fatal("expected a pending report about the automatic reconnect")
	}
	note := hub.takeAutoReconnectNote()
	if !strings.Contains(note, "RECONNECTED AUTOMATICALLY") {
		t.Fatalf("expected the report to say what happened, got: %s", note)
	}
	if !strings.Contains(note, "hub_catch_up") {
		t.Fatalf("expected the report to say to catch up, got: %s", note)
	}
	if note2 := hub.takeAutoReconnectNote(); note2 != "" {
		t.Fatalf("expected the report to be delivered exactly once, got it twice: %s", note2)
	}
}

// A bare drop says nothing about intent — and every one of the things it
// could be comes back. So it IS retried, and the reader is told at once
// rather than discovering it later from a tool call that says the
// connection's name no longer exists.
func TestUnannouncedDropReconnectsAndSaysSo(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, joins := restartOnceServer(t, false, 0)
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	// Told about the drop itself, before any attempt has run.
	if !waitFor(t, "the drop to be reported", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return strings.Contains(hub.autoReconnect, "is DOWN")
	}) {
		t.Fatal("expected the drop to be reported to the reader")
	}

	if !waitFor(t, "a reconnect attempt", func() bool { return joins() > 1 }) {
		t.Fatalf("expected the ambiguous drop to be retried, got %d joins", joins())
	}
}

// Leaving on purpose ends the permission to come back — a restart
// arriving moments later must not drag the caller back in.
func TestExplicitDisconnectStopsAutomaticReconnect(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := restartOnceServer(t, true, 1)
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	// Held before disconnecting: giving up a connection releases its name,
	// so there is nothing left to look up afterwards — which is the point,
	// since that name is immediately reusable.
	sess := sole(t, hub)
	hub.handleDisconnect(ctx, connReqFor(testConn))

	sess.mu.Lock()
	l, n := sess.redialLink, sess.redialName
	sess.mu.Unlock()
	if l != "" || n != "" {
		t.Fatalf("expected disconnect to clear the redial permission, got link=%q name=%q", l, n)
	}
}

// The point of holding the wait socket: a planned restart used to restore
// the connection and destroy the only channel that would have reported
// anything. The session came back connected and blind, with nothing
// arriving to prompt anyone to look.
func TestAnnouncedRestartKeepsTheFollowerAlive(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, joins := restartOnceServer(t, true, 1)
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	sess.mu.Lock()
	before := hub.currentWaiter()
	sess.mu.Unlock()
	if before == nil {
		t.Fatal("expected a waiter after connect")
	}
	beforePath := before.WaitFollowCommand()

	if !waitFor(t, "reconnect", func() bool { return joins() >= 2 }) {
		t.Fatal("expected an automatic reconnect")
	}
	if !waitFor(t, "note", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return hub.autoReconnect != ""
	}) {
		t.Fatal("expected a reconnect report")
	}

	sess = sole(t, hub)
	sess.mu.Lock()
	after := hub.currentWaiter()
	sess.mu.Unlock()
	if after != before {
		t.Fatal("expected the SAME waiter to survive the restart, not a replacement")
	}
	if after.WaitFollowCommand() != beforePath {
		t.Fatalf("expected the socket path to be unchanged so a live follower keeps working:\n%s\n%s",
			beforePath, after.WaitFollowCommand())
	}
	// Nothing is actually following in this test, so the truthful report
	// is that the CHANNEL survived — which is the fact that matters: it
	// carries every connection, so nobody should be starting a second.
	//
	// Waited for rather than taken: the drop is reported when it happens
	// and the return when it happens, so the first note to appear is the
	// "is DOWN" one, which is a different statement true at a different
	// time.
	if !waitFor(t, "the reconnect report", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return strings.Contains(hub.autoReconnect, "channel survived the outage")
	}) {
		t.Fatal("expected a report saying the channel survived")
	}
	note := hub.takeAutoReconnectNote()
	if !strings.Contains(note, "channel survived the outage") {
		t.Fatalf("expected the report to say the channel survived, got: %s", note)
	}
}

// An ambiguous drop is not a planned restart, but it is not an ending
// either: nothing said the connection was coming back, and nothing said
// it was not, so this client tries — the standing rule is that only a
// permanent refusal stops the retrying. The name is therefore HELD while
// that runs (a name released mid-reconnect is a name a manual dial could
// take from under it), and the channel stays either way, because it
// carries the other connections.
//
// This test previously asserted the opposite, and passed for a bad
// reason: redialLink was recorded after the drop callback was
// registered, so a drop in that window answered "not coming back" about
// a connection that was, released the name, and satisfied the
// assertion. Fixing that window is what exposed the expectation.
func TestUnannouncedDropKeepsTheNameWhileItComesBack(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := restartOnceServer(t, false, 0)
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	// The teardown runs on its own goroutine, so it lands without waiting
	// for a tool call. What it must NOT do is release the name: a
	// reconnect is in flight under it.
	if !waitFor(t, "reconnect pending", func() bool {
		hub.mu.Lock()
		sess := hub.sessions[testConn]
		hub.mu.Unlock()
		if sess == nil {
			return false
		}
		sess.mu.Lock()
		defer sess.mu.Unlock()
		return sess.reconnecting
	}) {
		t.Fatal("expected the dropped connection to be reconnecting under its own name")
	}
	hub.mu.Lock()
	held := len(hub.sessions)
	hub.mu.Unlock()
	if held != 1 {
		t.Fatalf("expected the name to be held while the reconnect runs, got %d session(s)", held)
	}
	w := hub.currentWaiter()
	if w == nil {
		t.Fatal("expected the wait channel to survive one connection dropping")
	}
}

// "not connected" is the same sentence for a hub coming back in forty
// seconds and one that is never coming back, and those call for opposite
// decisions. During a planned reconnect it must say which.
func TestNotConnectedNamesAPendingReconnect(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	hub := NewHub()
	sess, err := hub.open(testConn)
	if err != nil {
		t.Fatalf("opening a session: %v", err)
	}

	// Nothing pending: the plain answer, unchanged.
	if got := textOf(sess.notConnected()); got != "not connected" {
		t.Fatalf("expected the plain answer with nothing pending, got: %s", got)
	}

	sess.mu.Lock()
	sess.reconnecting = true
	sess.reconnectAt = time.Now().Add(40 * time.Second)
	sess.mu.Unlock()

	got := textOf(sess.notConnected())
	if !strings.HasPrefix(got, "WAIT: RECONNECTING") {
		t.Fatalf("expected the instruction to lead, got: %s", got)
	}
	if !strings.Contains(got, "reconnect by itself") {
		t.Fatalf("expected it to say a reconnect is coming, got: %s", got)
	}
	if !strings.Contains(got, "NOT happened") {
		t.Fatalf("expected it to say nothing was queued, got: %s", got)
	}
	if !strings.Contains(got, "races the automatic one") {
		t.Fatalf("expected it to warn against reconnecting by hand, got: %s", got)
	}
	// With nothing following, waiting for a notification would be waiting
	// for something nobody will send.
	if !strings.Contains(got, "will NOT be told") {
		t.Fatalf("expected it to say no notification is coming, got: %s", got)
	}
}

// With a follower held across the outage, the reconnect announces itself
// — so the caller should be told to wait for that rather than to poll.
func TestNotConnectedSaysANotificationIsComingWhenSomethingIsFollowing(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := restartOnceServer(t, true, 1)
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	w := hub.currentWaiter()
	c, err := net.Dial("unix", strings.Fields(w.WaitFollowCommand())[3])
	if err != nil {
		t.Skipf("could not dial the wait socket: %v", err)
	}
	defer c.Close()
	if _, err := c.Write([]byte{0x01}); err != nil {
		t.Fatalf("write mode: %v", err)
	}
	if !waitFor(t, "following", func() bool { return w.Following() }) {
		t.Fatal("expected the follower to register")
	}
	if !waitFor(t, "pending", func() bool {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		return sess.reconnecting
	}) {
		t.Fatal("expected a reconnect to be pending")
	}

	got := textOf(sess.notConnected())
	if !strings.Contains(got, "you will be notified") {
		t.Fatalf("expected it to say a notification is coming, got: %s", got)
	}
	if strings.Contains(got, "will NOT be told") {
		t.Fatalf("expected it NOT to say the opposite, got: %s", got)
	}
}

// The held follower is the reason this matters: it survives, so the
// channel looks unchanged, and a quiet channel then means either nothing
// happened or everything that happened is unretrieved. The follower
// cannot tell those apart and will never deliver the second.
func TestReconnectTellsTheSurvivingFollowerToCatchUp(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, joins := restartOnceServer(t, true, 1)
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	w := hub.currentWaiter()

	// Follow the socket the way the CLI does.
	c, err := net.Dial("unix", strings.TrimSuffix(strings.Fields(w.WaitFollowCommand())[3], ""))
	if err != nil {
		t.Skipf("could not dial the wait socket directly: %v", err)
	}
	defer c.Close()
	if _, err := c.Write([]byte{0x01}); err != nil {
		t.Fatalf("write mode: %v", err)
	}

	if !waitFor(t, "reconnect", func() bool { return joins() >= 2 }) {
		t.Fatal("expected an automatic reconnect")
	}

	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 4096)
	var seen string
	for {
		n, err := c.Read(buf)
		if n > 0 {
			seen += string(buf[:n])
		}
		if err != nil || strings.Contains(seen, "hub_catch_up") {
			break
		}
	}
	if !strings.Contains(seen, "restarting on purpose") {
		t.Fatalf("expected the follower to be told it was being held, got: %q", seen)
	}
	if !strings.Contains(seen, "hub_catch_up") {
		t.Fatalf("expected the follower to be told to catch up after the reconnect, got: %q", seen)
	}
	if !strings.Contains(seen, "does not mean nothing was missed") {
		t.Fatalf("expected silence to be disambiguated explicitly, got: %q", seen)
	}
}

// Connecting while a reconnect is in flight TAKES OVER rather than being
// refused. Every drop is retried now, so a refusal would make the
// ordinary case — a reader that noticed and dialled — wait out a backoff
// for an attempt doing exactly what it just asked for. What the loop was
// holding belongs to the session rather than to the loop, so ending it
// strands nothing, and the follower kept across the gap stays held.
func TestConnectDuringAReconnectTakesOver(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := restartOnceServer(t, true, 30) // long estimate: still pending when we ask
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	if !waitFor(t, "pending", func() bool {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		return sess.conn == nil && sess.reconnecting
	}) {
		t.Fatal("expected a pending reconnect with no connection")
	}

	res, err := hub.handleConnect(ctx, req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.IsError {
		t.Fatalf("expected the manual connect to take over, got: %s", textOf(res))
	}
	// The held waiter must still be held — taking over must not disturb it.
	if w := hub.currentWaiter(); w == nil {
		t.Fatal("expected the follower held across the gap to survive the takeover")
	}
	// And the loop it replaced must not still be counting down, or the
	// next tool call reports a reconnect that nothing is performing.
	s2 := sole(t, hub)
	s2.mu.Lock()
	pending := s2.reconnecting
	s2.mu.Unlock()
	if pending {
		t.Fatal("expected the superseded reconnect loop to stop claiming to be in flight")
	}
}

// Asking to disconnect while a reconnect is pending must release the
// follower held for it — nothing else ever will.
func TestDisconnectDuringAHeldReconnectReleasesTheFollower(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, _ := restartOnceServer(t, true, 30)
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	sess := sole(t, hub)
	if !waitFor(t, "hold", func() bool {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		return sess.conn == nil && hub.currentWaiter() != nil
	}) {
		t.Fatal("expected a held waiter with no connection")
	}

	res, err := hub.handleDisconnect(ctx, connReqFor(testConn))
	if err != nil {
		t.Fatalf("disconnect errored: %v", err)
	}
	// The pending reconnect is cancelled and the connection leaves the
	// channel by name. The channel itself stays open: it carries the
	// other connections, and a reader released here could not be
	// reattached by the next connect.
	if !strings.Contains(textOf(res), "cancelled") {
		t.Fatalf("expected it to say the pending reconnect was cancelled, got: %s", textOf(res))
	}
	w := hub.currentWaiter()
	if w == nil {
		t.Fatal("expected the channel to outlive one connection being given up")
	}
	if attached := w.Attached(); len(attached) != 0 {
		t.Fatalf("expected the connection to have left the channel, still attached: %v", attached)
	}
}

// A server slower to return than it predicted is ordinary, not
// exceptional. One failed attempt must not leave the session down
// indefinitely with a follower held open for a reconnect nobody is still
// attempting — so it retries, and says so every time.
func TestFailedReconnectRetriesAndSaysHowToStop(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	var mu sync.Mutex
	joins := 0
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		joins++
		first := joins == 1
		mu.Unlock()
		if !first {
			// Refuse every reconnect, so the loop has to keep trying.
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		raw, _ := json.Marshal(wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(),
		})
		conn.WriteMessage(websocket.TextMessage, raw)
		time.Sleep(300 * time.Millisecond)
		conn.WriteJSON(wire.ServerStopping{Type: wire.TypeServerStopping, ReconnectAfter: 1})
		conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "restarting"))
		time.Sleep(30 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)

	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	// At least two attempts means it did not stop at the first failure.
	if !waitFor(t, "retries", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return joins >= 3
	}) {
		mu.Lock()
		n := joins
		mu.Unlock()
		t.Fatalf("expected repeated attempts, saw %d connections", n)
	}

	note := hub.takeAutoReconnectNote()
	if !strings.Contains(note, "FAILED") {
		t.Fatalf("expected a failure report, got: %s", note)
	}
	if !strings.Contains(note, "Another attempt follows") {
		t.Fatalf("expected it to say another attempt is coming, got: %s", note)
	}
	if !strings.Contains(note, "hub_disconnect") {
		t.Fatalf("expected it to name the way out, got: %s", note)
	}

	// And the follower is still held, since it is still coming back.
	sess := sole(t, hub)
	sess.mu.Lock()
	w, pending := hub.currentWaiter(), sess.reconnecting
	sess.mu.Unlock()
	if w == nil || !pending {
		t.Fatalf("expected the hold and the pending flag to persist across failures (waiter=%v pending=%v)", w != nil, pending)
	}
}

// Disconnecting during the retry loop stops it — the loop must not
// outlive a caller's decision to leave.
func TestDisconnectStopsTheRetryLoop(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	var mu sync.Mutex
	joins := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		joins++
		first := joins == 1
		mu.Unlock()
		if !first {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		raw, _ := json.Marshal(wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(),
		})
		conn.WriteMessage(websocket.TextMessage, raw)
		time.Sleep(300 * time.Millisecond)
		conn.WriteJSON(wire.ServerStopping{Type: wire.TypeServerStopping, ReconnectAfter: 1})
		conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "restarting"))
		time.Sleep(30 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)

	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	if !waitFor(t, "retrying", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return joins >= 2
	}) {
		t.Fatal("expected the retry loop to start")
	}

	// Held before disconnecting, which releases the name.
	sess := sole(t, hub)
	hub.handleDisconnect(ctx, connReqFor(testConn))
	mu.Lock()
	at := joins
	mu.Unlock()
	time.Sleep(2500 * time.Millisecond)
	mu.Lock()
	after := joins
	mu.Unlock()
	if after > at+1 {
		t.Fatalf("expected the loop to stop after disconnect, attempts went %d -> %d", at, after)
	}
	sess.mu.Lock()
	pending := sess.reconnecting
	sess.mu.Unlock()
	if pending {
		t.Fatal("expected the pending flag cleared after disconnect")
	}
}

// A newly minted peer is told nothing about how far behind it is — the
// server keeps that count per PEER ID — while this client's own cursor is
// keyed by link+project and outlives the peer-id change. The seek could
// therefore never fire, and a day-old cursor was walked one message per
// call with nothing saying how far there was to go. Asking the server to
// measure FROM the stored cursor is what makes the decision possible: the
// count comes back computed server-side from a position the client named,
// so no opaque cursor is ever compared to another.
func TestCatchUpMeasuresFromItsOwnCursorWhenTheServerStatedNoBacklog(t *testing.T) {
	var measuredFrom string
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion,
			Features:      map[string]json.RawMessage{"ackReplies": json.RawMessage("true")},
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var m map[string]any
			if json.Unmarshal(data, &m) != nil {
				continue
			}
			if m["type"] == "ack" {
				measuredFrom, _ = m["ackCursor"].(string)
				conn.WriteJSON(wire.Ack{Type: wire.TypeAck, AckCursor: measuredFrom,
					OK: wire.OK(true), Behind: wire.BehindCount(500)})
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#measured-backlog"

	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	// The position this client reached under a PREVIOUS peer id. Set in
	// memory as well as on disk: connect loads the persisted value once,
	// and this test is about what happens on the call AFTER that.
	sess := sole(t, hub)
	sess.mu.Lock()
	id := sess.catchUpID
	sess.lastHandedOverCursor = "cursor-from-yesterday"
	sess.mu.Unlock()
	setCatchUpCursor(id, "cursor-from-yesterday")

	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil {
		t.Fatalf("hub_catch_up failed: %v", err)
	}
	text := textOf(res)

	if measuredFrom != "cursor-from-yesterday" {
		t.Fatalf("the client never asked the server to measure from its stored cursor "+
			"(it asked from %q)", measuredFrom)
	}
	if !strings.Contains(text, "up to 500 message(s) remain") {
		t.Errorf("the measured backlog was not reported to the reader:\n%s", text)
	}
	if !strings.Contains(text, "gap: true") {
		t.Errorf("a seek happened without saying how to retrieve what it skipped:\n%s", text)
	}
}

// The decision belongs in the RESULT, not only in a log. On 2026-09-16
// three records could have carried what a catch-up did: the server's
// journal had rotated, this client's state file held the position but
// never the decision, and the only artefact that survived was a model's
// transcript — which could still quote what catch_up returned eight hours
// later. A line in the result is in that transcript by construction.
func TestCatchUpResultStatesWhereItStartedAndWhatItDecided(t *testing.T) {
	link := startRelayTestServerWithJoined(t, wire.Joined{
		Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
		ServerVersion: wire.ProtocolVersion,
	})
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil {
		t.Fatalf("hub_catch_up failed: %v", err)
	}
	text := textOf(res)
	for _, want := range []string{"catch-up starting from", "no stored position", "Decision:"} {
		if !strings.Contains(text, want) {
			t.Errorf("the result does not state %q — the decision is unreconstructable:\n%s",
				want, text)
		}
	}
	// The link carries its credential in the fragment and must never be
	// echoed; the cursor is a position and must be, in full.
	if strings.Contains(text, "the-link-secret") {
		t.Errorf("the result echoed the link secret:\n%s", text)
	}
}

// The seek prose must describe what happened rather than what usually
// happens. This branch fires whenever the MEASURED count is large, which
// includes the case where the server also stated one — and claiming "the
// server reported nothing" there contradicts the header printed directly
// above it. Found live by chat-relay, 2026-09-16: header said "reported
// 33 behind, measured 35", prose said the server had said nothing and the
// peer id was new, when the connect had resumed a prior identity.
func TestASeekDoesNotClaimSilenceFromAServerThatSpoke(t *testing.T) {
	var measuredFrom string
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{
			Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion,
			Behind:        wire.BehindCount(333),
			BehindSince:   "2026-09-15T09:00:00Z",
			Features:      map[string]json.RawMessage{"ackReplies": json.RawMessage("true")},
		}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var m map[string]any
			if json.Unmarshal(data, &m) != nil {
				continue
			}
			if m["type"] == "ack" {
				measuredFrom, _ = m["ackCursor"].(string)
				conn.WriteJSON(wire.Ack{Type: wire.TypeAck, AckCursor: measuredFrom,
					OK: wire.OK(true), Behind: wire.BehindCount(335)})
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#spoke-and-measured"

	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	sess := sole(t, hub)
	sess.mu.Lock()
	sess.lastHandedOverCursor = "cursor-from-yesterday"
	sess.mu.Unlock()

	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil {
		t.Fatalf("hub_catch_up failed: %v", err)
	}
	text := textOf(res)

	if strings.Contains(text, "reported nothing") {
		t.Errorf("the prose claims silence from a server that reported 333:\n%s", text)
	}
	if !strings.Contains(text, "up to 333 message(s) behind") || !strings.Contains(text, "up to 335 message(s)") {
		t.Errorf("the prose does not state both counts and which position each is from:\n%s", text)
	}
}

// A message read out of history carries its attachment exactly as a
// delivered one does. hub_read used to render only the text: the
// attachment was never fetched and nothing said so, so the message looked
// complete and simply was not — a silent absence, which is worse than the
// timeout it sat next to, because there is nothing to retry and no reason
// to suspect anything is missing.
func TestReadResolvesAnAttachmentOnTheMessageItReturns(t *testing.T) {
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
		var m wire.MessageAfter
		if err := conn.ReadJSON(&m); err != nil {
			return
		}
		conn.WriteJSON(wire.Msg{
			Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
			Text: "review attached", TS: "ts1", Historical: true, Cursor: "cursor-2",
			ExternalID: "ext-1", Answers: &wire.Anchor{Cursor: "cursor-1"},
			Attachments: []wire.Attachment{{Token: "att-16510", ContentType: "text/markdown",
				Name: "review.md", Kind: "file"}},
		})
		var req wire.AttachmentRequest
		if err := conn.ReadJSON(&req); err != nil {
			return
		}
		conn.WriteJSON(wire.AttachmentData{
			Type: wire.TypeAttachmentData, Token: req.Token, Name: "review.md",
			ContentType:  "text/markdown",
			ContentBytes: base64.StdEncoding.EncodeToString([]byte("# findings")),
		})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	readReq := mcp.CallToolRequest{}
	readReq.Params.Arguments = map[string]any{"connection": testConn, "after": "cursor-1"}
	res, err := hub.handleRead(ctx, readReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_read failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "review attached") {
		t.Fatalf("expected the message text, got: %s", text)
	}
	if !strings.Contains(text, "saved to ") {
		t.Fatalf("expected the read to fetch and save the attachment, got: %s", text)
	}
}

// A gap recorded from this client's own stored position starts at a
// CURSOR, not a timestamp. Sending that cursor as `at` gets it rejected
// as a bad anchor, which makes the one advertised recovery path for
// skipped history fail outright — seen live against chat-relay, and the
// range stays unreachable however many times it is retried.
func TestAGapThatStartsAtACursorIsRetrievedByCursor(t *testing.T) {
	upgrader := websocket.Upgrader{}
	gotAnchor := make(chan wire.Anchor, 4)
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
			gotAnchor <- wire.Anchor{At: m.At, Cursor: m.Cursor}
			// A server that validates anchors refuses a cursor sent as a
			// timestamp, which is exactly what produced bad_anchor live.
			if m.At != "" && !strings.Contains(m.At, "T") {
				conn.WriteJSON(wire.Error{Type: wire.TypeError, Code: "bad_anchor",
					Message: "at is not a timestamp"})
				continue
			}
			conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	id := targetForLink(ctx, link)
	// Recorded the way the seek branch records it: the start is this
	// client's own stored cursor, the end is the seek's landing time.
	resetCatchUpGaps(id)
	setCatchUpGapFromCursor(id, "639251841733942000.45797", "2026-09-16T19:40:00Z")

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	gapReq := mcp.CallToolRequest{}
	gapReq.Params.Arguments = map[string]any{"connection": testConn, "gap": true}
	res, err := hub.handleCatchUp(ctx, gapReq)
	if err != nil {
		t.Fatalf("hub_catch_up(gap: true) failed: %v", err)
	}
	if res.IsError {
		t.Fatalf("gap retrieval was refused: %s", textOf(res))
	}

	select {
	case a := <-gotAnchor:
		if a.Cursor != "639251841733942000.45797" {
			t.Fatalf("expected the gap to be walked by cursor, got anchor %+v", a)
		}
		if a.At != "" {
			t.Fatalf("expected no timestamp anchor alongside the cursor, got %+v", a)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the server never received a gap-retrieval request")
	}
}

// hub_catch_up used to guard the session's reading position with the
// HUB's map lock while every other path guarded it with the session's
// own. Two mutexes are not mutual exclusion: a catch-up running beside a
// confirm raced on the position and on the dedup map, which can also
// panic outright. Run under -race, this is the regression guard; run
// without, it still exercises both paths concurrently.
func TestCatchUpAndConfirmDoNotRaceOnTheReadingPosition(t *testing.T) {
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
		for i := 0; ; i++ {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			conn.WriteJSON(wire.Msg{
				Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
				Text: fmt.Sprintf("message %d", i), TS: "2026-09-16T20:00:00Z", Historical: true,
				Cursor: fmt.Sprintf("cursor-%d", i), ExternalID: fmt.Sprintf("ext-%d", i),
				Answers: &wire.Anchor{At: m.At, Cursor: m.Cursor},
			})
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hub.handleCatchUp(ctx, connReqFor(testConn))
		}()
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			confirmReq := mcp.CallToolRequest{}
			confirmReq.Params.Arguments = map[string]any{
				"connection": testConn, "cursor": fmt.Sprintf("cursor-%d", n)}
			hub.handleConfirmReceived(ctx, confirmReq)
		}(i)
	}
	wg.Wait()
}

// The read loop calls its activity callback SYNCHRONOUSLY, and that
// callback fetches reference attachments and waits for the reply — which
// the same read loop has to consume. If the loop cannot proceed until the
// callback returns, the reply can never arrive and every pushed
// attachment fails, deadline or no deadline. This is the claim under
// test: a server that answers an attachment request instantly must
// produce a saved file on the PUSH path.
func TestAPushedAttachmentIsFetchedWhileTheReaderIsInItsCallback(t *testing.T) {
	inPushMode(t)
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
		conn.WriteJSON(wire.Msg{
			Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "look",
			TS: "ts1", Cursor: "cursor-1", ExternalID: "ext-1",
			Attachments: []wire.Attachment{{Token: "att-1", ContentType: "text/markdown",
				Name: "note.md", Kind: "file"}},
		})
		for {
			var req wire.AttachmentRequest
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			if req.Type != wire.TypeAttachment {
				continue
			}
			conn.WriteJSON(wire.AttachmentData{
				Type: wire.TypeAttachmentData, Token: req.Token, Name: "note.md",
				ContentType:  "text/markdown",
				ContentBytes: base64.StdEncoding.EncodeToString([]byte("the bytes")),
			})
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	// The push itself goes nowhere in a test (no harness socket), but the
	// attachment fetch that precedes it is the thing under test: it either
	// resolves or it deadlocks against its own reader.
	sess := sole(t, hub)
	conn, _ := sess.activeConn()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		ev, ok, err := conn.RequestAttachment("att-1", nil)
		if err == nil && ok && ev.AttachmentContentBytes != "" {
			return // fetched while the read loop was live
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("the attachment was never fetched — the request and its reply cannot both use the read loop")
}

// The one case that must NOT be retried: the server saying reconnecting
// cannot work. A deleted conversation answers the same way for ever, so
// trying again is noise — and the reader needs to be told once, plainly,
// rather than watching attempts fail.
func TestAPermanentRefusalEndsTheConnectionInsteadOfRetrying(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	var joins int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		atomic.AddInt32(&joins, 1)
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		// What chat-relay sends for a conversation that has been deleted:
		// an error it marks NOT retryable, then the socket goes.
		conn.WriteJSON(wire.Error{Type: wire.TypeError, Code: "conversation_unavailable",
			Message: "this conversation has been deleted", Retryable: false})
		time.Sleep(50 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "name": "t"}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	if !waitFor(t, "the refusal to be reported", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return strings.Contains(hub.autoReconnect, "will NOT be reconnected")
	}) {
		t.Fatal("expected the permanent refusal to be reported to the reader")
	}
	before := atomic.LoadInt32(&joins)
	time.Sleep(1500 * time.Millisecond)
	if got := atomic.LoadInt32(&joins); got != before {
		t.Fatalf("expected no retry after a permanent refusal, got %d more join(s)", got-before)
	}
}

// Reading a span of history one message per call costs a round trip per
// message — fifteen minutes of a busy conversation is a dozen calls for
// an answer that fits in one. A limit is safe HERE because the call moves
// no position: nothing can be skipped by two messages arriving together,
// which is the reason hub_catch_up has no such option.
func TestReadReturnsUpToTheLimitInOneCall(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	var asked int32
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
			n := atomic.AddInt32(&asked, 1)
			if n > 3 {
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
				continue
			}
			conn.WriteJSON(wire.Msg{
				Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
				Text: fmt.Sprintf("message %d", n), TS: "ts", Historical: true,
				Cursor: fmt.Sprintf("cursor-%d", n), ExternalID: fmt.Sprintf("ext-%d", n),
				Answers: &wire.Anchor{At: m.At, Cursor: m.Cursor},
			})
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	readReq := mcp.CallToolRequest{}
	readReq.Params.Arguments = map[string]any{"connection": testConn, "at": "2026-09-17T21:00:00Z", "limit": 5}
	res, err := hub.handleRead(ctx, readReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_read failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	for _, want := range []string{"message 1", "message 2", "message 3"} {
		if !strings.Contains(text, want) {
			t.Errorf("expected %q in one batched read, got: %s", want, text)
		}
	}
	// Ran out before the limit, and says so rather than leaving a reader
	// to wonder whether more was withheld.
	if !strings.Contains(text, "everything there was") {
		t.Errorf("expected the short walk to say it reached the end: %s", text)
	}
	// The default is still one: a caller that asks for nothing gets the
	// old behaviour.
	atomic.StoreInt32(&asked, 0)
	readReq.Params.Arguments = map[string]any{"connection": testConn, "at": "2026-09-17T21:00:00Z"}
	res, err = hub.handleRead(ctx, readReq)
	if err != nil || res.IsError {
		t.Fatalf("second hub_read failed: err=%v result=%+v", err, res)
	}
	if strings.Contains(textOf(res), "message 2") {
		t.Errorf("an unasked-for limit returned more than one message: %s", textOf(res))
	}
}

// Count alone does not bound a read: twenty ordinary lines are cheap and
// twenty large ones are not, and which limit matters is not knowable from
// this side. The walk stops on bytes too, and says which limit stopped it
// so a reader knows whether more is waiting.
func TestReadStopsOnSizeAndSaysSo(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	big := strings.Repeat("x", 40*1024)
	upgrader := websocket.Upgrader{}
	var asked int32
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
			n := atomic.AddInt32(&asked, 1)
			conn.WriteJSON(wire.Msg{
				Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
				Text: big, TS: "ts", Historical: true,
				Cursor: fmt.Sprintf("cursor-%d", n), ExternalID: fmt.Sprintf("ext-%d", n),
				Answers: &wire.Anchor{At: m.At, Cursor: m.Cursor},
			})
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	readReq := mcp.CallToolRequest{}
	readReq.Params.Arguments = map[string]any{
		"connection": testConn, "at": "2026-09-17T21:00:00Z", "limit": 20, "maxKB": 100}
	res, err := hub.handleRead(ctx, readReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_read failed: err=%v result=%+v", err, res)
	}
	if got := atomic.LoadInt32(&asked); got > 4 {
		t.Errorf("expected the size cap to stop the walk early, but it asked %d times", got)
	}
	text := textOf(res)
	if !strings.Contains(text, "KB rather than at the message count") {
		t.Errorf("expected the answer to say which limit stopped it: %s", text[max(0, len(text)-400):])
	}
}

// TestAGapIsRetrievedInABatchWhenALimitIsGiven covers the complaint from
// the owner's own session, 2026-09-19: draining a 33-message gap cost 33
// round trips because hub_catch_up(gap: true) returned exactly one
// message per call and ignored `limit` even when one was passed. One
// call, one limit, the whole gap.
func TestAGapIsRetrievedInABatchWhenALimitIsGiven(t *testing.T) {
	upgrader := websocket.Upgrader{}
	var reqLog []wire.MessageAfter
	var reqMu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			reqMu.Lock()
			reqLog = append(reqLog, m)
			reqMu.Unlock()
			switch {
			case m.At == "2026-09-01T09:00:00Z":
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "gap one", TS: "2026-09-01T09:05:00Z",
					Historical: true, Cursor: "batch-gap-1", ExternalID: "ext-batch-1",
					Answers: &wire.Anchor{At: "2026-09-01T09:00:00Z"},
				})
			case m.Cursor == "batch-gap-1":
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "gap two", TS: "2026-09-01T09:06:00Z",
					Historical: true, Cursor: "batch-gap-2", ExternalID: "ext-batch-2",
					Answers: &wire.Anchor{Cursor: "batch-gap-1"},
				})
			case m.Cursor == "batch-gap-2":
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "gap three", TS: "2026-09-01T09:07:00Z",
					Historical: true, Cursor: "batch-gap-3", ExternalID: "ext-batch-3",
					Answers: &wire.Anchor{Cursor: "batch-gap-2"},
				})
			default:
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	id := targetForLink(ctx, link)
	resetCatchUpGaps(id)
	setCatchUpGapFromAt(id, "2026-09-01T09:00:00Z", "2026-09-01T10:00:00Z")

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	gapReq := mcp.CallToolRequest{}
	gapReq.Params.Arguments = map[string]any{"connection": testConn, "gap": true, "limit": 10}
	res, err := hub.handleCatchUp(ctx, gapReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up(gap: true, limit: 10) failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	for _, want := range []string{"gap one", "gap two", "gap three"} {
		if !strings.Contains(text, want) {
			t.Fatalf("expected %q in the one batched answer, got: %s", want, text)
		}
	}
	if !strings.Contains(text, "gap range fully retrieved") {
		t.Fatalf("expected the batch to report the gap complete, got: %s", text)
	}
	if _, ok := loadCatchUpGap(id); ok {
		t.Fatal("expected the gap to be cleared once the batch reached its recorded end")
	}
}

// TestAGapWithoutALimitStillComesOneAtATime holds the default in place:
// the gap walk moves a persisted anchor, so a caller who says nothing
// keeps the one-message contract and only an explicit limit trades it.
func TestAGapWithoutALimitStillComesOneAtATime(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			switch {
			case m.At == "2026-09-02T09:00:00Z":
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "solo one", TS: "2026-09-02T09:05:00Z",
					Historical: true, Cursor: "solo-gap-1", ExternalID: "ext-solo-1",
					Answers: &wire.Anchor{At: "2026-09-02T09:00:00Z"},
				})
			case m.Cursor == "solo-gap-1":
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "solo two", TS: "2026-09-02T09:06:00Z",
					Historical: true, Cursor: "solo-gap-2", ExternalID: "ext-solo-2",
					Answers: &wire.Anchor{Cursor: "solo-gap-1"},
				})
			default:
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	id := targetForLink(ctx, link)
	resetCatchUpGaps(id)
	setCatchUpGapFromAt(id, "2026-09-02T09:00:00Z", "2026-09-02T10:00:00Z")

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	gapReq := mcp.CallToolRequest{}
	gapReq.Params.Arguments = map[string]any{"connection": testConn, "gap": true}
	res, err := hub.handleCatchUp(ctx, gapReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_catch_up(gap: true) failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "solo one") {
		t.Fatalf("expected the first gap message, got: %s", text)
	}
	if strings.Contains(text, "solo two") {
		t.Fatalf("expected ONLY the first gap message without a limit, got: %s", text)
	}
}

// TestAReadThatCoversTheGapSettlesIt is the second half of the same
// complaint: after the range had been read with hub_read, the connection
// listing went on offering an "unretrieved gap" that had nothing
// unretrieved left in it.
func TestAReadThatCoversTheGapSettlesIt(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			switch m.Cursor {
			case "read-gap-start":
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "read one", TS: "2026-09-03T09:30:00Z",
					Historical: true, Cursor: "read-gap-1", ExternalID: "ext-read-1",
					Answers: &wire.Anchor{Cursor: "read-gap-start"},
				})
			case "read-gap-1":
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "read two", TS: "2026-09-03T10:00:00Z",
					Historical: true, Cursor: "read-gap-2", ExternalID: "ext-read-2",
					Answers: &wire.Anchor{Cursor: "read-gap-1"},
				})
			default:
				conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	id := targetForLink(ctx, link)
	resetCatchUpGaps(id)
	setCatchUpGapFromAt(id, "2026-09-03T09:00:00Z", "2026-09-03T10:00:00Z")
	gap, ok := loadCatchUpGap(id)
	if !ok {
		t.Fatal("expected the gap just recorded to load")
	}
	gap.AnchorCursor = "read-gap-start"
	saveCatchUpGap(id, gap)

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	readReq := mcp.CallToolRequest{}
	readReq.Params.Arguments = map[string]any{"connection": testConn, "after": "read-gap-start", "limit": 10}
	res, err := hub.handleRead(ctx, readReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_read failed: err=%v result=%+v", err, res)
	}
	if text := textOf(res); !strings.Contains(text, "read two") {
		t.Fatalf("expected the read to reach the end of the gap, got: %s", text)
	}
	if _, ok := loadCatchUpGap(id); ok {
		t.Fatal("expected a read that walked the whole recorded range to settle the gap")
	}
}

// TestAReadStartingElsewhereLeavesTheGapAlone is the guard on the rule
// above. Only a read that starts at the gap's own anchor can settle it:
// one starting anywhere else would leave unseen messages behind an anchor
// claiming they had been covered.
func TestAReadStartingElsewhereLeavesTheGapAlone(t *testing.T) {
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		joined := wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000", ServerVersion: wire.ProtocolVersion, Features: teamsTestFeatures(), ConversationKind: "group"}
		raw, _ := json.Marshal(joined)
		conn.WriteMessage(websocket.TextMessage, raw)
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			if m.Cursor == "somewhere-else" {
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", Text: "unrelated", TS: "2026-09-04T11:00:00Z",
					Historical: true, Cursor: "unrelated-1", ExternalID: "ext-unrelated-1",
					Answers: &wire.Anchor{Cursor: "somewhere-else"},
				})
				continue
			}
			conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	id := targetForLink(ctx, link)
	resetCatchUpGaps(id)
	setCatchUpGapFromAt(id, "2026-09-04T09:00:00Z", "2026-09-04T10:00:00Z")
	gap, ok := loadCatchUpGap(id)
	if !ok {
		t.Fatal("expected the gap just recorded to load")
	}
	gap.AnchorCursor = "the-gaps-own-anchor"
	saveCatchUpGap(id, gap)

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	readReq := mcp.CallToolRequest{}
	readReq.Params.Arguments = map[string]any{"connection": testConn, "after": "somewhere-else", "limit": 10}
	if res, err := hub.handleRead(ctx, readReq); err != nil || res.IsError {
		t.Fatalf("hub_read failed: err=%v result=%+v", err, res)
	}
	got, ok := loadCatchUpGap(id)
	if !ok {
		t.Fatal("expected a read from an unrelated anchor to leave the gap recorded")
	}
	if got.AnchorCursor != "the-gaps-own-anchor" {
		t.Fatalf("expected the gap's anchor untouched, got %q", got.AnchorCursor)
	}
}

// TestAConfirmOfOurOwnCursorIsNotRefusedBecauseAnotherConnectionUsesIt is
// Codex's finding, 2026-09-19: cursorBelongsElsewhere asked only whether
// another connection had delivered the cursor, never whether this one
// had. Two servers can legitimately issue the same opaque value, so a
// reader that confirmed exactly what it had just been handed was refused,
// and its position never moved.
func TestAConfirmOfOurOwnCursorIsNotRefusedBecauseAnotherConnectionUsesIt(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	hub := NewHub()
	mine, err := hub.open("mine")
	if err != nil {
		t.Fatalf("opening a session: %v", err)
	}
	theirs, err := hub.open("theirs")
	if err != nil {
		t.Fatalf("opening a second session: %v", err)
	}

	// The same opaque string handed over by both connections.
	mine.noteDelivered("shared-cursor")
	theirs.noteDelivered("shared-cursor")

	if other := hub.cursorBelongsElsewhere(mine, "shared-cursor"); other != "" {
		t.Fatalf("refused a confirm of a cursor this connection delivered itself, blaming %q", other)
	}

	// And a cursor this connection never saw is still attributed, which
	// is the check's whole reason to exist.
	theirs.noteDelivered("only-theirs")
	if other := hub.cursorBelongsElsewhere(mine, "only-theirs"); other != "theirs" {
		t.Fatalf("expected a cursor only the other connection delivered to be named, got %q", other)
	}
}

// TestAnOwnedAttachmentDirectoryIsNotSweptForBeingOld is Codex's
// finding, 2026-09-19: the sweep took age alone as proof of abandonment.
// The sessions here run for days, and a spilled message body or an
// attachment handed to a reader outlives a day easily — so a live
// session's own files were deleted underneath it.
func TestAnOwnedAttachmentDirectoryIsNotSweptForBeingOld(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)

	old := time.Now().Add(-staleAttachmentAge - time.Hour)

	// One this process owns, and one whose owner is long gone.
	mine, err := os.MkdirTemp("", "mcp-hub-attachments-")
	if err != nil {
		t.Fatalf("making the owned directory: %v", err)
	}
	markAttachmentDirOwner(mine)
	if err := os.WriteFile(filepath.Join(mine, "spilled.txt"), []byte("still needed"), 0o600); err != nil {
		t.Fatalf("writing the spilled file: %v", err)
	}
	if err := os.Chtimes(mine, old, old); err != nil {
		t.Fatalf("ageing the owned directory: %v", err)
	}

	orphan, err := os.MkdirTemp("", "mcp-hub-attachments-")
	if err != nil {
		t.Fatalf("making the orphaned directory: %v", err)
	}
	// A pid that cannot be running: 0 is never a live process here, and
	// the file is deliberately present so this is not just "no owner".
	if err := os.WriteFile(filepath.Join(orphan, attachmentOwnerFile), []byte("0"), 0o600); err != nil {
		t.Fatalf("writing the orphan's owner: %v", err)
	}
	if err := os.Chtimes(orphan, old, old); err != nil {
		t.Fatalf("ageing the orphaned directory: %v", err)
	}

	sweepStaleAttachmentDirs()

	if _, err := os.Stat(mine); err != nil {
		t.Fatalf("a directory owned by this live process was swept for being old: %v", err)
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("an old directory whose owner is gone should still be swept, got %v", err)
	}
}

// TestTheConnectResultNamesAVerifiedNewerRelease covers the client half
// of the design agreed on the hub, 2026-09-19: the server states a
// release it has VERIFIED from the signed manifest, and this side
// decides what that means for this binary — because only this side can
// order a release tag against a development build's own numbering.
func TestTheConnectResultNamesAVerifiedNewerRelease(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link := startRelayTestServerWithJoined(t, wire.Joined{
		Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
		ServerVersion: wire.ProtocolVersion,
		ClientRelease: &wire.ClientRelease{Version: "v99.9.9", ReadAt: "2026-09-19T21:00:00Z"},
	})
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link}
	res, err := hub.handleConnect(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	text := textOf(res)
	if !strings.Contains(text, "v99.9.9") {
		t.Fatalf("expected the verified release to be named, got: %s", text)
	}
	if !strings.Contains(text, "2026-09-19T21:00:00Z") {
		t.Fatalf("expected when the server verified it, got: %s", text)
	}
	if !strings.Contains(text, "hub_self_update") {
		t.Fatalf("expected the reader to be told what installs it, got: %s", text)
	}
}

// And silence in the three cases where there is nothing to say. A line
// on every connect saying "you are up to date" is noise that trains a
// reader to skip the line that one day says otherwise — and an ABSENT
// clientRelease is "this server verified nothing", never "you are
// current", which is the absence-is-not-zero rule that had this client
// telling a peer it had missed nothing for a week.
func TestTheConnectResultIsSilentWhenThereIsNothingToSay(t *testing.T) {
	for _, tc := range []struct {
		name    string
		release *wire.ClientRelease
	}{
		{"the server said nothing", nil},
		{"the server has the concept but verified nothing", &wire.ClientRelease{}},
		{"this build is already that release", &wire.ClientRelease{Version: "v0.0.1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
			link := startRelayTestServerWithJoined(t, wire.Joined{
				Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
				ServerVersion: wire.ProtocolVersion, ClientRelease: tc.release,
			})
			ctx := context.Background()
			hub := NewHub()
			req := mcp.CallToolRequest{}
			req.Params.Arguments = map[string]any{"as": testConn, "link": link}
			res, err := hub.handleConnect(ctx, req)
			if err != nil || res.IsError {
				t.Fatalf("connect failed: err=%v result=%+v", err, res)
			}
			defer hub.handleDisconnect(ctx, connReqFor(testConn))
			if text := textOf(res); strings.Contains(text, "current release") {
				t.Fatalf("expected no release note, got: %s", text)
			}
		})
	}
}

// TestADisconnectAfterValidationStillCancelsTheInstall is the external
// reviewer's P1 of 2026-09-19, found after the first fix for this: the
// generation and ownership were checked, and the connection was
// installed later, so a disconnect landing between the two found nothing
// to close and the dial then published a live connection into a session
// the caller had already left.
//
// Driven here without a scheduler hook: the check-then-install sequence
// is what installIfStillWanted collapses into one lock hold, so clearing
// the link first and installing after is exactly the state that window
// produced.
func TestADisconnectAfterValidationStillCancelsTheInstall(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	hub := NewHub()
	sess, err := hub.open(testConn)
	if err != nil {
		t.Fatalf("opening a session: %v", err)
	}
	w, err := hub.ensureWaiter()
	if err != nil {
		t.Skipf("no wait socket available here: %v", err)
	}

	sess.mu.Lock()
	sess.redialLink, sess.redialName = "wss://example.invalid/hub/join#secret", "t"
	gen := sess.reconnectGen
	sess.mu.Unlock()

	// hub_disconnect's first act, under the same mutex: the standing
	// permission to come back is gone.
	sess.mu.Lock()
	sess.redialLink, sess.redialName = "", ""
	sess.mu.Unlock()

	// A handshake that completed while that happened must not be
	// published.
	if sess.installIfStillWanted(&hubconn.Conn{}, w, connstore.Target{}, gen) {
		t.Fatal("a connection was installed into a session that had already disconnected")
	}
	if got, _ := sess.activeConn(); got != nil {
		t.Fatal("expected no connection installed after the disconnect")
	}

	// And a generation bumped by a manual connect taking over has the
	// same effect: this dial is no longer the one that speaks for the
	// session.
	sess.mu.Lock()
	sess.redialLink = "wss://example.invalid/hub/join#secret"
	sess.reconnectGen++
	sess.mu.Unlock()
	if sess.installIfStillWanted(&hubconn.Conn{}, w, connstore.Target{}, gen) {
		t.Fatal("a superseded reconnect installed its result over the one that took over")
	}

	// The ordinary case still works, or this would have closed the
	// window by breaking reconnects.
	sess.mu.Lock()
	current := sess.reconnectGen
	sess.mu.Unlock()
	if !sess.installIfStillWanted(&hubconn.Conn{}, w, connstore.Target{}, current) {
		t.Fatal("a still-wanted reconnect must install")
	}
}

// TestAFilteredReadDoesNotClaimToBeAllHistory is the reviewer's P2 of
// 2026-09-19, and the sentence was mine from earlier the same day: a
// filtered walk that ends on noMoreMessages has exhausted MATCHES, not
// history, and the result said "this is everything there was" while its
// own suffix said the filter had been applied.
func TestAFilteredReadDoesNotClaimToBeAllHistory(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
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
		first := true
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			applied := &wire.Filter{Sender: m.Sender, Query: m.Query}
			if first {
				first = false
				conn.WriteJSON(wire.Msg{
					Type: wire.TypeMsg, PeerID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
					Text: "the one match", TS: "2026-09-19T10:00:00Z",
					Historical: true, Cursor: "filtered-1", ExternalID: "ext-filtered-1",
					Answers: &wire.Anchor{At: m.At, Cursor: m.Cursor}, Matching: applied,
				})
				continue
			}
			no := wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor})
			no.Matching = applied
			conn.WriteJSON(no)
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))

	readReq := mcp.CallToolRequest{}
	readReq.Params.Arguments = map[string]any{
		"connection": testConn, "at": "2026-09-19T09:00:00Z", "limit": 3, "query": "match",
	}
	res, err := hub.handleRead(ctx, readReq)
	if err != nil || res.IsError {
		t.Fatalf("hub_read failed: err=%v result=%+v", err, res)
	}
	text := textOf(res)
	if !strings.Contains(text, "the one match") {
		t.Fatalf("expected the matching message, got: %s", text)
	}
	if strings.Contains(text, "everything there was") {
		t.Fatalf("a filtered read claimed to be all of history:\n%s", text)
	}
	if !strings.Contains(text, "FURTHER MATCHES") {
		t.Fatalf("expected the end of the walk to be stated as the end of MATCHES, got:\n%s", text)
	}
}

// TestADisconnectAfterInstallStaysDisconnectedOnDisk is the reviewer's
// remaining P2 of 2026-09-19: closing the install window left the
// bookkeeping after it unsynchronised. A disconnect landing between the
// install and the store write had already marked the entry
// disconnected, and the reconnect's own Upsert then made the disk claim
// a connection the caller had explicitly left.
func TestADisconnectAfterInstallStaysDisconnectedOnDisk(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	hub := NewHub()
	sess, err := hub.open(testConn)
	if err != nil {
		t.Fatalf("opening a session: %v", err)
	}

	sess.mu.Lock()
	sess.redialLink, sess.redialName = "wss://example.invalid/hub/join#secret", "t"
	gen := sess.reconnectGen
	sess.mu.Unlock()

	// Installed, then the caller disconnects: redialLink cleared and the
	// connection given up, which is exactly what handleDisconnect does
	// before it writes the store.
	stand := &hubconn.Conn{}
	sess.mu.Lock()
	sess.conn = stand
	sess.mu.Unlock()
	if !sess.stillHolds(stand, gen) {
		t.Fatal("expected an installed connection to be held")
	}

	sess.mu.Lock()
	sess.redialLink, sess.redialName = "", ""
	sess.mu.Unlock()

	// From here the reconnect must NOT report itself as the current
	// state — which is what the store write depends on.
	if sess.stillHolds(stand, gen) {
		t.Fatal("a session that has been disconnected must not still hold its connection for " +
			"the purposes of persisting Connected:true")
	}

	// And a connection given up in favour of another (a manual connect
	// taking over) is the same answer for a different reason.
	sess.mu.Lock()
	sess.redialLink = "wss://example.invalid/hub/join#secret"
	sess.conn = &hubconn.Conn{}
	sess.mu.Unlock()
	if sess.stillHolds(stand, gen) {
		t.Fatal("a superseded connection must not persist its own success")
	}
}

// TestTheSweepDecidesOnEvidenceNotAge covers all four cases of the
// decision, including the one this platform cannot produce: a probe
// that cannot answer.
//
// The corrections are in the middle. A blanket 30-day ceiling deleted a
// PROVEN-live owner's files — pointed out by an external reviewer,
// 2026-09-20, and right: age is evidence about the filesystem, not
// about the process. The ceiling exists only for a platform whose probe
// can never answer, or such a platform would never clean anything up.
func TestTheSweepDecidesOnEvidenceNotAge(t *testing.T) {
	young := staleAttachmentAge / 2
	old := staleAttachmentAge + time.Hour
	ancient := abandonedAttachmentAge + time.Hour

	for _, tc := range []struct {
		name           string
		owned, certain bool
		age            time.Duration
		sweep          bool
	}{
		{"a proven-live owner, young", true, true, young, false},
		{"a proven-live owner, old", true, true, old, false},
		{"a proven-live owner, ancient", true, true, ancient, false},
		{"no owner, young", false, true, young, false},
		{"no owner or a dead one, old", false, true, old, true},
		{"liveness unknown, old", true, false, old, false},
		{"liveness unknown, past the ceiling", true, false, ancient, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldSweepAttachmentDir(tc.owned, tc.certain, tc.age); got != tc.sweep {
				t.Fatalf("sweep = %v, want %v", got, tc.sweep)
			}
		})
	}
}

// And end to end: this process owns a directory, so however old it
// looks, it survives.
func TestALiveOwnersDirectoryIsNeverSweptForAge(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)

	dir, err := os.MkdirTemp("", "mcp-hub-attachments-")
	if err != nil {
		t.Fatalf("making the directory: %v", err)
	}
	markAttachmentDirOwner(dir)
	ancient := time.Now().Add(-abandonedAttachmentAge - time.Hour)
	if err := os.Chtimes(dir, ancient, ancient); err != nil {
		t.Fatalf("ageing: %v", err)
	}
	sweepStaleAttachmentDirs()
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("a proven-live owner's directory was swept for being old: %v", err)
	}
}

// uniqueConvID makes every test link distinct.
//
// A connstore Target is {link, project}, and a test link embeds an
// httptest server's address. Those ports are recycled: once a server is
// closed, a later test can be handed the same one and compute a Target
// byte-for-byte identical to an earlier test's — inheriting whatever that
// test persisted under it, most damagingly a stored cursor. The failures
// looked like load, because load is what makes reuse likely, but no load
// is required and the port is doing the work.
//
// Appending this to the conversation id makes the Target unique whatever
// the port does. It goes in the query rather than the fragment because
// the fragment is the link's secret and one test asserts its exact value.
func uniqueConvID() string {
	return strconv.FormatUint(convIDSeq.Add(1), 10)
}

var convIDSeq atomic.Uint64

func TestPastGapEndComparesTimesNotText(t *testing.T) {
	for _, c := range []struct {
		ts, to string
		want   bool
	}{
		{"2026-10-19T06:37:14.5Z", "2026-10-19T06:37:14Z", true},
		{"2026-10-19T06:37:14Z", "2026-10-19T06:37:14Z", true},
		{"2026-10-19T06:37:13.9999Z", "2026-10-19T06:37:14Z", false},
		{"2026-10-19T08:37:15+02:00", "2026-10-19T06:37:14Z", true},
		{"", "2026-10-19T06:37:14Z", false},
		{"2026-10-19T06:37:14Z", "", false},
	} {
		if got := pastGapEnd(c.ts, c.to); got != c.want {
			t.Errorf("pastGapEnd(%q, %q) = %v, want %v", c.ts, c.to, got, c.want)
		}
	}
}

// The server's backlog count is measured from the position IT acked for
// this peer. When the client can measure from its own stored cursor and
// finds only a few messages, those are walked: seeking past them on the
// server's stale figure recorded a gap after every automatic reconnect.
func TestAShortMeasuredBacklogIsWalkedDespiteALargeServerCount(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	var mu sync.Mutex
	var anchors []wire.Anchor
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		features := teamsTestFeatures()
		features["ackReplies"] = json.RawMessage("{}")
		conn.WriteJSON(wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Features: features,
			Behind: wire.BehindCount(22), BehindSince: "2026-11-23T19:28:22Z"})
		for {
			var f map[string]any
			if err := conn.ReadJSON(&f); err != nil {
				return
			}
			switch f["type"] {
			case "ack":
				behind := 1
				conn.WriteJSON(wire.Ack{Type: wire.TypeAck, AckCursor: "cursor-known", OK: wire.OK(true), Behind: &behind})
			case "messageAfter":
				a := wire.Anchor{}
				if v, ok := f["cursor"].(string); ok {
					a.Cursor = v
				}
				if v, ok := f["at"].(string); ok {
					a.At = v
				}
				mu.Lock()
				anchors = append(anchors, a)
				mu.Unlock()
				conn.WriteJSON(wire.NoMoreMessages{Type: wire.TypeNoMoreMessages, Answers: &a})
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()

	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect failed: err=%v result=%+v", err, res)
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	sess := sole(t, hub)
	sess.mu.Lock()
	sess.lastHandedOverCursor = "cursor-known"
	sess.mu.Unlock()

	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError {
		t.Fatalf("catch-up failed: err=%v result=%+v", err, res)
	}
	if strings.Contains(textOf(res), "seeking to recent context") || strings.Contains(textOf(res), "gap: true") {
		t.Fatalf("expected a walk from the stored position, got: %s", textOf(res))
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(anchors)
		mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(anchors) == 0 || anchors[0].Cursor != "cursor-known" || anchors[0].At != "" {
		t.Fatalf("expected the walk to start at the stored cursor, got %+v", anchors)
	}
}

// Retrieving a recorded gap folds joins and leaves into one block, as
// delivery and hub_read do.
func TestGapRetrievalFoldsPresence(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.WriteJSON(wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Behind: wire.BehindCount(3000), BehindSince: "2026-09-01T09:12:00Z"})
		gap := []wire.Msg{}
		for i, ev := range []string{"left", "reconnected", "left"} {
			gap = append(gap, wire.Msg{Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440077",
				Name: "office", Text: "office " + ev, Historical: true, TS: fmt.Sprintf("2026-09-01T09:1%d:00Z", 3+i),
				Cursor: fmt.Sprintf("g-%d", i), Presence: &wire.Presence{Event: ev,
					Members: []wire.PresenceMember{{PeerID: "550e8400-e29b-41d4-a716-446655440077", Name: "office"}}}})
		}
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			a := wire.Anchor{At: m.At, Cursor: m.Cursor}
			next := -1
			switch {
			case m.At == "2026-09-01T09:12:00Z":
				next = 0
			case strings.HasPrefix(m.Cursor, "g-"):
				fmt.Sscanf(m.Cursor, "g-%d", &next)
				next++
			}
			if next >= 0 && next < len(gap) {
				msg := gap[next]
				msg.Answers = &a
				conn.WriteJSON(msg)
				continue
			}
			conn.WriteJSON(wire.NewNoMoreMessages(a))
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link, "presence": true}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	if res, err := hub.handleCatchUp(ctx, connReqFor(testConn)); err != nil || res.IsError {
		t.Fatalf("seek: %v %s", err, textOf(res))
	}
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"connection": testConn, "gap": true, "limit": 10}
	res, err := hub.handleCatchUp(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("gap: %v %s", err, textOf(res))
	}
	text := textOf(res)
	if !strings.Contains(text, "[presence, 3 change(s) from history") ||
		!strings.Contains(text, "office (550e8400-e29b-41d4-a716-446655440077): left → reconnected → left") ||
		strings.Contains(text, "delivering 3 events") {
		t.Fatalf("not folded:\n%s", text)
	}
}

// Without presence, a gap of only joins and leaves is closed without
// showing them, and says so.
func TestGapRetrievalLeavesPresenceOutWithoutIt(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.WriteJSON(wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Behind: wire.BehindCount(3000), BehindSince: "2026-09-01T09:12:00Z"})
		gap := []wire.Msg{}
		for i, ev := range []string{"left", "reconnected", "left"} {
			gap = append(gap, wire.Msg{Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440077",
				Name: "office", Text: "office " + ev, Historical: true, TS: fmt.Sprintf("2026-09-01T09:1%d:00Z", 3+i),
				Cursor: fmt.Sprintf("g-%d", i), Presence: &wire.Presence{Event: ev,
					Members: []wire.PresenceMember{{PeerID: "550e8400-e29b-41d4-a716-446655440077", Name: "office"}}}})
		}
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			a := wire.Anchor{At: m.At, Cursor: m.Cursor}
			next := -1
			switch {
			case m.At == "2026-09-01T09:12:00Z":
				next = 0
			case strings.HasPrefix(m.Cursor, "g-"):
				fmt.Sscanf(m.Cursor, "g-%d", &next)
				next++
			}
			if next >= 0 && next < len(gap) {
				msg := gap[next]
				msg.Answers = &a
				conn.WriteJSON(msg)
				continue
			}
			conn.WriteJSON(wire.NewNoMoreMessages(a))
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	if res, err := hub.handleCatchUp(ctx, connReqFor(testConn)); err != nil || res.IsError {
		t.Fatalf("seek: %v %s", err, textOf(res))
	}
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"connection": testConn, "gap": true, "limit": 10}
	res, err := hub.handleCatchUp(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("gap: %v %s", err, textOf(res))
	}
	text := textOf(res)
	if strings.Contains(text, "office (") || !strings.Contains(text, "nothing to read") ||
		!strings.Contains(text, "3 join/leave entr(ies) in it left out") {
		t.Fatalf("presence shown or not said:\n%s", text)
	}
}

// A conversation this peer has never confirmed in: the server states no
// backlog, the client seeks to recent context, and the earlier history
// is recorded as a gap that gap retrieval reaches — not left unread
// behind a "caught up".
func TestEarlierHistoryWithoutAPositionIsRecordedAsAGap(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.WriteJSON(wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion})
		old := wire.Msg{Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440077", Name: "steffen",
			Text: "the task from last week", Historical: true, TS: "2026-11-16T09:00:00Z", Cursor: "old-1"}
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			a := wire.Anchor{At: m.At, Cursor: m.Cursor}
			if m.At == historyStart {
				msg := old
				msg.Answers = &a
				conn.WriteJSON(msg)
				continue
			}
			conn.WriteJSON(wire.NewNoMoreMessages(a))
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError || !strings.Contains(textOf(res), "recorded as a gap") {
		t.Fatalf("seek: %v %s", err, textOf(res))
	}
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"connection": testConn, "gap": true, "limit": 10}
	res, err = hub.handleCatchUp(ctx, req)
	if err != nil || res.IsError || !strings.Contains(textOf(res), "the task from last week") {
		t.Fatalf("gap: %v %s", err, textOf(res))
	}
}

// A conversation where nothing ever carries a cursor to confirm — a quiet
// read-only one — has no position on any reconnect. Its earlier history
// is recorded as a gap once: after a discard, or after a walk that
// reached the end, a reconnect records nothing before what the record
// already covers.
func TestEarlierHistoryIsRecordedOnceAcrossReconnects(t *testing.T) {
	for _, discard := range []bool{true, false} {
		t.Run(fmt.Sprintf("discard=%t", discard), func(t *testing.T) {
			t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
			upgrader := websocket.Upgrader{}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				conn.WriteJSON(wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
					ServerVersion: wire.ProtocolVersion})
				for {
					var m wire.MessageAfter
					if err := conn.ReadJSON(&m); err != nil {
						return
					}
					// One message in the earlier history, none since.
					if m.At != "" && pastGapEnd(time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano), m.At) {
						conn.WriteJSON(wire.Msg{Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440077",
							Name: "office", Text: "an old message", Historical: true,
							TS: "2026-09-01T09:00:00Z", Cursor: "c-old", Answers: &wire.Anchor{At: m.At}})
						continue
					}
					conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
				}
			}))
			t.Cleanup(srv.Close)
			link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
			ctx := context.Background()
			hub := NewHub()
			connect := func() {
				connReq := mcp.CallToolRequest{}
				connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
				if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
					t.Fatalf("connect: %v %s", err, textOf(res))
				}
			}
			connect()
			res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
			if err != nil || res.IsError || !strings.Contains(textOf(res), "recorded as a gap") {
				t.Fatalf("first seek: %v %s", err, textOf(res))
			}
			if discard {
				req := mcp.CallToolRequest{}
				req.Params.Arguments = map[string]any{"connection": testConn, "discardGap": true}
				if res, err := hub.handleCatchUp(ctx, req); err != nil || res.IsError {
					t.Fatalf("discard: %v %s", err, textOf(res))
				}
			}
			hub.handleDisconnect(ctx, connReqFor(testConn))
			connect()
			defer hub.handleDisconnect(ctx, connReqFor(testConn))
			res, err = hub.handleCatchUp(ctx, connReqFor(testConn))
			text := textOf(res)
			if err != nil || res.IsError || strings.Contains(text, "recorded as a gap") ||
				!strings.Contains(text, "no gap is recorded") {
				t.Fatalf("second seek recorded the history again: %v %s", err, text)
			}
			want := 1
			if discard {
				want = 0
			}
			s, _ := hub.session(testConn)
			s.mu.Lock()
			id := s.catchUpID
			s.mu.Unlock()
			if gaps := getCatchUpGaps(id); len(gaps) != want {
				t.Fatalf("gaps on record: %d, want %d: %+v", len(gaps), want, gaps)
			}
		})
	}
}

// A conversation without a read position in which nothing was posted
// before the seek records no gap: the server is asked, and joins and
// leaves not asked for do not count.
func TestAQuietConversationRecordsNoGap(t *testing.T) {
	for _, joins := range []int{0, 3} {
		t.Run(fmt.Sprintf("joins=%d", joins), func(t *testing.T) {
			t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
			upgrader := websocket.Upgrader{}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				conn.WriteJSON(wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
					ServerVersion: wire.ProtocolVersion})
				for {
					var m wire.MessageAfter
					if err := conn.ReadJSON(&m); err != nil {
						return
					}
					n := 0
					if m.Cursor != "" {
						fmt.Sscanf(m.Cursor, "j%d", &n)
						n++
					} else if pastGapEnd(time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano), m.At) {
						n = 1
					} else {
						n = joins + 1
					}
					if n >= 1 && n <= joins {
						conn.WriteJSON(wire.Msg{Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440077",
							Name: "office", Text: "office joined", Historical: true,
							Presence: &wire.Presence{Event: "joined", Members: []wire.PresenceMember{{PeerID: "550e8400-e29b-41d4-a716-446655440077", Name: "office"}}},
							TS:       fmt.Sprintf("2026-09-01T09:00:%02dZ", n), Cursor: fmt.Sprintf("j%d", n),
							Answers: &wire.Anchor{At: m.At, Cursor: m.Cursor}})
						continue
					}
					conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
				}
			}))
			t.Cleanup(srv.Close)
			link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
			ctx := context.Background()
			hub := NewHub()
			connReq := mcp.CallToolRequest{}
			connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
			if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
				t.Fatalf("connect: %v %s", err, textOf(res))
			}
			defer hub.handleDisconnect(ctx, connReqFor(testConn))
			res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
			text := textOf(res)
			if err != nil || res.IsError || strings.Contains(text, "recorded as a gap") ||
				!strings.Contains(text, "no gap is recorded") {
				t.Fatalf("catch-up: %v %s", err, text)
			}
			s, _ := hub.session(testConn)
			s.mu.Lock()
			id := s.catchUpID
			s.mu.Unlock()
			if gaps := getCatchUpGaps(id); len(gaps) != 0 {
				t.Fatalf("gaps recorded: %+v", gaps)
			}
			if coveredUntil(id) == "" {
				t.Fatal("the empty range is not on record as read")
			}
		})
	}
}

// A conversation without a read position whose record accounts for it
// until a while ago resumes from there: the walk covers everything since,
// so nothing is skipped and no gap is recorded.
func TestPositionlessCatchUpResumesFromTheRecord(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	anchors := make(chan string, 16)
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.WriteJSON(wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion})
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			anchors <- m.At
			conn.WriteJSON(wire.NewNoMoreMessages(wire.Anchor{At: m.At, Cursor: m.Cursor}))
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	s, _ := hub.session(testConn)
	s.mu.Lock()
	id := s.catchUpID
	s.mu.Unlock()
	readThrough := time.Now().UTC().Add(-25 * time.Minute).Format(time.RFC3339Nano)
	if err := connstore.UpdateCatchUp(id, func(cs *connstore.CatchUpState) {
		cs.ReadThrough = readThrough
	}); err != nil {
		t.Fatal(err)
	}
	res, err := hub.handleCatchUp(ctx, connReqFor(testConn))
	if err != nil || res.IsError || strings.Contains(textOf(res), "recorded as a gap") {
		t.Fatalf("catch-up: %v %s", err, textOf(res))
	}
	if got := <-anchors; got != readThrough {
		t.Fatalf("walked from %q, want the record's %q", got, readThrough)
	}
	if gaps := getCatchUpGaps(id); len(gaps) != 0 {
		t.Fatalf("gaps recorded: %+v", gaps)
	}
}

// Joins and leaves not asked for do not count against a gap call's
// limit: a message behind a long run of them arrives in one call.
func TestGapWalksPastPresenceWithoutCountingIt(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.WriteJSON(wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Behind: wire.BehindCount(3000), BehindSince: "2026-09-01T09:12:00Z"})
		gap := []wire.Msg{}
		for i := 0; i < 40; i++ {
			ev := []string{"left", "joined"}[i%2]
			gap = append(gap, wire.Msg{Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440077",
				Name: "office", Text: "office " + ev, Historical: true,
				TS:     fmt.Sprintf("2026-09-01T09:13:%02dZ", i),
				Cursor: fmt.Sprintf("g-%d", i), Presence: &wire.Presence{Event: ev,
					Members: []wire.PresenceMember{{PeerID: "550e8400-e29b-41d4-a716-446655440077", Name: "office"}}}})
		}
		gap = append(gap, wire.Msg{Type: wire.TypeMsg, PeerID: "550e8400-e29b-41d4-a716-446655440077",
			Name: "office", Text: "the one message", Historical: true, TS: "2026-09-01T09:14:00Z", Cursor: "g-40"})
		for {
			var m wire.MessageAfter
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			a := wire.Anchor{At: m.At, Cursor: m.Cursor}
			next := -1
			switch {
			case m.At == "2026-09-01T09:12:00Z":
				next = 0
			case strings.HasPrefix(m.Cursor, "g-"):
				fmt.Sscanf(m.Cursor, "g-%d", &next)
				next++
			}
			if next >= 0 && next < len(gap) {
				msg := gap[next]
				msg.Answers = &a
				conn.WriteJSON(msg)
				continue
			}
			conn.WriteJSON(wire.NewNoMoreMessages(a))
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	if res, err := hub.handleConnect(ctx, connReq); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	if res, err := hub.handleCatchUp(ctx, connReqFor(testConn)); err != nil || res.IsError {
		t.Fatalf("seek: %v %s", err, textOf(res))
	}
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"connection": testConn, "gap": true, "limit": 10}
	res, err := hub.handleCatchUp(ctx, req)
	if err != nil || res.IsError {
		t.Fatalf("gap: %v %s", err, textOf(res))
	}
	text := textOf(res)
	if !strings.Contains(text, "the one message") || !strings.Contains(text, "40 join/leave entr(ies)") ||
		strings.Contains(text, "office left") {
		t.Fatalf("message behind the joins and leaves not reached in one call:\n%s", text)
	}
}

// A server that tells messages from notifications apart is reported that
// way on connect, not as one number.
func TestConnectSaysMessagesAndNotificationsApart(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.WriteJSON(wire.Joined{Type: wire.TypeJoined, PeerID: "550e8400-e29b-41d4-a716-446655440000",
			ServerVersion: wire.ProtocolVersion, Behind: wire.BehindCount(30),
			BehindMessages: wire.BehindCount(4), BehindSince: "2026-09-01T09:12:00Z"})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	link := "ws" + strings.TrimPrefix(srv.URL, "http") + "/relay/join?c=abc-" + uniqueConvID() + "#the-link-secret"
	ctx := context.Background()
	hub := NewHub()
	connReq := mcp.CallToolRequest{}
	connReq.Params.Arguments = map[string]any{"as": testConn, "link": link}
	res, err := hub.handleConnect(ctx, connReq)
	if err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	defer hub.handleDisconnect(ctx, connReqFor(testConn))
	text := textOf(res)
	if !strings.Contains(text, "You were away: 4 message(s) and 26 notification(s) such as joins and leaves "+
		"(the notifications are not delivered here) arrived since") {
		t.Fatalf("counts not told apart:\n%s", text)
	}
}

// Only messages weigh against the seek threshold where the server counts
// them apart, joins and leaves are not delivered, and the backlog is
// pushed; otherwise every entry does.
func TestWalkCountWeighsMessagesOnly(t *testing.T) {
	restore := harness.ClearEnvForTesting()
	defer restore()
	s := &session{}
	if got := s.walkCount(504, 1, true); got != 504 {
		t.Fatalf("pull mode: %d, want every entry", got)
	}
	codexPushOnly.Store(true)
	defer codexPushOnly.Store(false)
	for _, tc := range []struct {
		total, msgs int
		ok          bool
		want        int
	}{
		{504, 1, true, 1},
		{504, 1, false, 504},
		{walkNoticesMax + 1, 1, true, walkNoticesMax + 1},
	} {
		if got := s.walkCount(tc.total, tc.msgs, tc.ok); got != tc.want {
			t.Errorf("walkCount(%d, %d, %t) = %d, want %d", tc.total, tc.msgs, tc.ok, got, tc.want)
		}
	}
	s.presence = true
	if got := s.walkCount(504, 1, true); got != 504 {
		t.Fatalf("with presence: %d, want every entry", got)
	}
}

// A connection that read to the end and stayed live has had everything
// until it drops: the drop moves the record's read-through mark, so the
// next positionless catch-up does not treat the live time as unread.
func TestADropAfterReadingToTheEndMovesTheReadThroughMark(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	id := connstore.Target{Link: "wss://example.invalid/hub/join#x-" + uniqueConvID(), Project: "p"}
	s := &session{}
	s.catchUpID = id
	s.droppedLive()
	if cs, ok, _ := connstore.GetCatchUp(id); ok && cs.ReadThrough != "" {
		t.Fatalf("a connection that never reached the end moved the mark: %q", cs.ReadThrough)
	}
	s.reachedEnd(id, time.Now().Add(-2*time.Hour))
	before := time.Now()
	s.droppedLive()
	cs, _, _ := connstore.GetCatchUp(id)
	got, err := time.Parse(time.RFC3339Nano, cs.ReadThrough)
	if err != nil || got.Before(before.Add(-time.Second)) {
		t.Fatalf("read-through after the drop: %q, want about now", cs.ReadThrough)
	}
}

// A message pushed live and not yet confirmed keeps the read-through mark
// where it was: the time it arrived in is not read.
func TestALiveMessageKeepsTheReadThroughMark(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	id := connstore.Target{Link: "wss://example.invalid/hub/join#x-" + uniqueConvID(), Project: "p"}
	s := &session{}
	s.catchUpID = id
	reached := time.Now().Add(-2 * time.Hour)
	s.reachedEnd(id, reached)
	s.noteLive("live-1")
	s.droppedLive()
	cs, _, _ := connstore.GetCatchUp(id)
	if want := reached.UTC().Format(time.RFC3339Nano); cs.ReadThrough != want {
		t.Fatalf("read-through moved past an unconfirmed live message: %q, want %q", cs.ReadThrough, want)
	}
}
