package wsserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/secforge/mcp-hub/internal/hubsession"
	"github.com/secforge/mcp-hub/internal/wire"
)

// dial connects directly to base+"/"+sessionID, which auto-joins the
// session as part of the handshake (no separate join message).
func dial(t *testing.T, base, sessionID string) *websocket.Conn {
	t.Helper()
	c, _, err := websocket.DefaultDialer.Dial(base+"/"+sessionID, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return c
}

func readTyped(t *testing.T, c *websocket.Conn) (wire.Type, []byte) {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, raw, err := c.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	typ, err := wire.DecodeType(raw)
	if err != nil {
		t.Fatalf("decode type: %v", err)
	}
	return typ, raw
}

func TestManagerReturnsTheSessionManager(t *testing.T) {
	h := NewHandler()
	if h.Manager() == nil {
		t.Fatal("expected Manager() to return a non-nil *hubsession.Manager")
	}
}

func TestJoinRelayAndTeardown(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MCP_HUB_LOG_DIR", dir)

	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	sessionID := "550e8400-e29b-41d4-a716-446655440000"

	a := dial(t, url, sessionID)
	defer a.Close()
	if typ, _ := readTyped(t, a); typ != wire.TypeJoined {
		t.Fatalf("a: expected joined, got %s", typ)
	}
	if typ, _ := readTyped(t, a); typ != wire.TypeRoster {
		t.Fatalf("a: expected the roster, got %s", typ)
	}

	b := dial(t, url, sessionID)
	if typ, _ := readTyped(t, b); typ != wire.TypeJoined {
		t.Fatalf("b: expected joined, got %s", typ)
	}
	if typ, _ := readTyped(t, a); typ != wire.TypeRoster {
		t.Fatalf("a: expected the roster again once b joined, got %s", typ)
	}

	b.WriteJSON(wire.NewOutgoingMsg("hello from b"))
	typ, raw := readTyped(t, a)
	if typ != wire.TypeMsg {
		t.Fatalf("a: expected msg, got %s", typ)
	}
	var m wire.Msg
	decodeJSON(t, raw, &m)
	if m.Text != "hello from b" || m.PeerID == "" || m.TS == "" {
		t.Fatalf("unexpected msg: %+v", m)
	}

	b.Close()
	if typ, _ := readTyped(t, a); typ != wire.TypeRoster {
		t.Fatalf("a: expected the roster again once b left, got %s", typ)
	}

	data, err := os.ReadFile(dir + "/" + sessionID + ".log")
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	if !strings.Contains(string(data), "hello from b") {
		t.Fatalf("log missing message: %s", data)
	}
}

func TestJoinAndLeaveAreLogged(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MCP_HUB_LOG_DIR", dir)

	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	sessionID := "550e8400-e29b-41d4-a716-446655440000"

	a := dial(t, url, sessionID)
	defer a.Close()
	readTyped(t, a) // a: joined
	readTyped(t, a) // a: the roster

	b := dial(t, url, sessionID)
	_, rawJoinedB := readTyped(t, b) // b: joined
	var joinedB wire.Joined
	decodeJSON(t, rawJoinedB, &joinedB)
	readTyped(t, a) // a: the roster again, now naming b (broadcast) — by now b's join is logged

	b.Close()
	readTyped(t, a) // a: peerLeft for b — by now b's leave is logged

	data, err := os.ReadFile(dir + "/" + sessionID + ".log")
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	log := string(data)
	if !strings.Contains(log, joinedB.PeerID+" joined") {
		t.Fatalf("log missing joined entry for b: %s", log)
	}
	if !strings.Contains(log, joinedB.PeerID+" left") {
		t.Fatalf("log missing left entry for b: %s", log)
	}
}

func TestLogMarksNameAgePublicKeyAndReconnectSecretStatus(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MCP_HUB_LOG_DIR", dir)

	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	sessionID := "550e8400-e29b-41d4-a716-446655440000"
	const secret = "super-secret-reconnect-token"

	// keeps the session alive across the reconnect below.
	anchor := dial(t, url, sessionID)
	defer anchor.Close()
	readTyped(t, anchor) // anchor: joined
	readTyped(t, anchor) // anchor: the roster

	first, _, err := websocket.DefaultDialer.Dial(
		url+"/"+sessionID+"?name=Alice&agePublicKey="+testAgePublicKey+"&reconnectSecret="+secret, nil)
	if err != nil {
		t.Fatalf("dial first: %v", err)
	}
	readTyped(t, first)  // first: joined
	readTyped(t, anchor) // anchor: peerJoined for first
	first.Close()
	readTyped(t, anchor) // anchor: peerLeft for first

	second, _, err := websocket.DefaultDialer.Dial(
		url+"/"+sessionID+"?name=Alice&agePublicKey="+testAgePublicKey+"&reconnectSecret="+secret, nil)
	if err != nil {
		t.Fatalf("dial second: %v", err)
	}
	defer second.Close()
	readTyped(t, second) // second: joined
	readTyped(t, anchor) // anchor: peerJoined for second

	data, err := os.ReadFile(dir + "/" + sessionID + ".log")
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	log := string(data)
	if !strings.Contains(log, "(Alice) agePublicKey="+testAgePublicKey+" joined (reconnectSecret set)") {
		t.Fatalf("expected first's join to be logged with name/agePublicKey and reconnectSecret-set marker, got: %s", log)
	}
	if !strings.Contains(log, "(Alice) agePublicKey="+testAgePublicKey+" joined (reconnected)") {
		t.Fatalf("expected second's join to be logged with the reconnected marker, got: %s", log)
	}
	if strings.Contains(log, secret) {
		t.Fatalf("the reconnectSecret's own value must never appear in the log, got: %s", log)
	}
}

func TestJoinTellsNewPeerAboutExistingRoster(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	sessionID := "550e8400-e29b-41d4-a716-446655440000"

	a := dial(t, url, sessionID)
	defer a.Close()
	readTyped(t, a) // a: joined
	readTyped(t, a) // a: the roster

	b := dial(t, url, sessionID)
	defer b.Close()
	readTyped(t, b) // b: joined
	readTyped(t, a) // a: the roster again, now naming b

	c := dial(t, url, sessionID)
	defer c.Close()
	readTyped(t, c) // c: joined

	// c should be told about both a and b in ONE roster message, before
	// anything else.
	typ, raw := readTyped(t, c)
	if typ != wire.TypeRoster {
		t.Fatalf("c: expected the roster, got %s", typ)
	}
	var r wire.Roster
	decodeJSON(t, raw, &r)
	seen := map[string]bool{}
	for _, rp := range r.Members {
		seen[rp.PeerID] = true
	}
	if len(seen) != 3 {
		t.Fatalf("expected c's roster to name all 3 members, got: %+v", r)
	}
}

func TestJoinedIncludesAccuratePeerCountAndServerVersion(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	sessionID := "550e8400-e29b-41d4-a716-446655440000"

	a := dial(t, url, sessionID)
	defer a.Close()
	_, rawJoinedA := readTyped(t, a)
	var joinedA wire.Joined
	decodeJSON(t, rawJoinedA, &joinedA)
	if joinedA.ServerVersion != wire.ProtocolVersion {
		t.Fatalf("a: expected serverVersion %d, got %d", wire.ProtocolVersion, joinedA.ServerVersion)
	}

	b := dial(t, url, sessionID)
	defer b.Close()
	_, rawJoinedB := readTyped(t, b)
	var joinedB wire.Joined
	decodeJSON(t, rawJoinedB, &joinedB)
	if joinedB.ServerVersion != wire.ProtocolVersion {
		t.Fatalf("b: expected serverVersion %d, got %d", wire.ProtocolVersion, joinedB.ServerVersion)
	}
	// The membership is the roster's to state, and joined says nothing
	// about it: a count there was a second way to say the same thing, and
	// its absence decoded as zero.
	if strings.Contains(string(rawJoinedB), "peerCount") {
		t.Fatalf("expected no peerCount on joined, got: %s", rawJoinedB)
	}
}

func TestConnectWithoutVersionQueryParamStillWorks(t *testing.T) {
	// No "?v=" at all - simulates an older client, or any plain websocket
	// client that doesn't know about version exchange. Must be treated as
	// v1 and must not be rejected.
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	c, _, err := websocket.DefaultDialer.Dial(url+"/550e8400-e29b-41d4-a716-446655440000", nil)
	if err != nil {
		t.Fatalf("dial without version param should still succeed: %v", err)
	}
	defer c.Close()
	typ, _ := readTyped(t, c)
	if typ != wire.TypeJoined {
		t.Fatalf("expected joined, got %s", typ)
	}
}

func TestConnectWithVersionQueryParamAlsoWorks(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	c, _, err := websocket.DefaultDialer.Dial(url+"/550e8400-e29b-41d4-a716-446655440000?v=1", nil)
	if err != nil {
		t.Fatalf("dial with version param should succeed: %v", err)
	}
	defer c.Close()
	typ, _ := readTyped(t, c)
	if typ != wire.TypeJoined {
		t.Fatalf("expected joined, got %s", typ)
	}
}

func TestDirectedMessageGoesOnlyToTarget(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MCP_HUB_LOG_DIR", dir)

	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	sessionID := "550e8400-e29b-41d4-a716-446655440000"

	a := dial(t, url, sessionID)
	defer a.Close()
	readTyped(t, a) // a: joined
	readTyped(t, a) // a: the roster

	b := dial(t, url, sessionID)
	defer b.Close()
	_, rawJoinedB := readTyped(t, b) // b: joined
	var joinedB wire.Joined
	decodeJSON(t, rawJoinedB, &joinedB)
	readTyped(t, b) // b: the roster (names a)
	readTyped(t, a) // a: the roster again, now naming b

	c := dial(t, url, sessionID)
	defer c.Close()
	readTyped(t, c) // c: joined
	readTyped(t, c) // c: the roster (names a and b)
	readTyped(t, a) // a: the roster again, now naming c
	readTyped(t, b) // b: peerJoined for c

	// a sends a private message to b only.
	a.WriteJSON(wire.NewOutgoingDirectedMsg("just for you", joinedB.PeerID))

	typ, raw := readTyped(t, b)
	if typ != wire.TypeMsg {
		t.Fatalf("b: expected msg, got %s", typ)
	}
	var m wire.Msg
	decodeJSON(t, raw, &m)
	if m.Text != "just for you" || !m.Private {
		t.Fatalf("unexpected directed msg: %+v", m)
	}

	// c must never see it: send a broadcast afterward and confirm it's the
	// first thing c reads (i.e. nothing private was queued ahead of it).
	a.WriteJSON(wire.NewOutgoingMsg("broadcast after private"))
	typ, raw = readTyped(t, c)
	if typ != wire.TypeMsg {
		t.Fatalf("c: expected msg, got %s", typ)
	}
	var m2 wire.Msg
	decodeJSON(t, raw, &m2)
	if m2.Text != "broadcast after private" || m2.Private {
		t.Fatalf("c appears to have received the private message: %+v", m2)
	}

	data, err := os.ReadFile(dir + "/" + sessionID + ".log")
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	if !strings.Contains(string(data), "just for you") || !strings.Contains(string(data), "->") {
		t.Fatalf("log missing directed entry: %s", data)
	}
}

func TestDirectedMessageToUnknownPeerReturnsErrorToSender(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	sessionID := "550e8400-e29b-41d4-a716-446655440000"

	a := dial(t, url, sessionID)
	defer a.Close()
	readTyped(t, a) // a: joined
	readTyped(t, a) // a: the roster

	a.WriteJSON(wire.NewOutgoingDirectedMsg("hello?", "00000000-0000-0000-0000-000000000000"))
	typ, _ := readTyped(t, a)
	if typ != wire.TypeError {
		t.Fatalf("expected error for unknown target, got %s", typ)
	}
}

func TestDeadPeerIsDroppedViaPingPongTimeout(t *testing.T) {
	origPeriod, origWait, origWriteWait := pingPeriod, pongWait, writeWait
	pingPeriod = 30 * time.Millisecond
	pongWait = 100 * time.Millisecond
	writeWait = 30 * time.Millisecond
	defer func() { pingPeriod, pongWait, writeWait = origPeriod, origWait, origWriteWait }()

	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	sessionID := "550e8400-e29b-41d4-a716-446655440000"

	a := dial(t, url, sessionID)
	defer a.Close()
	readTyped(t, a) // a: joined
	readTyped(t, a) // a: the roster

	b := dial(t, url, sessionID)
	defer b.Close()
	readTyped(t, b) // b: joined
	readTyped(t, a) // a: the roster again, now naming b

	// b never reads again, so it never responds to the server's pings. The
	// server should give up on it once pongWait elapses, and a should be
	// re-sent a roster without b in it as a result.
	typ, raw := readTyped(t, a)
	if typ != wire.TypeRoster {
		t.Fatalf("expected the roster after b's ping/pong keepalive times out, got %s", typ)
	}
	var r wire.Roster
	decodeJSON(t, raw, &r)
	if len(r.Members) != 1 {
		t.Fatalf("expected b to be gone from the re-sent roster, got %+v", r)
	}
}

func TestInvalidSessionIDRejectedBeforeUpgrade(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	_, resp, err := websocket.DefaultDialer.Dial(url+"/not-a-uuid", nil)
	if err == nil {
		t.Fatal("expected the handshake to fail for an invalid sessionId")
	}
	if resp == nil || resp.StatusCode != http.StatusBadRequest {
		status := "<nil response>"
		if resp != nil {
			status = resp.Status
		}
		t.Fatalf("expected HTTP 400 before any websocket upgrade, got: %s", status)
	}
}

const testAgePublicKey = "age1scdm7mae5t68c9ch0sqfzlusqyflpgxlrgk3zwl44zwl9vvq2guqtdv4fk"

func TestInvalidAgePublicKeyRejectedBeforeUpgrade(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	_, resp, err := websocket.DefaultDialer.Dial(
		url+"/550e8400-e29b-41d4-a716-446655440000?agePublicKey=not-a-key", nil)
	if err == nil {
		t.Fatal("expected the handshake to fail for a malformed agePublicKey")
	}
	if resp == nil || resp.StatusCode != http.StatusBadRequest {
		status := "<nil response>"
		if resp != nil {
			status = resp.Status
		}
		t.Fatalf("expected HTTP 400 before any websocket upgrade, got: %s", status)
	}
}

func TestOverlongReconnectSecretRejectedBeforeUpgrade(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	_, resp, err := websocket.DefaultDialer.Dial(
		url+"/550e8400-e29b-41d4-a716-446655440000?reconnectSecret="+strings.Repeat("x", MaxReconnectSecretRunes+1), nil)
	if err == nil {
		t.Fatal("expected the handshake to fail for an overlong reconnectSecret")
	}
	if resp == nil || resp.StatusCode != http.StatusBadRequest {
		status := "<nil response>"
		if resp != nil {
			status = resp.Status
		}
		t.Fatalf("expected HTTP 400 before any websocket upgrade, got: %s", status)
	}
}

func TestJoinedEchoesSanitizedNameAndValidAgePublicKey(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")

	c, _, err := websocket.DefaultDialer.Dial(
		url+"/550e8400-e29b-41d4-a716-446655440000?name=Alice%0Afake+line&agePublicKey="+testAgePublicKey, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	_, raw := readTyped(t, c)
	var joined wire.Joined
	decodeJSON(t, raw, &joined)
	if joined.Name != "Alicefake line" {
		t.Fatalf("expected the newline stripped from the name, got %q", joined.Name)
	}
	if joined.AgePublicKey != testAgePublicKey {
		t.Fatalf("got AgePublicKey %q, want %q", joined.AgePublicKey, testAgePublicKey)
	}
}

func TestPeerJoinedCarriesNameAndAgePublicKeyToOtherPeers(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	sessionID := "550e8400-e29b-41d4-a716-446655440000"

	a := dial(t, url, sessionID)
	defer a.Close()
	readTyped(t, a) // a: joined
	readTyped(t, a) // a: the roster

	b, _, err := websocket.DefaultDialer.Dial(
		url+"/"+sessionID+"?name=Alice&agePublicKey="+testAgePublicKey, nil)
	if err != nil {
		t.Fatalf("dial b: %v", err)
	}
	defer b.Close()
	readTyped(t, b) // b: joined

	_, raw := readTyped(t, a) // a: the roster again, now naming b
	var r wire.Roster
	decodeJSON(t, raw, &r)
	var bEntry wire.RosterMember
	for _, m := range r.Members {
		if m.Name != "" {
			bEntry = m
		}
	}
	if bEntry.Name != "Alice" || bEntry.AgePublicKey != testAgePublicKey {
		t.Fatalf("expected a to be told b's name/agePublicKey, got %+v", r.Members)
	}
}

func TestReconnectingWithSameReconnectSecretReusesPeerID(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MCP_HUB_LOG_DIR", dir)

	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	sessionID := "550e8400-e29b-41d4-a716-446655440000"
	const secret = "super-secret-reconnect-token"

	// another peer stays connected throughout, so the session (and its
	// secret memory) survives first's departure instead of being torn down.
	other := dial(t, url, sessionID)
	defer other.Close()
	readTyped(t, other) // other: joined
	readTyped(t, other) // other: the roster

	first, _, err := websocket.DefaultDialer.Dial(
		url+"/"+sessionID+"?reconnectSecret="+secret, nil)
	if err != nil {
		t.Fatalf("dial first: %v", err)
	}
	_, raw := readTyped(t, first)
	var joinedFirst wire.Joined
	decodeJSON(t, raw, &joinedFirst)
	readTyped(t, other) // other: peerJoined for first
	first.Close()
	readTyped(t, other) // other: peerLeft for first — by now first is fully deregistered

	second, _, err := websocket.DefaultDialer.Dial(
		url+"/"+sessionID+"?reconnectSecret="+secret, nil)
	if err != nil {
		t.Fatalf("dial second: %v", err)
	}
	defer second.Close()
	_, raw = readTyped(t, second)
	var joinedSecond wire.Joined
	decodeJSON(t, raw, &joinedSecond)

	if joinedSecond.PeerID != joinedFirst.PeerID {
		t.Fatalf("expected reconnecting with the same reconnectSecret to reuse peerID %q, got %q",
			joinedFirst.PeerID, joinedSecond.PeerID)
	}
}

// TestReconnectingWithSameReconnectSecretWhileStillLiveSupersedes is the
// end-to-end counterpart to hubsession's own supersede tests: a second
// connection presenting the same reconnectSecret while the first is still
// live must take over its peerId (not get a fresh, unrelated one) and the
// first connection must actually be closed server-side with
// hubsession.SupersededCloseCode, not just silently forgotten while its
// own socket still thinks it's connected.
func TestReconnectingWithSameReconnectSecretWhileStillLiveSupersedes(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	sessionID := "550e8400-e29b-41d4-a716-446655440000"
	const secret = "super-secret-reconnect-token"

	first, _, err := websocket.DefaultDialer.Dial(url+"/"+sessionID+"?reconnectSecret="+secret, nil)
	if err != nil {
		t.Fatalf("dial first: %v", err)
	}
	defer first.Close()
	_, raw := readTyped(t, first)
	var joinedFirst wire.Joined
	decodeJSON(t, raw, &joinedFirst)
	readTyped(t, first) // first: the roster (empty — no other peers yet)

	second, _, err := websocket.DefaultDialer.Dial(url+"/"+sessionID+"?reconnectSecret="+secret, nil)
	if err != nil {
		t.Fatalf("dial second: %v", err)
	}
	defer second.Close()
	_, raw = readTyped(t, second)
	var joinedSecond wire.Joined
	decodeJSON(t, raw, &joinedSecond)

	if joinedSecond.PeerID != joinedFirst.PeerID {
		t.Fatalf("expected the second connection to supersede and reclaim peerID %q, got %q",
			joinedFirst.PeerID, joinedSecond.PeerID)
	}

	first.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = first.ReadMessage()
	closeErr, ok := err.(*websocket.CloseError)
	if !ok {
		t.Fatalf("expected the superseded first connection to receive a close frame, got err=%v", err)
	}
	if closeErr.Code != hubsession.SupersededCloseCode {
		t.Fatalf("expected close code %d, got %d", hubsession.SupersededCloseCode, closeErr.Code)
	}
}

// TestObservingAgePublicKeyDoesNotAllowImpersonation is a security
// regression test at the HTTP/websocket layer: agePublicKey is broadcast to
// every other peer (see TestPeerJoinedCarriesNameAndAgePublicKeyToOtherPeers),
// so an "impersonator" who merely saw it on the wire — without knowing
// first's reconnectSecret — must not be able to reclaim first's peerId by
// presenting that same agePublicKey.
func TestObservingAgePublicKeyDoesNotAllowImpersonation(t *testing.T) {
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	sessionID := "550e8400-e29b-41d4-a716-446655440000"

	other := dial(t, url, sessionID)
	defer other.Close()
	readTyped(t, other) // other: joined
	readTyped(t, other) // other: the roster

	first, _, err := websocket.DefaultDialer.Dial(
		url+"/"+sessionID+"?agePublicKey="+testAgePublicKey, nil)
	if err != nil {
		t.Fatalf("dial first: %v", err)
	}
	_, raw := readTyped(t, first)
	var joinedFirst wire.Joined
	decodeJSON(t, raw, &joinedFirst)
	readTyped(t, other) // other: peerJoined for first (this is what "leaks" the key)
	first.Close()
	readTyped(t, other) // other: peerLeft for first

	impersonator, _, err := websocket.DefaultDialer.Dial(
		url+"/"+sessionID+"?agePublicKey="+testAgePublicKey, nil)
	if err != nil {
		t.Fatalf("dial impersonator: %v", err)
	}
	defer impersonator.Close()
	_, raw = readTyped(t, impersonator)
	var joinedImpersonator wire.Joined
	decodeJSON(t, raw, &joinedImpersonator)

	if joinedImpersonator.PeerID == joinedFirst.PeerID {
		t.Fatal("agePublicKey alone must never grant peerId reuse — it's broadcast to every peer, so this would allow impersonation")
	}
}

func decodeJSON(t *testing.T, raw []byte, v any) {
	t.Helper()
	if err := jsonUnmarshal(raw, v); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
}

func dialWithSystemID(t *testing.T, base, sessionID, systemID string) *websocket.Conn {
	t.Helper()
	c, _, err := websocket.DefaultDialer.Dial(base+"/"+sessionID, http.Header{wire.SystemIDHeader: {systemID}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return c
}

// readUntilRoster returns the raw frames up to and including the next
// roster that names want members.
func readUntilRoster(t *testing.T, c *websocket.Conn, want int) (frames [][]byte, roster wire.Roster) {
	t.Helper()
	for i := 0; i < 10; i++ {
		typ, raw := readTyped(t, c)
		frames = append(frames, raw)
		if typ == wire.TypeRoster {
			roster = wire.Roster{}
			if err := json.Unmarshal(raw, &roster); err != nil {
				t.Fatal(err)
			}
			if len(roster.Members) == want {
				return frames, roster
			}
		}
	}
	t.Fatal("no roster arrived")
	return nil, wire.Roster{}
}

func TestTheSystemIDNeverLeavesTheServer(t *testing.T) {
	t.Setenv("MCP_HUB_LOG_DIR", t.TempDir())
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	sessionID := "550e8400-e29b-41d4-a716-446655440000"
	value := "SameMachineSameUser_0123456789"

	a := dialWithSystemID(t, url, sessionID, value)
	defer a.Close()
	aFrames, _ := readUntilRoster(t, a, 1)
	b := dialWithSystemID(t, url, sessionID, value)
	defer b.Close()
	bFrames, bRoster := readUntilRoster(t, b, 2)
	more, aRoster := readUntilRoster(t, a, 2)
	aFrames = append(aFrames, more...)

	for _, f := range append(aFrames, bFrames...) {
		if strings.Contains(string(f), value) {
			t.Fatalf("a frame carries the system id: %s", f)
		}
	}
	var joined wire.Joined
	json.Unmarshal(aFrames[0], &joined)
	if joined.Features != nil {
		t.Fatalf("joined declares features, which would make every undeclared one refused: %s", aFrames[0])
	}
	for _, tc := range []struct {
		r    wire.Roster
		self string
	}{{aRoster, joined.PeerID}, {bRoster, ""}} {
		local := 0
		for _, m := range tc.r.Members {
			if m.Local {
				local++
				if m.PeerID == tc.self {
					t.Fatalf("the receiver is marked local to itself: %+v", tc.r)
				}
			}
		}
		if local != 1 {
			t.Fatalf("want exactly the other peer local, got %+v", tc.r)
		}
	}
}

func TestAMalformedSystemIDCountsAsAbsent(t *testing.T) {
	t.Setenv("MCP_HUB_LOG_DIR", t.TempDir())
	srv := httptest.NewServer(NewHandler())
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	sessionID := "550e8400-e29b-41d4-a716-446655440000"

	a := dialWithSystemID(t, url, sessionID, "short")
	defer a.Close()
	readUntilRoster(t, a, 1)
	b := dialWithSystemID(t, url, sessionID, "short")
	defer b.Close()
	_, r := readUntilRoster(t, b, 2)
	for _, m := range r.Members {
		if m.Local {
			t.Fatalf("a malformed value made a peer local: %+v", r)
		}
	}
}
