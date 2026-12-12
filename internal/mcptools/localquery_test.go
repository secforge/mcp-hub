package mcptools

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/hubenc"
	"github.com/secforge/mcp-hub/internal/wire"
)

// encReadServer serves an encrypted session whose history is texts, each
// sealed, at cursors c1, c2, …; it records the filters it was asked for.
func encReadServer(t *testing.T, texts []string) (link, keyFile string, filters func() []wire.Filter) {
	t.Helper()
	k, _ := hubenc.NewKey()
	keyFile = filepath.Join(t.TempDir(), "session.key")
	if err := os.WriteFile(keyFile, []byte(k+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	key, _ := hubenc.ParseKey(k)
	salt, _ := hubenc.NewSalt()
	check, _ := hubenc.Check(key, salt)
	sess, err := hubenc.Open(key, salt, check)
	if err != nil {
		t.Fatal(err)
	}
	const sender = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	var mu sync.Mutex
	var asked []wire.Filter
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		j := wire.NewJoined("550e8400-e29b-41d4-a716-446655440000", "", "")
		j.Encryption = &wire.Encryption{V: 1, Salt: salt, Check: check}
		j.Features = map[string]json.RawMessage{"messageAfter": json.RawMessage(`{"filters":["sender"]}`)}
		ws.WriteJSON(j)
		for {
			var m wire.MessageAfter
			if err := ws.ReadJSON(&m); err != nil {
				return
			}
			if m.Type != wire.TypeMessageAfter {
				continue
			}
			mu.Lock()
			asked = append(asked, m.Filter)
			mu.Unlock()
			anchor := wire.Anchor{At: m.At, Cursor: m.Cursor}
			next := 0
			if m.Cursor != "" {
				fmt.Sscanf(m.Cursor, "c%d", &next)
			}
			if next >= len(texts) {
				ws.WriteJSON(wire.NoMoreMessages{Type: wire.TypeNoMoreMessages, Answers: &anchor})
				continue
			}
			mid := fmt.Sprintf("mid-%d", next+1)
			n, ct, _ := sess.Seal([]byte(texts[next]), sender, mid, 0, hubenc.FieldText())
			b := hubenc.B64()
			ws.WriteJSON(wire.Msg{
				Type: wire.TypeMsg, PeerID: sender, Cursor: fmt.Sprintf("c%d", next+1),
				ExternalID: fmt.Sprintf("x%d", next+1), Historical: true, Answers: &anchor,
				Enc: &wire.Enc{V: 1, Mid: mid, Nonce: b.EncodeToString(n), Ct: b.EncodeToString(ct)},
			})
		}
	}))
	t.Cleanup(srv.Close)
	link = "ws" + strings.TrimPrefix(srv.URL, "http") + "/hub/join#enc-read-" + uniqueConvID()
	return link, keyFile, func() []wire.Filter {
		mu.Lock()
		defer mu.Unlock()
		return append([]wire.Filter(nil), asked...)
	}
}

func connectEncrypted(t *testing.T, link, keyFile string) *Hub {
	t.Helper()
	ctx := context.Background()
	hub := NewHub()
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"as": testConn, "link": link, "keyFile": keyFile}
	if res, err := hub.handleConnect(ctx, req); err != nil || res.IsError {
		t.Fatalf("connect: %v %s", err, textOf(res))
	}
	t.Cleanup(func() { hub.handleDisconnect(ctx, connReqFor(testConn)) })
	return hub
}

// The server cannot search ciphertext, so a query in an encrypted
// conversation never goes to it: this client reads, opens and keeps what
// matches, ignoring case.
func TestAQueryInAnEncryptedConversationIsSearchedHere(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	link, keyFile, asked := encReadServer(t, []string{
		"good morning", "the Release is out", "lunch?", "another release note", "bye"})
	hub := connectEncrypted(t, link, keyFile)

	res := readWith(t, hub, map[string]any{"after": "c0", "query": "release", "limit": 5})
	got := textOf(res)
	if res.IsError {
		t.Fatalf("refused: %s", got)
	}
	for _, want := range []string{"the Release is out", "another release note"} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q:\n%s", want, got)
		}
	}
	for _, unwanted := range []string{"good morning", "lunch?", "bye"} {
		if strings.Contains(got, unwanted) {
			t.Fatalf("a message without the query was shown (%q):\n%s", unwanted, got)
		}
	}
	if !strings.Contains(got, "FURTHER MATCHES") || strings.Contains(got, "WARNING") {
		t.Fatalf("the end is not reported as a filtered end:\n%s", got)
	}
	for _, f := range asked() {
		if f.Query != "" {
			t.Fatalf("the query went to the server: %+v", f)
		}
	}
}

// A search that reads its bound without a match says where it stopped,
// so the next call continues past what was searched.
func TestAnEncryptedSearchStopsAtItsBoundAndSaysWhere(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	prev := localScanMax
	localScanMax = 3
	defer func() { localScanMax = prev }()
	link, keyFile, _ := encReadServer(t, []string{"a", "b", "c", "d", "needle here"})
	hub := connectEncrypted(t, link, keyFile)

	got := textOf(readWith(t, hub, map[string]any{"after": "c0", "query": "needle"}))
	if !strings.Contains(got, "NOT A COMPLETE ANSWER") || !strings.Contains(got, "cursor c3 as after") {
		t.Fatalf("the bound is not said with where to continue:\n%s", got)
	}
	got = textOf(readWith(t, hub, map[string]any{"after": "c3", "query": "needle"}))
	if !strings.Contains(got, "needle here") {
		t.Fatalf("continuing did not find the match:\n%s", got)
	}
}
