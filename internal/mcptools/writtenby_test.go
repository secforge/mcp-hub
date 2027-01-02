package mcptools

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/wire"
)

func TestASearchHitByAnExternalPersonSaysSo(t *testing.T) {
	srv := searchServer(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	srv.OnSearch = func(q wire.Search) any {
		return map[string]any{"type": wire.TypeSearchResults, "id": q.ID, "items": []map[string]any{
			{"conv": "conv-1", "cursor": "c-1", "sender": "Anna (extern)", "snippet": "invoice",
				"writtenBy": json.RawMessage(`{"id":"g1","name":"Anna","origin":"guest"}`)}}}
	}
	h := NewHub()
	connectAgentForTest(t, h, srv)
	res, err := h.handleSearch(context.Background(), searchReq("desk", "invoice"))
	if err != nil || res.IsError {
		t.Fatalf("search: err=%v result=%s", err, textOf(res))
	}
	if out := textOf(res); !strings.Contains(out, "EXTERNAL PERSON") {
		t.Errorf("the hit is not shown as external:\n%s", out)
	}
}

func TestACompactReadMarksAnExternalPerson(t *testing.T) {
	out := compactReadText("c", 1, []hubconn.Event{{Kind: "msg", PeerID: "p", SenderName: "Anna (extern)", TS: "t",
		Text: "hello", WrittenBy: &wire.WrittenBy{Name: "Anna"}}})
	if !strings.Contains(out, "EXTERNAL PERSON") {
		t.Errorf("not marked:\n%s", out)
	}
}
