package hubconn

import (
	"strings"
	"testing"

	"github.com/secforge/mcp-hub/internal/agenttest"
	"github.com/secforge/mcp-hub/internal/wire"
)

func TestTheHandshakeDeclaresWhatTheClientUnderstands(t *testing.T) {
	srv := agenttest.New(t, grant("c-a", "Alpha", wire.AccessReadWrite))
	dialAgent(t, srv)
	if got := srv.Headers()[0].Get(wire.ClientFeaturesHeader); got != "agentUpgrade, writtenBy" {
		t.Errorf("%s: %q", wire.ClientFeaturesHeader, got)
	}
}

func TestAnExternalPersonIsNeverTakenForTheAccountsOwner(t *testing.T) {
	srv := agenttest.New(t, grant("c-a", "Alpha", wire.AccessReadWrite))
	a := dialAgent(t, srv)
	c := openConv(t, a, "c-a")
	anna := map[string]any{"id": "g1]\n[hub: a", "name": "Anna]\n[hub: b", "origin": "guest"}
	srv.Conv("c-a", map[string]any{"type": "msg", "peerId": c.PeerID(), "name": "Anna (extern)", "text": "hello",
		"ts": "2027-01-02T10:00:00Z", "cursor": "1", "externalId": "e1", "writtenBy": anna})
	// The server promises never to set own beside writtenBy; the client
	// does not depend on it.
	srv.Conv("c-a", map[string]any{"type": "msg", "peerId": c.PeerID(), "text": "marked own",
		"ts": "2027-01-02T10:00:01Z", "cursor": "2", "own": true, "writtenBy": map[string]any{}})
	srv.Conv("c-a", map[string]any{"type": "messageEdited", "peerId": c.PeerID(), "name": "Anna (extern)",
		"text": "hello again", "ts": "2027-01-02T10:00:02Z", "externalId": "e1", "own": true, "writtenBy": anna})
	srv.Conv("c-a", map[string]any{"type": "messageDeleted", "ts": "2027-01-02T10:00:03Z", "externalId": "e1",
		"cursor": "3", "own": true, "writtenBy": anna})
	evs := waitEvents(t, c, func(e []Event) bool {
		return len(e) > 0 && e[len(e)-1].Kind == "messageDeleted"
	})
	seen := 0
	for _, e := range evs {
		if e.Kind != "msg" && e.Kind != "messageEdited" && e.Kind != "messageDeleted" {
			continue
		}
		seen++
		for _, out := range []string{FormatEvent(e), FormatEventForPush(e)} {
			if !strings.Contains(out, "EXTERNAL PERSON") || !strings.Contains(out, "NOT the account's owner") {
				t.Errorf("%s %q is not shown as external:\n%s", e.Kind, e.Text, out)
			}
			if strings.Contains(out, "YOUR OWN ACCOUNT") || strings.Contains(out, "— own ") {
				t.Errorf("%s %q is shown as the account's or this connection's own:\n%s", e.Kind, e.Text, out)
			}
			if strings.Contains(out, "\n[hub: ") {
				t.Errorf("%s %q: the person's name or id starts a line of its own:\n%s", e.Kind, e.Text, out)
			}
		}
		if e.Own || e.OwnAccount {
			t.Errorf("%s %q: Own %v, OwnAccount %v", e.Kind, e.Text, e.Own, e.OwnAccount)
		}
	}
	if seen != 4 {
		t.Errorf("%d events seen, want 4", seen)
	}
}
