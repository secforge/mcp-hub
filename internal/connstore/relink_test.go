package connstore

import "testing"

func TestRelinkMovesAnAgentAndEverythingStoredUnderIt(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	const p = "/proj"
	old, fresh := "wss://h/agent/join#old", "wss://h/agent/join#new&agent=a1"
	at := func(link string) Target { return Target{Project: p, Link: link} }
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(Upsert(at(old), Entry{PeerID: "a1", ReconnectSecret: "s", Agent: true, LocalName: "desk", Realm: "r"}))
	must(Upsert(at(old+"#c1"), Entry{PeerID: "p1", LocalName: "desk-one", KeyFile: "/k"}))
	must(SetCatchUp(at(old+"#c1"), CatchUpState{Cursor: "cur-1"}))
	must(Upsert(at("wss://h/hub/join#x"), Entry{LocalName: "x", MovedTo: &MovedTo{Agent: old, Conv: "c1"}}))
	must(Upsert(at(old+"x"), Entry{PeerID: "other"}))
	must(Upsert(Target{Project: "/elsewhere", Link: old}, Entry{PeerID: "a1", Agent: true}))

	must(Relink(p, old, fresh))

	if _, ok, _ := Get(at(old)); ok {
		t.Fatal("the old agent entry is still there")
	}
	if _, ok, _ := Get(at(old + "#c1")); ok {
		t.Fatal("the old conversation entry is still there")
	}
	a, ok, _ := Get(at(fresh))
	if !ok || a.ReconnectSecret != "s" || a.PeerID != "a1" || !a.Agent || a.LocalName != "desk" || a.Realm != "r" {
		t.Fatalf("agent entry not moved intact: %+v", a)
	}
	c, ok, _ := Get(at(fresh + "#c1"))
	if !ok || c.CatchUp.Cursor != "cur-1" || c.KeyFile != "/k" || c.LocalName != "desk-one" {
		t.Fatalf("conversation entry not moved intact: %+v", c)
	}
	if m, _, _ := Get(at("wss://h/hub/join#x")); m.MovedTo == nil || m.MovedTo.Agent != fresh {
		t.Fatalf("a link moved into the agent still points at the old link: %+v", m.MovedTo)
	}
	if _, ok, _ := Get(at(old + "x")); !ok {
		t.Fatal("an unrelated link sharing the prefix was moved")
	}
	if _, ok, _ := Get(Target{Project: "/elsewhere", Link: old}); !ok {
		t.Fatal("another project's entry was moved")
	}
}

func TestRelinkWithoutAnAgentChangesNothing(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	if err := Relink("/proj", "wss://h/agent/join#old", "wss://h/agent/join#new"); err == nil {
		t.Fatal("relinking nothing succeeded")
	}
}
