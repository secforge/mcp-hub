package cmdagent

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const (
	alice    = "11111111-1111-4111-8111-111111111111"
	bob      = "22222222-2222-4222-8222-222222222222"
	operator = "00000000-0000-0000-0000-000000000000"
)

type object = map[string]any

func ruleObject(name, match string, senders []string, steps ...[]string) object {
	return object{"name": name, "match": match, "senders": senders, "commands": steps}
}

func configObject(rules ...object) object {
	return object{"link": "wss://hub.example/agent/join#secret-token", "project": "/tmp", "rules": rules}
}

func writeConfig(t *testing.T, v any, mode os.FileMode) string {
	t.Helper()
	raw, ok := v.(string)
	if !ok {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		raw = string(b)
	}
	path := filepath.Join(t.TempDir(), "serve.json")
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func mustLoad(t *testing.T, v any) *Config {
	t.Helper()
	cfg, err := Load(writeConfig(t, v, 0o600))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestLoadDefaults(t *testing.T) {
	cfg := mustLoad(t, configObject(ruleObject("switch", `/c (\w+)`, []string{alice}, []string{"c", "{1}"})))
	r := cfg.Rules[0]
	if r.Timeout != 30*time.Second || r.Dir != "/tmp" {
		t.Fatalf("timeout %v, dir %q", r.Timeout, r.Dir)
	}
	o := ruleObject("switch", "x", []string{"*"}, []string{"c"})
	o["timeout"], o["dir"] = "60m", "/"
	r = mustLoad(t, configObject(o)).Rules[0]
	if r.Timeout != time.Hour || r.Dir != "/" {
		t.Fatalf("timeout %v, dir %q", r.Timeout, r.Dir)
	}
}

func TestLoadRefuses(t *testing.T) {
	good := func() object { return ruleObject("switch", `/c (\w+)`, []string{alice}, []string{"c", "{1}"}) }
	with := func(k string, v any) object { o := good(); o[k] = v; return configObject(o) }
	without := func(k string) object { o := good(); delete(o, k); return configObject(o) }
	top := func(k string, v any) object { o := configObject(good()); o[k] = v; return o }
	for name, c := range map[string]struct {
		cfg  any
		want string
	}{
		"unknown field":      {top("conversations", []string{"x"}), "conversations"},
		"unknown rule field": {with("command", "x"), "command"},
		"unknown format":     {with("format", "html"), "format"},
		"encrypted, no key":  {top("encryptedOnly", true), "keyFiles"},
		"trailing data":      {`{"link":"a#b","project":"/tmp"} {}`, "after"},
		"no link":            {top("link", ""), "link"},
		"no credential":      {top("link", "wss://hub.example/agent/join"), "link"},
		"relative project":   {top("project", "x"), "project"},
		"no rules":           {configObject(), "rules"},
		"empty name":         {with("name", ""), "name"},
		"duplicate name":     {configObject(good(), good()), "switch"},
		"bad regex":          {with("match", "("), "switch"},
		"empty regex":        {with("match", ""), "switch"},
		"no senders":         {without("senders"), "switch"},
		"empty senders":      {with("senders", []string{}), "switch"},
		"star and id":        {with("senders", []string{"*", alice}), "switch"},
		"not a peer id":      {with("senders", []string{"Alice Smith"}), "Alice Smith"},
		"no commands":        {without("commands"), "switch"},
		"empty step":         {with("commands", [][]string{{}}), "switch"},
		"empty program":      {with("commands", [][]string{{""}}), "switch"},
		"program from text":  {with("commands", [][]string{{"{1}"}}), "switch"},
		"missing group":      {with("commands", [][]string{{"c", "{2}"}}), "{2}"},
		"relative dir":       {with("dir", "x"), "switch"},
		"zero timeout":       {with("timeout", "0s"), "switch"},
		"long timeout":       {with("timeout", "61m"), "switch"},
		"bad timeout":        {with("timeout", "soon"), "switch"},
		"missing key file":   {top("keyFiles", []string{"/nonexistent/x.key"}), "x.key"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Load(writeConfig(t, c.cfg, 0o600))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want it to name %q", err, c.want)
			}
			if strings.Contains(err.Error(), "secret-token") {
				t.Fatalf("the error shows the link: %v", err)
			}
		})
	}
	_, err := Load(writeConfig(t, configObject(good()), 0o644))
	if err == nil || !strings.Contains(err.Error(), "chmod 600") {
		t.Fatalf("a config others can read: err = %v", err)
	}
}

func steps(m *Match) [][]string {
	if m == nil {
		return nil
	}
	return m.Steps
}

func TestFindMatchesTheWholeMessage(t *testing.T) {
	cfg := mustLoad(t, configObject(
		ruleObject("switch", `/c (\w+)`, []string{"*"}, []string{"c", "{1}"}),
		ruleObject("either", `a|b`, []string{"*"}, []string{"e", "{0}"})))
	for text, want := range map[string][][]string{
		"/c mon": {{"c", "mon"}}, " /c mon\n": {{"c", "mon"}}, "a": {{"e", "a"}},
		"x /c mon": nil, "/c mon now": nil, "/c mon\nrm": nil, "ab": nil, "": nil,
		"switch: exit 0, 0.4s\n/c mon": nil,
	} {
		m, denied := cfg.Find(text, alice)
		if !reflect.DeepEqual(steps(m), want) || denied != "" {
			t.Errorf("%q: steps %v, denied %q; want %v", text, steps(m), denied, want)
		}
	}
}

func TestFindSenders(t *testing.T) {
	cfg := mustLoad(t, configObject(ruleObject("switch", `x`, []string{alice, operator}, []string{"c"})))
	for sender, ok := range map[string]bool{alice: true, operator: true, bob: false, "": false} {
		m, denied := cfg.Find("x", sender)
		if (m != nil) != ok || (denied == "switch") == ok {
			t.Errorf("%q: match %v, denied %q", sender, m, denied)
		}
	}
	cfg = mustLoad(t, configObject(
		ruleObject("first", `x`, []string{alice}, []string{"one"}),
		ruleObject("second", `x`, []string{"*"}, []string{"two"})))
	if m, denied := cfg.Find("x", bob); m == nil || m.Rule.Name != "second" || denied != "" {
		t.Fatalf("match %v, denied %q", m, denied)
	}
}

func TestFindArguments(t *testing.T) {
	cfg := mustLoad(t, configObject(
		ruleObject("name", `n (\w+)`, []string{"*"}, []string{"c", "--name={1}", "{1}{1}"}, []string{"d", "{1}"}),
		ruleObject("option", `o (\S+)`, []string{"*"}, []string{"c", "{1}"}),
		ruleObject("rest", `r (.*?)( z)?`, []string{"*"}, []string{"c", "{1}", "{2}", "{x}"})))
	for text, want := range map[string][][]string{
		"n mon":          {{"c", "--name=mon", "monmon"}, {"d", "mon"}},
		"o -s":           {{"c", "-s"}},
		"r a b; $(id)":   {{"c", "a b; $(id)", "", "{x}"}},
		"r {2} {0} $1 z": {{"c", "{2} {0} $1", " z", "{x}"}},
	} {
		m, _ := cfg.Find(text, alice)
		if !reflect.DeepEqual(steps(m), want) {
			t.Errorf("%q: %q, want %q", text, steps(m), want)
		}
	}
}
