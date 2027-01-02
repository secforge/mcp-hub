//go:build !windows

package cmdagent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/secforge/mcp-hub/internal/agenttest"
	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/hubenc"
	"github.com/secforge/mcp-hub/internal/wire"
)

const wait = 10 * time.Second

func grant(conv string) wire.Assignment {
	return wire.Assignment{Conv: conv, Title: conv, Access: wire.AccessReadWrite}
}

// logBuffer is a log written by one goroutine and read by another.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type fixture struct {
	t        *testing.T
	srv      *agenttest.Server
	dir      string
	cfg      *Config
	log      *logBuffer
	replaced atomic.Bool
	cancel   context.CancelFunc
	done     chan error
}

// newFixture serves srv with a rule "run" that appends its argument to the
// file "runs" and prints it, a rule "slow" that runs until the file "go"
// exists, and extra.
func newFixture(t *testing.T, srv *agenttest.Server, keyFiles []string, extra ...object) *fixture {
	t.Helper()
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	dir := t.TempDir()
	rules := append([]object{
		ruleObject("run", `/run (\S+)`, []string{alice}, []string{"/bin/sh", "-c", `echo "$1" >> runs; echo "ran $1"`, "sh", "{1}"}),
		ruleObject("slow", `/slow`, []string{alice},
			[]string{"/bin/sh", "-c", `echo slow >> runs; while [ ! -e go ]; do sleep 0.05; done`},
			[]string{"/bin/sh", "-c", `echo second >> runs; echo done`}),
	}, extra...)
	c := configObject(rules...)
	c["link"], c["project"], c["keyFiles"] = srv.Link(), dir, keyFiles
	return &fixture{t: t, srv: srv, dir: dir, cfg: mustLoad(t, c), log: &logBuffer{}}
}

func (f *fixture) serve() *fixture {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	f.cancel, f.done = cancel, done
	go func() {
		done <- Serve(ctx, f.cfg, Options{Log: slog.New(slog.NewTextHandler(f.log, nil)),
			Replaced: f.replaced.Load, CheckEvery: 50 * time.Millisecond})
	}()
	f.t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(wait):
			f.t.Error("Serve did not end")
		}
		if f.t.Failed() {
			f.t.Logf("log:\n%s", f.log)
		}
	})
	return f
}

func (f *fixture) result() error {
	f.t.Helper()
	select {
	case err := <-f.done:
		f.done <- err
		return err
	case <-time.After(wait):
		f.t.Fatal("Serve did not return")
		return nil
	}
}

func (f *fixture) until(what string, cond func() bool) {
	f.t.Helper()
	for deadline := time.Now().Add(wait); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			f.t.Fatalf("timed out waiting: %s", what)
		}
	}
}

func (f *fixture) untilOpen(convs ...string) {
	f.t.Helper()
	for _, c := range convs {
		f.until(c+" is open", func() bool { return f.srv.IsOpen(c) })
	}
}

// untilServed waits longer than untilOpen: the first time, an encrypted
// conversation is opened without its key, closed and opened again.
func (f *fixture) untilServed(conv string) {
	f.t.Helper()
	f.until(conv+" is served", func() bool {
		return regexp.MustCompile(`msg=serving conversation=` + conv + `\b`).MatchString(f.log.String())
	})
}

func (f *fixture) runs() string {
	raw, _ := os.ReadFile(filepath.Join(f.dir, "runs"))
	return strings.Join(strings.Fields(string(raw)), ",")
}

func (f *fixture) letGo() {
	if err := os.WriteFile(filepath.Join(f.dir, "go"), nil, 0o600); err != nil {
		f.t.Fatal(err)
	}
}

type sent struct{ To, Text, Format string }

func (f *fixture) replies(conv string) []sent {
	var out []sent
	for _, fr := range f.srv.Frames(conv) {
		if fr.Type == "msg" {
			var s sent
			_ = json.Unmarshal(fr.Raw, &s)
			out = append(out, s)
		}
	}
	return out
}

func (f *fixture) untilReplies(conv string, n int) []sent {
	f.t.Helper()
	f.until("replies", func() bool { return len(f.replies(conv)) >= n })
	return f.replies(conv)
}

func (f *fixture) send(conv, peer, text string, change func(*wire.Msg)) {
	m := wire.NewBroadcastMsg(peer, text, time.Now().UTC().Format(time.RFC3339Nano), nil, "", "", nil)
	m.Cursor, m.ExternalID = "cur-x", "ext-"+uuid.NewString()
	if change != nil {
		change(&m)
	}
	f.srv.Conv(conv, m)
}

func TestServeRunsAndRepliesPrivately(t *testing.T) {
	f := newFixture(t, agenttest.New(t, grant("c1"), grant("c2")), nil).serve()
	f.untilOpen("c1", "c2")
	f.srv.Msg("c1", alice, "/run one", "cur-1")
	r := f.untilReplies("c1", 1)[0]
	if r.To != alice || !strings.HasPrefix(r.Text, "run: exit 0, ") || !strings.HasSuffix(r.Text, "s\nran one") {
		t.Errorf("reply %+v", r)
	}
	f.until("the message is confirmed", func() bool {
		for _, fr := range f.srv.Frames("c1") {
			if strings.Contains(string(fr.Raw), "cur-1") {
				return true
			}
		}
		return false
	})
	if f.runs() != "one" || len(f.replies("c2")) != 0 {
		t.Errorf("runs %q, replies elsewhere %v", f.runs(), f.replies("c2"))
	}
	f.cancel()
	if err := f.result(); err != nil {
		t.Errorf("stopped with %v", err)
	}
}

func TestServeIgnores(t *testing.T) {
	f := newFixture(t, agenttest.New(t, grant("c1")), nil,
		ruleObject("any", `/any`, []string{"*"}, []string{"/bin/sh", "-c", "echo any >> runs"})).serve()
	f.untilOpen("c1")
	f.send("c1", bob, "/run no", nil)
	f.send("c1", alice, "nothing", nil)
	f.send("c1", alice, "/run no", func(m *wire.Msg) { m.Historical = true })
	f.send("c1", alice, "/run no", func(m *wire.Msg) { m.Own = true })
	f.send("c1", "ffffffff-ffff-ffff-ffff-ffffffffffff", "/any", nil)
	f.send("c1", alice, "any: exit 0, 0.1s\n/any", nil)
	f.srv.Conv("c1", map[string]any{"type": "messageEdited", "peerId": alice, "text": "/run no", "externalId": "e"})
	f.srv.Msg("c1", bob, "/any", "cur-9")
	f.untilReplies("c1", 1)
	if got := f.replies("c1"); f.runs() != "any" || len(got) != 1 || got[0].To != bob {
		t.Errorf("runs %q, replies %v", f.runs(), got)
	}
	if l := f.log.String(); !strings.Contains(l, "not allowed") || !strings.Contains(l, bob) {
		t.Errorf("the refused sender is not logged:\n%s", l)
	}
}

func TestServeRuleIsBusy(t *testing.T) {
	f := newFixture(t, agenttest.New(t, grant("c1")), nil).serve()
	f.untilOpen("c1")
	f.srv.Msg("c1", alice, "/slow", "1")
	f.until("slow runs", func() bool { return f.runs() == "slow" })
	f.srv.Msg("c1", alice, "/slow", "2")
	if r := f.untilReplies("c1", 1)[0]; r.Text != "slow: already running" || r.To != alice {
		t.Errorf("reply %+v", r)
	}
	f.srv.Msg("c1", alice, "/run other", "3")
	f.untilReplies("c1", 2)
	f.letGo()
	if r := f.untilReplies("c1", 3)[2]; !strings.HasPrefix(r.Text, "slow: step 2 of 2 exit 0") {
		t.Errorf("reply %+v", r)
	}
	if f.runs() != "slow,other,second" {
		t.Errorf("runs %q", f.runs())
	}
}

func TestServeReconnects(t *testing.T) {
	f := newFixture(t, agenttest.New(t, grant("c1")), nil).serve()
	f.untilOpen("c1")
	f.srv.Msg("c1", alice, "/slow", "1")
	f.until("slow runs", func() bool { return f.runs() == "slow" })
	f.srv.Drop()
	f.until("a second dial", func() bool { return f.srv.Dials() == 2 })
	f.untilOpen("c1")
	f.letGo()
	f.until("the lost reply is logged", func() bool { return strings.Contains(f.log.String(), "reply not delivered") })
	f.srv.Msg("c1", alice, "/run again", "2")
	f.untilReplies("c1", 1)
	if f.runs() != "slow,second,again" {
		t.Errorf("runs %q", f.runs())
	}
	h := f.srv.Headers()
	if a, b := h[0].Get("Agent-Secret"), h[1].Get("Agent-Secret"); a == "" || a != b || h[1].Get("Agent-Id") != agenttest.AgentID {
		t.Errorf("identity changed: %q %q, id %q", a, b, h[1].Get("Agent-Id"))
	}
}

func TestServeReplaced(t *testing.T) {
	t.Run("idle", func(t *testing.T) {
		f := newFixture(t, agenttest.New(t, grant("c1")), nil).serve()
		f.untilOpen("c1")
		f.replaced.Store(true)
		if err := f.result(); !errors.Is(err, ErrReplaced) {
			t.Fatalf("ended with %v", err)
		}
	})
	t.Run("during a run", func(t *testing.T) {
		f := newFixture(t, agenttest.New(t, grant("c1")), nil).serve()
		f.untilOpen("c1")
		f.srv.Msg("c1", alice, "/slow", "1")
		f.until("slow runs", func() bool { return f.runs() == "slow" })
		f.replaced.Store(true)
		f.until("the restart is planned", func() bool { return strings.Contains(f.log.String(), "replaced") })
		f.srv.Msg("c1", alice, "/run no", "2")
		if r := f.untilReplies("c1", 1)[0]; r.Text != "run: restarting, try again" {
			t.Errorf("reply %+v", r)
		}
		f.letGo()
		if err := f.result(); !errors.Is(err, ErrReplaced) {
			t.Fatalf("ended with %v", err)
		}
		if r := f.untilReplies("c1", 2)[1]; !strings.HasSuffix(r.Text, "\ndone") || f.runs() != "slow,second" {
			t.Errorf("reply %+v, runs %q", r, f.runs())
		}
	})
	t.Run("while disconnected", func(t *testing.T) {
		srv := agenttest.New(t, grant("c1"))
		srv.RefuseDial = 502
		f := newFixture(t, srv, nil).serve()
		f.replaced.Store(true)
		if err := f.result(); !errors.Is(err, ErrReplaced) {
			t.Fatalf("ended with %v", err)
		}
	})
}

func encryption(t *testing.T) (keyFile string, enc *wire.Encryption) {
	t.Helper()
	text, err := hubenc.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	key, err := hubenc.ParseKey(text)
	if err != nil {
		t.Fatal(err)
	}
	salt, err := hubenc.NewSalt()
	if err != nil {
		t.Fatal(err)
	}
	check, err := hubenc.Check(key, salt)
	if err != nil {
		t.Fatal(err)
	}
	keyFile = filepath.Join(t.TempDir(), "k.key")
	if err := os.WriteFile(keyFile, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return keyFile, &wire.Encryption{V: 1, Salt: salt, Check: check}
}

func TestServeConversations(t *testing.T) {
	readOnly := grant("ro")
	readOnly.Access = wire.AccessRead
	srv := agenttest.New(t, grant("c1"), grant("c2"), readOnly, grant("sealed"), grant("foreign"))
	other, _ := encryption(t)
	fits, enc := encryption(t)
	_, unknown := encryption(t)
	srv.Encrypt("sealed", enc)
	srv.Encrypt("foreign", unknown)
	f := newFixture(t, srv, []string{other, fits}).serve()

	f.untilOpen("c1", "c2", "sealed")
	f.until("the conversation without a key is given up", func() bool {
		return strings.Contains(f.log.String(), "no key file fits") && !srv.IsOpen("foreign")
	})
	if srv.Opens("ro") != 0 {
		t.Error("the read-only conversation was opened")
	}

	srv.Assign(grant("late"))
	f.untilOpen("late")
	srv.Msg("late", alice, "/run late", "1")
	f.untilReplies("late", 1)

	srv.Revoke("c2", "removed")
	srv.CloseConv("c1", 1001, "going away", false)
	f.until("c1 is reopened", func() bool { return srv.Opens("c1") == 2 && srv.IsOpen("c1") })
	srv.Msg("c1", alice, "/run back", "2")
	f.untilReplies("c1", 1)
	if srv.Opens("c2") != 1 || srv.IsOpen("foreign") {
		t.Errorf("c2 opened %d times, foreign open %v", srv.Opens("c2"), srv.IsOpen("foreign"))
	}

	writable := grant("ro")
	srv.Change(writable)
	f.untilOpen("ro")
}

// A mirrored conversation has no private messages, so everyone in it would
// read the output.
func TestServeKeepsOutputOutOfAMirroredConversation(t *testing.T) {
	g := grant("teams")
	g.Kind = "group"
	f := newFixture(t, agenttest.New(t, g), nil).serve()
	f.untilOpen("teams")
	f.srv.Msg("teams", alice, "/run one", "1")
	r := f.untilReplies("teams", 1)[0]
	if r.To != "" || !strings.HasPrefix(r.Text, "run: exit 0, ") || strings.Contains(r.Text, "ran one") {
		t.Errorf("reply %+v", r)
	}
}

func TestServeStopsOnRefusal(t *testing.T) {
	srv := agenttest.New(t, grant("c1"))
	srv.RefuseDial = 403
	f := newFixture(t, srv, nil).serve()
	if err := f.result(); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("ended with %v", err)
	}
}

func TestServeRefusesASecondInstance(t *testing.T) {
	f := newFixture(t, agenttest.New(t, grant("c1")), nil).serve()
	f.untilOpen("c1")
	other := *f.cfg
	other.Project = t.TempDir()
	err := Serve(context.Background(), &other, Options{Log: slog.New(slog.DiscardHandler)})
	if err == nil || !strings.Contains(err.Error(), "already") {
		t.Fatalf("a second instance ended with %v", err)
	}
}

func TestServeLogsNoSecrets(t *testing.T) {
	f := newFixture(t, agenttest.New(t, grant("c1")), nil,
		ruleObject("hush", `/hush`, []string{alice}, []string{"/bin/sh", "-c", `echo class""ified; exit 4`})).serve()
	f.untilOpen("c1")
	f.srv.Msg("c1", alice, "/hush", "1")
	f.untilReplies("c1", 1)
	f.srv.Drop()
	f.until("a second dial", func() bool { return f.srv.Dials() == 2 })
	l := f.log.String()
	for _, want := range []string{"rule=hush", "sender=" + alice, "exit=4", "conversation=c1"} {
		if !strings.Contains(l, want) {
			t.Errorf("the log lacks %q", want)
		}
	}
	for _, secret := range []string{"agent-token", "classified"} {
		if strings.Contains(l, secret) {
			t.Errorf("the log shows %q", secret)
		}
	}
}

func TestServeStartsNothingWhileStopping(t *testing.T) {
	f := newFixture(t, agenttest.New(t, grant("c1")), nil).serve()
	f.untilOpen("c1")
	f.srv.Msg("c1", alice, "/slow", "1")
	f.until("slow runs", func() bool { return f.runs() == "slow" })
	f.cancel()
	f.srv.Msg("c1", alice, "/slow", "2")
	if err := f.result(); err != nil {
		t.Fatal(err)
	}
	if r := f.replies("c1"); f.runs() != "slow" || len(r) == 0 || !strings.HasPrefix(r[0].Text, "slow: step 1 of 2 killed, ") {
		t.Errorf("runs %q, replies %v", f.runs(), r)
	}
}

// In an encrypted conversation only what a participant sealed counts: the
// server could write anything else in anyone's name.
func TestServeIgnoresWhatIsNotSealed(t *testing.T) {
	srv := agenttest.New(t, grant("sealed"))
	keyFile, enc := encryption(t)
	srv.Encrypt("sealed", enc)
	f := newFixture(t, srv, []string{keyFile},
		ruleObject("all", `(?s).*`, []string{"*"}, []string{"/bin/sh", "-c", "echo all >> runs"})).serve()
	f.untilServed("sealed")
	f.send("sealed", alice, "/run forged", nil)
	f.send("sealed", alice, "", func(m *wire.Msg) {
		m.Enc = &wire.Enc{V: 1, Mid: "33333333-3333-4333-8333-333333333333", Nonce: "AAAAAAAAAAAAAAAA", Ct: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}
	})
	f.until("both are refused", func() bool { return strings.Count(f.log.String(), "not validly encrypted") == 2 })

	f.send("sealed", alice, "", sealed(t, keyFile, enc, "/run edited", 1))
	f.until("a sealed edit is refused", func() bool { return strings.Count(f.log.String(), "not validly encrypted") == 3 })
	f.send("sealed", alice, "", sealed(t, keyFile, enc, "/run sealed", 0))
	f.untilReplies("sealed", 1)
	if f.runs() != "sealed" {
		t.Errorf("runs %q", f.runs())
	}
}

// sealed makes a message carry text as alice would seal it, under one id
// per text.
func sealed(t *testing.T, keyFile string, enc *wire.Encryption, text string, rev int) func(*wire.Msg) {
	t.Helper()
	raw, err := hubenc.ReadKeyFile(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	session, err := hubenc.Open(raw, enc.Salt, enc.Check)
	if err != nil {
		t.Fatal(err)
	}
	mid := uuid.NewSHA1(uuid.NameSpaceURL, []byte(text)).String()
	nonce, ct, err := session.Seal([]byte(text), alice, mid, rev, hubenc.FieldText())
	if err != nil {
		t.Fatal(err)
	}
	return func(m *wire.Msg) {
		m.ExternalID = "ext-" + mid
		m.Enc = &wire.Enc{V: 1, Mid: mid, Rev: rev, Nonce: hubenc.B64().EncodeToString(nonce), Ct: hubenc.B64().EncodeToString(ct)}
	}
}

// A conversation once encrypted is never served in the clear, over
// restarts too.
func TestServeRefusesDroppedEncryption(t *testing.T) {
	srv := agenttest.New(t, grant("sealed"), grant("c1"))
	keyFile, enc := encryption(t)
	srv.Encrypt("sealed", enc)
	f := newFixture(t, srv, []string{keyFile}).serve()
	f.untilOpen("sealed", "c1")
	f.until("both served", func() bool { return strings.Count(f.log.String(), "msg=serving") == 2 })
	f.cancel()
	if err := f.result(); err != nil {
		t.Fatal(err)
	}
	srv.Encrypt("sealed", nil)
	f.serve()
	f.until("the conversation is refused", func() bool { return strings.Contains(f.log.String(), "no longer encrypted") })
	f.send("sealed", alice, "/run forged", nil)
	f.srv.Msg("c1", alice, "/run plain", "2")
	f.untilReplies("c1", 1)
	if f.runs() != "plain" {
		t.Errorf("runs %q", f.runs())
	}
}

func TestServeEncryptedOnly(t *testing.T) {
	srv := agenttest.New(t, grant("sealed"), grant("c1"))
	keyFile, enc := encryption(t)
	srv.Encrypt("sealed", enc)
	f := newFixture(t, srv, []string{keyFile})
	f.cfg.EncryptedOnly = true
	f.serve()
	f.untilServed("sealed")
	refused := func(n int) func() bool {
		return func() bool { return strings.Count(f.log.String(), "it is not encrypted") == n }
	}
	f.until("the plain conversation is refused", refused(1))
	// One the server adds later is no different.
	srv.Assign(grant("c2"))
	f.until("the new one is refused", refused(2))
	f.srv.Msg("c1", alice, "/run plain", "1")
	f.srv.Msg("c2", alice, "/run added", "2")
	f.send("sealed", alice, "", sealed(t, keyFile, enc, "/run sealed", 0))
	f.untilReplies("sealed", 1)
	if f.runs() != "sealed" || len(f.replies("c1")) != 0 || len(f.replies("c2")) != 0 {
		t.Errorf("runs %q", f.runs())
	}
}

func TestServeRunsAMessageOnce(t *testing.T) {
	srv := agenttest.New(t, grant("sealed"), grant("c1"))
	keyFile, enc := encryption(t)
	srv.Encrypt("sealed", enc)
	f := newFixture(t, srv, []string{keyFile}).serve()
	again := func(conv string, change func(*wire.Msg), text string) {
		t.Helper()
		before := strings.Count(f.log.String(), "delivered again")
		f.send(conv, alice, text, change)
		f.until("the repeat is refused", func() bool { return strings.Count(f.log.String(), "delivered again") == before+1 })
	}
	seal := sealed(t, keyFile, enc, "/run one", 0)
	// The id the server gives a message is its own to change.
	moved := func(m *wire.Msg) { seal(m); m.ExternalID = "ext-other" }
	f.untilServed("sealed")
	f.untilOpen("c1")
	f.send("sealed", alice, "", seal)
	f.untilReplies("sealed", 1)
	f.srv.Msg("c1", alice, "/run two", "2")
	f.untilReplies("c1", 1)
	again("sealed", seal, "")
	again("c1", func(m *wire.Msg) { m.ExternalID = "ext-2" }, "/run two")

	f.srv.Drop()
	f.until("a second dial", func() bool { return f.srv.Dials() == 2 })
	f.untilOpen("sealed", "c1")
	again("sealed", moved, "")

	f.cancel()
	if err := f.result(); err != nil {
		t.Fatal(err)
	}
	f.serve()
	f.until("a third dial", func() bool { return f.srv.Dials() == 3 })
	f.untilOpen("sealed", "c1")
	again("sealed", seal, "")

	// The same session under another handle, which is the server's to give.
	srv.Encrypt("alias", enc)
	srv.Assign(grant("alias"))
	f.untilServed("alias")
	again("alias", seal, "")
	if f.runs() != "one,two" {
		t.Errorf("runs %q", f.runs())
	}
}

// The server's message ids are kept over restarts, so none may spoil the
// file they are kept in.
func TestServeSurvivesHostileMessageIDs(t *testing.T) {
	f := newFixture(t, agenttest.New(t, grant("c1")), nil).serve()
	f.untilOpen("c1")
	for i, id := range []string{strings.Repeat("x", 200_000), "line\nbreak"} {
		f.send("c1", alice, "/run "+strconv.Itoa(i), func(m *wire.Msg) { m.ExternalID = id })
		f.untilReplies("c1", i+1)
	}
	f.cancel()
	if err := f.result(); err != nil {
		t.Fatal(err)
	}
	f.serve()
	f.until("a second dial", func() bool { return f.srv.Dials() == 2 })
	f.untilOpen("c1")
	f.send("c1", alice, "/run no", func(m *wire.Msg) { m.ExternalID = "line\nbreak" })
	f.until("the repeat is refused", func() bool { return strings.Contains(f.log.String(), "delivered again") })
	if f.runs() != "0,1" {
		t.Errorf("runs %q", f.runs())
	}
}

// Two command agents in a mirrored conversation both see each other's
// status lines.
func TestServeIgnoresStatusLines(t *testing.T) {
	g := grant("teams")
	g.Kind = "group"
	f := newFixture(t, agenttest.New(t, g), nil,
		ruleObject("all", `(?s).+`, []string{"*"}, []string{"/bin/sh", "-c", `echo "$1" >> runs`, "sh", "{0}"})).serve()
	f.untilOpen("teams")
	for i, text := range []string{"run: exit 0, 0.1s", "x: step 2 of 3 exit 1, 10.0s (output not shown: this conversation has no private messages)",
		"x: timed out after 30s", "x: killed, 0.1s", "x: could not start: no", "x: already running", "x: restarting, try again"} {
		f.srv.Msg("teams", bob, text, strconv.Itoa(i))
	}
	f.srv.Msg("teams", bob, "exit 0", "last")
	f.untilReplies("teams", 1)
	if f.runs() != "exit,0" {
		t.Errorf("runs %q", f.runs())
	}
}

// A dial given up at the stop may still succeed, when the next process has
// the link and its stored identity.
func TestServeStoresNothingAfterItEnded(t *testing.T) {
	srv := agenttest.New(t, grant("c1"))
	srv.HoldDial = make(chan struct{})
	f := newFixture(t, srv, nil).serve()
	f.until("a dial", func() bool { return len(srv.Headers()) == 1 })
	f.cancel()
	if err := f.result(); err != nil {
		t.Fatal(err)
	}
	store := filepath.Join(connstore.Dir(), "state.json")
	before, err := os.ReadFile(store)
	if err != nil {
		t.Fatal(err)
	}
	close(srv.HoldDial)
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if after, _ := os.ReadFile(store); string(after) != string(before) {
			t.Fatal("the store changed after Serve ended")
		}
	}
}

func TestServeStopsWhileDialling(t *testing.T) {
	srv := agenttest.New(t, grant("c1"))
	srv.HoldDial = make(chan struct{})
	defer close(srv.HoldDial)
	f := newFixture(t, srv, nil).serve()
	f.until("a dial", func() bool { return len(srv.Headers()) == 1 })
	f.cancel()
	select {
	case err := <-f.done:
		f.done <- err
		if err != nil {
			t.Error(err)
		}
	case <-time.After(2 * time.Second):
		t.Error("the dial held up the stop")
	}
}

func TestServeRepliesInTheRulesFormat(t *testing.T) {
	const output = "**bold**"
	markdown := ruleObject("md", `/md`, []string{alice}, []string{"/bin/echo", output})
	markdown["format"] = "markdown"
	plain := ruleObject("plain", `/plain`, []string{alice}, []string{"/bin/echo", output})
	for name, c := range map[string]struct {
		accepted, md, plain string
	}{
		"both":          {`["text","markdown"]`, "markdown", "text"},
		"no markdown":   {`["text"]`, "text", "text"},
		"nothing known": {``, "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			srv := agenttest.New(t, grant("c1"))
			if c.accepted != "" {
				srv.Features = map[string]json.RawMessage{"formats": json.RawMessage(`{"accepted":` + c.accepted + `}`)}
			}
			f := newFixture(t, srv, nil, markdown, plain).serve()
			f.untilOpen("c1")
			f.srv.Msg("c1", alice, "/md", "1")
			r := f.untilReplies("c1", 1)[0]
			// A block such as a table needs the blank line.
			if want := "s\n\n" + output; r.Format != c.md || (c.md == "markdown" && !strings.HasSuffix(r.Text, want)) {
				t.Errorf("markdown rule: %+v", r)
			}
			f.srv.Msg("c1", alice, "/plain", "2")
			if r := f.untilReplies("c1", 2)[1]; r.Format != c.plain || !strings.HasSuffix(r.Text, "s\n"+output) || strings.Contains(r.Text, "\n\n") {
				t.Errorf("plain rule: %+v", r)
			}
		})
	}
}

func TestServeLogsARefusedReply(t *testing.T) {
	srv := agenttest.New(t, grant("c1"))
	srv.Features = map[string]json.RawMessage{"actionAcks": json.RawMessage("{}"), "correlation": json.RawMessage("{}")}
	refuse := false
	srv.OnFrame = func(fr agenttest.Frame) any {
		if fr.Type != "msg" {
			return nil
		}
		var m struct{ ID string }
		_ = json.Unmarshal(fr.Raw, &m)
		if refuse {
			return map[string]any{"type": "error", "id": m.ID, "code": "send_refused", "message": "no such peer"}
		}
		refuse = true
		return map[string]any{"type": "sendAck", "id": m.ID, "ok": true, "externalId": "e1"}
	}
	f := newFixture(t, srv, nil).serve()
	f.untilOpen("c1")
	f.srv.Msg("c1", alice, "/run one", "1")
	f.untilReplies("c1", 1)
	f.srv.Msg("c1", alice, "/run two", "2")
	f.until("the refusal is logged", func() bool { return strings.Contains(f.log.String(), "send_refused") })
	if n := strings.Count(f.log.String(), "reply not delivered"); n != 1 {
		t.Errorf("%d replies logged as not delivered, want 1", n)
	}
}

func TestServeNeverRunsForAnExternalPerson(t *testing.T) {
	f := newFixture(t, agenttest.New(t, grant("c1")), nil,
		ruleObject("any", `/any`, []string{"*"}, []string{"/bin/sh", "-c", "echo any >> runs"})).serve()
	f.untilOpen("c1")
	for i, text := range []string{"/run no", "/any"} {
		f.srv.Conv("c1", map[string]any{"type": "msg", "peerId": alice, "text": text,
			"ts": time.Now().UTC().Format(time.RFC3339Nano), "cursor": "g" + strconv.Itoa(i), "externalId": "g" + strconv.Itoa(i),
			"writtenBy": map[string]any{"id": "g1", "name": "Anna", "origin": "guest"}})
	}
	f.srv.Msg("c1", alice, "/run yes", "cur-9")
	f.untilReplies("c1", 1)
	if got := f.replies("c1"); f.runs() != "yes" || len(got) != 1 {
		t.Errorf("runs %q, replies %v", f.runs(), got)
	}
	if l := f.log.String(); !strings.Contains(l, "external person") {
		t.Errorf("the ignored message is not logged:\n%s", l)
	}
}
