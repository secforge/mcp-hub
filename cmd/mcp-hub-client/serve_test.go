//go:build !windows

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/secforge/mcp-hub/internal/agenttest"
	"github.com/secforge/mcp-hub/internal/selfupdate"
	"github.com/secforge/mcp-hub/internal/version"
	"github.com/secforge/mcp-hub/internal/wire"
)

const servePeer = "11111111-1111-4111-8111-111111111111"

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func serveConfig(t *testing.T, path, link string, senders []string) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"link": link, "project": filepath.Dir(path), "rules": []any{
		map[string]any{"name": "ping", "match": "/ping", "senders": senders, "commands": [][]string{{"/bin/echo", "pong"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestServeUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"--config", "x", "extra"}, {"--nope"}} {
		var stderr bytes.Buffer
		if code := runServe(args, &stderr); code != 2 || !strings.Contains(stderr.String(), "usage: mcp-hub-client serve") {
			t.Errorf("%v: exit %d, %q", args, code, stderr.String())
		}
	}
}

func TestServeConfigErrorAndCheck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "serve.json")
	// Nothing listens there: a check that dialled would not return 0.
	serveConfig(t, path, "ws://127.0.0.1:1/agent/join#token", nil)
	var stderr bytes.Buffer
	if code := runServe([]string{"--config", path}, &stderr); code != 2 || !strings.Contains(stderr.String(), `rule "ping"`) {
		t.Errorf("no senders: exit %d, %q", code, stderr.String())
	}
	serveConfig(t, path, "ws://127.0.0.1:1/agent/join#token", []string{"*"})
	stderr.Reset()
	if code := runServe([]string{"--check", "--config", path}, &stderr); code != 0 {
		t.Errorf("check: exit %d, %q", code, stderr.String())
	}
}

func stubBinary(t *testing.T, path, reported string) {
	t.Helper()
	// Written aside and renamed, as an update does: a file open for
	// writing cannot be run.
	if err := os.WriteFile(path+".new", []byte("#!/bin/sh\necho 'mcp-hub-client "+reported+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
}

func TestServeExecs(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	exe := filepath.Join(t.TempDir(), "mcp-hub-client")
	stubBinary(t, exe, version.Short())
	defer selfupdate.SetExecutablePathForTest(exe)()
	defer selfupdate.SetProcessStartForTest(time.Now().Add(time.Hour))()
	type call struct {
		path string
		argv []string
	}
	calls := make(chan call, 10)
	oldExec, oldEvery := execSelf, serveCheckEvery
	defer func() { execSelf, serveCheckEvery = oldExec, oldEvery }()
	execSelf = func(path string, argv, env []string) error {
		calls <- call{path, argv}
		return nil
	}
	serveCheckEvery = 50 * time.Millisecond

	srv := agenttest.New(t, wire.Assignment{Conv: "c1", Access: wire.AccessReadWrite})
	config := filepath.Join(t.TempDir(), "serve.json")
	serveConfig(t, config, srv.Link(), []string{servePeer})
	stderr := &syncBuffer{}
	done := make(chan int, 1)
	go func() { done <- runServe([]string{"--config", config}, stderr) }()
	until := func(what string, cond func() bool) {
		t.Helper()
		if !srv.WaitFor(10*time.Second, cond) && !cond() {
			t.Fatalf("timed out waiting: %s\n%s", what, stderr)
		}
	}
	until("connected", func() bool { return srv.IsOpen("c1") })

	serveConfig(t, config, srv.Link(), nil)
	stubBinary(t, exe, "v99.0.0")
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(stderr.String(), "config is not valid"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the invalid config is not logged:\n%s", stderr)
		}
	}
	srv.Msg("c1", servePeer, "/ping", "1")
	until("a reply", func() bool {
		for _, f := range srv.Frames("c1") {
			if strings.Contains(string(f.Raw), "pong") {
				return true
			}
		}
		return false
	})
	if len(calls) != 0 {
		t.Fatal("it restarted into an invalid config")
	}
	if n := strings.Count(stderr.String(), "config is not valid"); n != 1 {
		t.Errorf("the invalid config is logged %d times", n)
	}

	serveConfig(t, config, srv.Link(), []string{servePeer})
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("it did not restart:\n%s", stderr)
	}
	if len(calls) != 1 {
		t.Fatalf("%d exec calls", len(calls))
	}
	if c := <-calls; c.path != exe || !reflect.DeepEqual(c.argv, os.Args) {
		t.Errorf("exec %+v", c)
	}
}

func TestSelfUpdate(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "mcp-hub-client")
	stubBinary(t, exe, version.Short())
	defer selfupdate.SetExecutablePathForTest(exe)()
	run := func(args ...string) (int, string) {
		var stdout, stderr bytes.Buffer
		code := runSelfUpdate(args, &stdout, &stderr)
		return code, stdout.String() + stderr.String()
	}
	api := func(tag string) func() {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"tag_name":%q,"assets":[]}`, tag)
		}))
		restore := selfupdate.SetReleasesAPIForTest(srv.URL)
		return func() { restore(); srv.Close() }
	}
	if code, _ := run("extra"); code != 2 {
		t.Errorf("an argument: exit %d", code)
	}
	restore := api("v0.0.1")
	if code, out := run(); code != 3 || !strings.Contains(out, version.Short()) || !strings.Contains(out, "v0.0.1") {
		t.Errorf("current: exit %d, %q", code, out)
	}
	restore()
	restore = api("v99.0.0")
	if code, out := run(); code != 1 || !strings.Contains(out, "manifest") {
		t.Errorf("an unsigned release: exit %d, %q", code, out)
	}
	restore()

	old := applyUpdate
	defer func() { applyUpdate = old }()
	applyUpdate = func(_ context.Context, running string) (selfupdate.Result, error) {
		return selfupdate.Result{Running: running, Latest: "v99.0.0", Replaced: true, Path: exe}, nil
	}
	if code, out := run(); code != 0 || !strings.Contains(out, version.Short()) || !strings.Contains(out, "v99.0.0") {
		t.Errorf("installed: exit %d, %q", code, out)
	}
}

// The real binary, replaced while a rule runs: the reply still goes out,
// and the same process then serves again from the new file.
func TestServeRestartsInPlace(t *testing.T) {
	dir := t.TempDir()
	exe := filepath.Join(dir, "mcp-hub-client")
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("building: %v\n%s", err, out)
	}
	srv := agenttest.New(t, wire.Assignment{Conv: "c1", Access: wire.AccessReadWrite})
	config := filepath.Join(dir, "serve.json")
	raw, err := json.Marshal(map[string]any{"link": srv.Link(), "project": dir, "rules": []any{map[string]any{
		"name": "update", "match": "/update", "senders": []string{servePeer},
		"commands": [][]string{{"/bin/cp", exe, exe + ".new"}, {"/bin/mv", exe + ".new", exe}, {"/bin/echo", "updated"}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	stderr := &syncBuffer{}
	cmd := exec.Command(exe, "serve", "--config", config)
	cmd.Env = append(os.Environ(), "MCP_HUB_CONNSTORE_DIR="+filepath.Join(dir, "store"))
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- cmd.Wait() }()
	defer cmd.Process.Kill()
	if !srv.WaitFor(10*time.Second, func() bool { return srv.IsOpen("c1") }) {
		t.Fatalf("not connected:\n%s", stderr)
	}
	srv.Msg("c1", servePeer, "/update", "1")
	if !srv.WaitFor(15*time.Second, func() bool { return srv.Dials() == 2 && srv.IsOpen("c1") }) {
		t.Fatalf("not connected again:\n%s", stderr)
	}
	replied := false
	for _, f := range srv.Frames("c1") {
		replied = replied || strings.Contains(string(f.Raw), `step 3 of 3 exit 0`)
	}
	if !replied {
		t.Errorf("the run that replaced the binary was not answered:\n%s", stderr)
	}
	if h := srv.Headers(); h[0].Get("Agent-Secret") != h[1].Get("Agent-Secret") {
		t.Error("the identity changed over the restart")
	}
	// Still the process that was started: it answers the signal.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ended:
		if err != nil {
			t.Errorf("stopped with %v:\n%s", err, stderr)
		}
	case <-time.After(10 * time.Second):
		t.Errorf("it did not stop:\n%s", stderr)
	}
}

// A file dated in the future is not a new one, however often it is asked.
func TestReplacedComparesTheFileItStartedFrom(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "mcp-hub-client")
	stubBinary(t, exe, version.Short())
	future := time.Now().Add(24 * time.Hour)
	if err := os.Chtimes(exe, future, future); err != nil {
		t.Fatal(err)
	}
	defer selfupdate.SetExecutablePathForTest(exe)()
	config := filepath.Join(t.TempDir(), "serve.json")
	serveConfig(t, config, "ws://127.0.0.1:1/agent/join#token", []string{"*"})
	replaced := replacedWithValidConfig(config, slog.New(slog.DiscardHandler))
	if replaced() {
		t.Error("the file it started from counts as a replacement")
	}
	if err := os.WriteFile(exe+".bad", []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(exe+".bad", exe); err != nil {
		t.Fatal(err)
	}
	if replaced() {
		t.Error("a file that does not run counts as a replacement")
	}
	stubBinary(t, exe, version.Short())
	if !replaced() {
		t.Error("a new file of the same version does not count")
	}
}
