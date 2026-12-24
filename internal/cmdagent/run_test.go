//go:build !windows

package cmdagent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"
)

func shMatch(dir string, timeout time.Duration, scripts ...string) *Match {
	m := &Match{Rule: &Rule{Name: "switch", Dir: dir, Timeout: timeout}}
	for _, s := range scripts {
		m.Steps = append(m.Steps, []string{"/bin/sh", "-c", s})
	}
	m.Rule.Commands = m.Steps
	return m
}

func runSh(t *testing.T, scripts ...string) Result {
	t.Helper()
	return Run(context.Background(), shMatch(t.TempDir(), 20*time.Second, scripts...), alice, "conv-1")
}

func TestRunOutputAndExit(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r := Run(context.Background(), shMatch(dir, 20*time.Second,
		`pwd; echo err >&2; echo "$MCP_HUB_SENDER_ID $MCP_HUB_CONVERSATION"; cat; echo end; exit 3`), alice, "conv-1")
	if want := dir + "\nerr\n" + alice + " conv-1\nend"; r.Output != want {
		t.Errorf("output %q, want %q", r.Output, want)
	}
	if r.ExitCode != 3 || r.TimedOut || r.StartErr != nil || r.Step != 1 {
		t.Errorf("result %+v", r)
	}
}

func TestRunSteps(t *testing.T) {
	if r := runSh(t, "echo one", "echo two"); r.Output != "one\ntwo" || r.Step != 2 || r.ExitCode != 0 {
		t.Errorf("two good steps: %+v", r)
	}
	if r := runSh(t, "echo one; exit 3", "echo two"); r.Output != "one" || r.Step != 1 || r.ExitCode != 3 {
		t.Errorf("a failing first step: %+v", r)
	}
	r := Run(context.Background(), shMatch(t.TempDir(), 600*time.Millisecond, "sleep 0.4", "sleep 0.4; echo late"), alice, "c")
	if !r.TimedOut || r.Step != 2 || strings.Contains(r.Output, "late") {
		t.Errorf("a timeout over both steps: %+v", r)
	}
}

func gone(pid int) bool {
	// A killed orphan stays a zombie until init reaps it.
	if stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat"); err == nil {
		_, rest, _ := strings.Cut(string(stat), ") ")
		return strings.HasPrefix(rest, "Z")
	}
	return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
}

func expectKilled(t *testing.T, r Result, began time.Time) {
	t.Helper()
	if time.Since(began) > 5*time.Second || r.ExitCode != -1 {
		t.Fatalf("took %v: %+v", time.Since(began), r)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(r.Output))
	if err != nil {
		t.Fatalf("no child pid in %q", r.Output)
	}
	for deadline := time.Now().Add(2 * time.Second); !gone(pid); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("child %d still runs", pid)
		}
	}
}

func TestRunTimeoutKillsChildren(t *testing.T) {
	began := time.Now()
	r := Run(context.Background(), shMatch(t.TempDir(), 300*time.Millisecond, "sleep 60 & echo $!; wait"), alice, "c")
	if !r.TimedOut {
		t.Errorf("not timed out: %+v", r)
	}
	expectKilled(t, r, began)
}

// A command may start something that is meant to outlive it, and that holds
// its output open.
func TestRunLeavesABackgroundChild(t *testing.T) {
	began := time.Now()
	dir := t.TempDir()
	r := Run(context.Background(), shMatch(dir, 20*time.Second,
		"(sleep 3; echo log; echo log >&2; touch alive; exec sleep 60) & echo $!", "echo next"), alice, "c")
	pidText, next, _ := strings.Cut(r.Output, "\n")
	pid, err := strconv.Atoi(pidText)
	if err != nil {
		t.Fatalf("no child pid in %q", r.Output)
	}
	defer syscall.Kill(pid, syscall.SIGKILL)
	if r.ExitCode != 0 || next != "next" || time.Since(began) > 10*time.Second {
		t.Errorf("took %v: %+v", time.Since(began), r)
	}
	for deadline := time.Now().Add(8 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if _, err := os.Stat(filepath.Join(dir, "alive")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the background child did not survive writing output")
		}
	}
}

func TestRunCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(300*time.Millisecond, cancel)
	began := time.Now()
	r := Run(ctx, shMatch(t.TempDir(), 20*time.Second, "sleep 60 & echo $!; wait", "echo second"), alice, "c")
	if r.TimedOut || r.Step != 1 {
		t.Errorf("result %+v", r)
	}
	expectKilled(t, r, began)
}

func TestRunStartError(t *testing.T) {
	m := shMatch(t.TempDir(), time.Second, "")
	m.Steps = [][]string{{"/nonexistent/program"}}
	if r := Run(context.Background(), m, alice, "c"); r.StartErr == nil || r.ExitCode != -1 {
		t.Fatalf("result %+v", r)
	}
}

func TestRunOutputLimit(t *testing.T) {
	r := runSh(t, `head -c 1000000 /dev/zero | tr '\0' x; echo; echo last`)
	first, rest, _ := strings.Cut(r.Output, "\n")
	if len(r.Output) > maxOutput || !strings.HasSuffix(rest, "x\nlast") {
		t.Errorf("%d bytes, ending %q", len(r.Output), r.Output[max(0, len(r.Output)-20):])
	}
	cut := strings.TrimSuffix(strings.TrimPrefix(first, "["), " bytes cut]")
	if n, err := strconv.Atoi(cut); err != nil || n != 1000006-len(rest)-1 {
		t.Errorf("first line %q; %d bytes were kept", first, len(rest))
	}
	for _, pad := range []string{"", "a"} {
		r = runSh(t, `printf '`+pad+`'; i=0; while [ $i -lt 10000 ]; do printf 'ü'; i=$((i+1)); done`)
		if !utf8.ValidString(r.Output) || strings.Contains(r.Output, "\uFFFD") {
			t.Errorf("cut inside a character: %q", r.Output[:80])
		}
	}
}

func TestRunCleansOutput(t *testing.T) {
	for in, want := range map[string]string{
		`\033[31mred\033[0m\r\n\000`:               "red",
		`\033]0;title\007a\tb\n\n  c\n`:            "a\tb\n\n  c",
		`10%%\r20%%\r30%%\ndone`:                   "30%\ndone",
		`bad \377 byte`:                            "bad \uFFFD byte",
		`\033]8;;http://x\033\\link\033]8;;\033\\`: "link",
	} {
		if r := runSh(t, `printf '`+in+`'`); r.Output != want {
			t.Errorf("%s: %q, want %q", in, r.Output, want)
		}
	}
}

func TestReply(t *testing.T) {
	one := &Rule{Name: "switch", Timeout: 30 * time.Second, Commands: [][]string{{"a"}}}
	two := &Rule{Name: "update", Timeout: 15 * time.Minute, Commands: [][]string{{"a"}, {"b"}}}
	for want, c := range map[string]struct {
		rule *Rule
		r    Result
	}{
		"switch: exit 0, 0.4s\nhello":               {one, Result{Step: 1, Duration: 412 * time.Millisecond, Output: "hello"}},
		"switch: exit 0, 0.4s":                      {one, Result{Step: 1, Duration: 412 * time.Millisecond}},
		"update: step 1 of 2 exit 3, 0.9s":          {two, Result{Step: 1, ExitCode: 3, Duration: 900 * time.Millisecond}},
		"update: step 2 of 2 exit 0, 62.0s":         {two, Result{Step: 2, Duration: 62 * time.Second}},
		"switch: timed out after 30s\npartial":      {one, Result{Step: 1, ExitCode: -1, TimedOut: true, Output: "partial"}},
		"update: step 2 of 2 timed out after 15m0s": {two, Result{Step: 2, ExitCode: -1, TimedOut: true}},
		"switch: could not start: no such file":     {one, Result{Step: 1, ExitCode: -1, StartErr: errors.New("no such file")}},
		"switch: killed, 0.1s":                      {one, Result{Step: 1, ExitCode: -1, Duration: 100 * time.Millisecond}},
	} {
		if got := c.r.Reply(c.rule); got != want {
			t.Errorf("%q, want %q", got, want)
		}
	}
}
