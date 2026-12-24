package cmdagent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	// maxOutput bounds the output one reply carries, in bytes.
	maxOutput = 8000
	// keepOutput bounds what is held of a run's raw output. It exceeds
	// maxOutput so that escape sequences removed later leave enough.
	keepOutput = 64 << 10
	// outputGrace is how long a run waits for more output once its last
	// step has ended, while a background child still holds it open.
	outputGrace = 2 * time.Second
)

// Result is what a run did.
type Result struct {
	// Step is the step that ended the run, from 1.
	Step int
	// ExitCode is that step's exit code, or -1 when it was killed or
	// never started.
	ExitCode int
	TimedOut bool
	StartErr error
	Duration time.Duration
	// Output is what all steps wrote to stdout and stderr, cleaned of
	// terminal control and cut to its last maxOutput bytes.
	Output string
}

// Run runs m's steps in order until one does not exit with 0, the rule's
// timeout passes or ctx ends; the last two kill the running step with
// everything in its process group. A background child of a step that ended
// by itself is left alone, and what it goes on writing is read and dropped
// for as long as this process lives.
func Run(ctx context.Context, m *Match, sender, conv string) Result {
	began := time.Now()
	runCtx, cancel := context.WithTimeout(ctx, m.Rule.Timeout)
	defer cancel()
	out := &tail{}
	res := Result{}
	// One pipe for the whole run, handed to the steps as a file: closing it
	// when a step ends would kill a background child on its next write.
	r, w, err := os.Pipe()
	if err != nil {
		return Result{Step: 1, ExitCode: -1, StartErr: err}
	}
	read := make(chan struct{})
	go func() {
		defer close(read)
		defer r.Close()
		_, _ = io.Copy(out, r)
	}()
	for i, step := range m.Steps {
		res.Step = i + 1
		cmd := exec.CommandContext(runCtx, step[0], step[1:]...)
		cmd.Dir = m.Rule.Dir
		cmd.Env = append(os.Environ(), "MCP_HUB_SENDER_ID="+sender, "MCP_HUB_CONVERSATION="+conv)
		cmd.Stdout, cmd.Stderr = w, w
		setProcessGroup(cmd)
		cmd.Cancel = func() error { return killProcessGroup(cmd) }
		if err := cmd.Start(); err != nil {
			res.ExitCode = -1
			if runCtx.Err() == nil {
				res.StartErr = err
			}
			break
		}
		// The error adds nothing to the process state, which says how the
		// step itself ended.
		_ = cmd.Wait()
		res.ExitCode = cmd.ProcessState.ExitCode()
		if res.ExitCode != 0 {
			break
		}
	}
	w.Close()
	select {
	case <-read:
	case <-time.After(outputGrace):
	}
	res.TimedOut = res.ExitCode == -1 && res.StartErr == nil && ctx.Err() == nil &&
		errors.Is(runCtx.Err(), context.DeadlineExceeded)
	res.Duration = time.Since(began)
	res.Output = out.text()
	return res
}

// Reply is the message that reports r to the sender.
func (r Result) Reply(rule *Rule) string {
	s := rule.Name + ": " + r.status(rule)
	if r.Output != "" {
		s += "\n" + r.Output
	}
	return s
}

// status is the reply's first line, without the rule's name.
func (r Result) status(rule *Rule) string {
	s := ""
	if n := len(rule.Commands); n > 1 {
		s = fmt.Sprintf("step %d of %d ", r.Step, n)
	}
	took := fmt.Sprintf("%.1fs", r.Duration.Seconds())
	switch {
	case r.StartErr != nil:
		return s + "could not start: " + r.StartErr.Error()
	case r.TimedOut:
		return s + "timed out after " + rule.Timeout.String()
	case r.ExitCode == -1:
		return s + "killed, " + took
	}
	return s + fmt.Sprintf("exit %d, %s", r.ExitCode, took)
}

// tail keeps the last keepOutput bytes written to it.
type tail struct {
	mu      sync.Mutex
	buf     []byte
	dropped int
}

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - keepOutput; over > 0 {
		t.buf = append(t.buf[:0], t.buf[over:]...)
		t.dropped += over
	}
	return len(p), nil
}

func (t *tail) text() string {
	t.mu.Lock()
	raw, dropped := append([]byte(nil), t.buf...), t.dropped
	t.mu.Unlock()
	if dropped > 0 {
		kept := fromRuneStart(raw)
		dropped += len(raw) - len(kept)
		raw = kept
	}
	s := clean(string(raw))
	if dropped == 0 && len(s) <= maxOutput {
		return s
	}
	const note = "[%d bytes cut]\n"
	room := maxOutput - len(fmt.Sprintf(note, dropped+len(s)))
	if over := len(s) - room; over > 0 {
		kept := string(fromRuneStart([]byte(s[over:])))
		dropped += len(s) - len(kept)
		s = kept
	}
	return fmt.Sprintf(note, dropped) + s
}

// fromRuneStart drops the rest of a character that b starts inside of.
func fromRuneStart(b []byte) []byte {
	for i := 0; i < len(b) && i < utf8.UTFMax; i++ {
		if utf8.RuneStart(b[i]) {
			return b[i:]
		}
	}
	return b
}

// escapes are terminal control sequences: strings such as a window title
// or a link target, ended by BEL or ST, then CSI and the short ones.
var escapes = regexp.MustCompile("\x1b[\\]PX^_][^\x07\x1b]*(?:\x07|\x1b\\\\)?" +
	"|\x1b\\[[0-?]*[ -/]*[@-~]" + "|\x1b[ -/]*[0-~]")

// clean turns terminal output into plain text: valid UTF-8, no control
// characters but tab and newline, and of a line redrawn with carriage
// returns only its last state.
func clean(s string) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	s = escapes.ReplaceAllString(s, "")
	lines := strings.Split(s, "\n")
	for i, line := range lines {
		line = strings.TrimRight(line, "\r")
		if at := strings.LastIndexByte(line, '\r'); at >= 0 {
			line = line[at+1:]
		}
		lines[i] = strings.Map(func(r rune) rune {
			if r != '\t' && unicode.IsControl(r) {
				return -1
			}
			return r
		}, line)
	}
	return strings.TrimRightFunc(strings.Trim(strings.Join(lines, "\n"), "\n"), unicode.IsSpace)
}
