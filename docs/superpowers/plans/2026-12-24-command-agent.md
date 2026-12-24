# Command Agent Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `mcp-hub-client serve --config <file>` connects as an agent without a model and runs configured commands for matching messages from allowed senders.

**Architecture:** A new package `internal/cmdagent` with three parts: config and matching (pure), running a rule's steps, and the connection loop on `hubconn.Agent`/`hubconn.Conn`. `cmd/mcp-hub-client/serve.go` parses flags, handles signals and execs the new binary after an update; `selfupdate.go` there is the `self-update` command.

**Tech Stack:** Go, standard library, `github.com/gofrs/flock` (already a dependency). Tests use `internal/agenttest`.

**Spec:** `docs/superpowers/specs/2026-12-24-command-agent-design.adoc`

## Global Constraints

- `export GOEXPERIMENT=jsonv2` for every build and test.
- No new dependency. No shell anywhere on the path from message to command.
- Defaults: timeout `30s`, maximum `60m`, for all steps of a rule together, output limit 8000 bytes.
- `senders` is required: peer IDs, or exactly `["*"]`.
- Never log the link, a key or command output.
- Code comments state current behaviour only (no dates, no history).
- Nothing is committed: Steffen decides that. Each task ends with `git status --short`.

## Review Focus

- A command that starts a background child holding stdout open: the run still ends at the timeout and the child is killed (Task 2).
- A message with a second line after a valid command (`/c x\nrm`): does not match (Task 1).
- Output that is binary or cut in the middle of a UTF-8 character: the reply is valid UTF-8 (Task 2).
- Two command agents with `*` rules in one conversation: a reply does not trigger the other, since it starts with the `<rule>: ` status line; and the system peer never triggers a rule (Tasks 1 and 3).
- The binary is replaced while a command runs, by that command itself: its later steps and its reply still happen before the exec (Tasks 3 and 4).
- The connection drops while a command runs: the run is logged, the reply is dropped with a log line, and nothing is run again after the reconnect (Task 3).

---

### Task 1: Config and matching

**Files:**
- Create: `internal/cmdagent/config.go`, `internal/cmdagent/config_test.go`

**Interfaces (produced):**

```go
type Config struct {
	Link, Name, Project string
	KeyFiles            []string // for encrypted conversations
	Rules               []Rule
}
type Rule struct {
	Name, Match string
	Senders     []string
	Commands    [][]string // steps, run in order
	Dir         string
	Timeout     time.Duration // "30s" in JSON
	// plus the unexported compiled regexp
}
func Load(path string) (*Config, error)
type Match struct { Rule *Rule; Steps [][]string } // placeholders expanded
// Find returns the first rule matching text and sender. denied names a rule
// whose regex matched when no rule allowed the sender.
func (c *Config) Find(text, senderID string) (m *Match, denied string)
```

- [ ] **Step 1: Write failing tests** (table-driven, config files written with mode 0600):
  - `TestLoadDefaults`: `Timeout == 30*time.Second`; `Dir` equals `Project`.
  - `TestLoadRefuses`, one case each, asserting the error names the rule or field: mode 0644; unknown field; no link; relative `project`; no rules; duplicate or empty rule name; invalid regex; missing `senders`; `[]`; `["*", "<id>"]`; no commands; an empty step; `{1}` as a program name; `{2}` with one group; an unreadable key file; timeout `0s` and `61m`.
  - `TestFindMatchesTheWholeMessage`: rule `/c (\w+)`; `"/c mon"` and `" /c mon\n"` give steps `[["c", "mon"]]`; `"x /c mon"`, `"/c mon now"` and `"/c mon\nrm"` give nothing. Rule `a|b` does not match `"ab"`.
  - `TestFindSenders`: a listed ID matches; another gives `m == nil, denied == "switch"`; `*` matches any ID; a later rule that allows the sender wins over an earlier one that does not.
  - `TestFindArguments`: `"--name={1}"` becomes `"--name=mon"`; `"a b; $(id)"` captured by `(.*)` stays one argument; a value `-s` captured by `(\S+)` is passed on as `-s`; captured text `{2}` is not expanded again.
- [ ] **Step 2: Run** `go test ./internal/cmdagent`. Expected: FAIL (undefined).
- [ ] **Step 3: Implement.** Check the mode as `hubenc.ReadKeyFile` does. Decode with `DisallowUnknownFields` and refuse trailing data. Compile `^(?:` + match + `)$` and match against `strings.TrimSpace(text)`. Expand all placeholders of an argument in one pass.
- [ ] **Step 4: Run** `go test ./internal/cmdagent`. Expected: PASS.

### Task 2: Running a command

**Files:**
- Create: `internal/cmdagent/run.go`, `internal/cmdagent/run_unix.go` (`//go:build !windows`), `internal/cmdagent/run_windows.go`, `internal/cmdagent/run_test.go` (`//go:build !windows`)

**Interfaces:**
- Consumes: `Match`, `Rule` (Task 1).
- Produces:

```go
type Result struct {
	Step     int // 1-based, the step that ended the run
	ExitCode int // -1 when it did not exit by itself
	TimedOut bool
	StartErr error
	Duration time.Duration
	Output   string // cleaned, at most maxOutput bytes, cut note included
}
func Run(ctx context.Context, m *Match, senderID, conv string) Result
func (r Result) Reply(rule *Rule) string
func setProcessGroup(*exec.Cmd)       // per platform
func killProcessGroup(*exec.Cmd) error // per platform
```

- [ ] **Step 1: Write failing tests**, using `/bin/sh -c` as the *configured* command where a script is needed:
  - `TestRunOutputAndExit`: stdout and stderr both appear; exit 3 gives `ExitCode == 3`; the working directory is `Dir`; both `MCP_HUB_` variables are set; reading stdin gives EOF.
  - `TestRunSteps`: two steps that succeed give both outputs in order and `Step == 2`; after a first step with exit 3 the second does not run and `Step == 1`; the timeout covers both together.
  - `TestRunTimeoutKillsChildren`: `sleep 60 & echo $!; wait` with a 200 ms timeout returns within 5 s, `TimedOut`, and the printed pid no longer runs (poll up to 2 s).
  - `TestRunCancel`: cancelling `ctx` ends the run the same way.
  - `TestRunStartError`: a missing program sets `StartErr`.
  - `TestRunOutputLimit`: 1 MB of output keeps the last bytes, `len(Output) <= 8000`, and the first line says how many bytes were cut; output made of `ü` stays `utf8.ValidString`.
  - `TestRunCleansOutput`: `"\x1b[31mred\x1b[0m\r\n\x00"` becomes `"red"`, tabs and newlines inside the text stay.
  - `TestReply`: with two steps `update: step 1 of 2 exit 3, 0.9s`; with one `switch: exit 0, 0.4s\n<output>`; without output just the first line; `switch: timed out after 30s`; `switch: could not start: …`.
- [ ] **Step 2: Run** `go test ./internal/cmdagent -run 'Run|Reply'`. Expected: FAIL.
- [ ] **Step 3: Implement.** `exec.CommandContext` with `Setpgid`, `cmd.Cancel = killProcessGroup` (SIGKILL to the negative pid) and `cmd.WaitDelay = 2s`. One writer for stdout and stderr that keeps only the tail, so memory stays bounded. The Windows variants kill the process only; Task 4 refuses to start there.
- [ ] **Step 4: Run** `go test -race ./internal/cmdagent` and `GOOS=windows go build ./internal/cmdagent`. Expected: PASS, no output.

### Task 3: The connection loop

**Files:**
- Create: `internal/cmdagent/serve.go`, `internal/cmdagent/serve_test.go`
- Modify: `internal/mcptools/tools.go:1085` (`reconnectBackoff` moves to `hubconn.ReconnectBackoff`; its callers use that)

**Interfaces:**
- Consumes: `Load`, `Find`, `Run`, `Result.Reply`; `hubconn.DialAny`, `Agent.{Assignments,OnEvent,Open,Done,PermanentFailure,SuggestedReconnectDelay}`, `Conn.{OnActivity,DrainEvents,SendAwaitingAck,ConfirmReceived,AcceptedFormats,Encrypted}`.
- Produces: `func Serve(ctx context.Context, cfg *Config, opts Options) error` with `type Options struct { Log *slog.Logger; Replaced func() bool; CheckEvery time.Duration }`. It returns nil when `ctx` ends, `ErrReplaced` when `Replaced` reported true and all runs have finished and replied, and any other error when retrying cannot help.

- [ ] **Step 1: Write failing tests** with `agenttest.New`, `t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())`, and commands that append to a file so a run can be counted:
  - `TestServeRunsAndRepliesPrivately`: `srv.Msg` from an allowed peer yields one `msg` frame with `to` equal to that peer and text starting `switch: exit 0`.
  - `TestServeIgnores`, zero runs and zero replies each: another sender; no match; `historical: true`; `own: true`; an edit; the system peer `ffffffff-…` under a `*` rule; a message starting `switch: exit 0`.
  - `TestServeRuleIsBusy`: a second match during a run is answered `switch: already running` and does not run; another rule runs meanwhile.
  - `TestServeReconnects`: after `srv.Drop()` it opens the conversation again under the same `Agent-Secret`, and a new message runs. A drop during a run gives exactly one run.
  - `TestServeReplaced`: `Replaced` turning true while idle returns `ErrReplaced` within `CheckEvery`; turning true during a run, the run's second step and its reply still happen first, and a match arriving meanwhile is answered `switch: restarting, try again` and does not run.
  - `TestServeConversations`: all read-write ones are opened; a read-only one is not; an encrypted one opens with the second of two key files, and without a fitting key is closed and logged; one assigned later is opened; a revoked one is not reopened; one closed with `CloseConv` and still granted is reopened.
  - `TestServeStopsOnRefusal`: `RefuseDial = 403` returns an error naming the refusal.
  - `TestServeRefusesASecondInstance`: a second `Serve` on the same link and project errors.
  - `TestServeLogsNoSecrets`: the log holds rule, sender and exit code, but neither the link's fragment nor the command's output.
- [ ] **Step 2: Run** `go test ./internal/cmdagent -run Serve`. Expected: FAIL.
- [ ] **Step 3: Implement.**
  - Identity: `connstore.Target{Link, Project: NormalizeProject(cfg.Project + "+serve")}`, secret minted once as in `dialForSend`, `PeerID` stored after the connect. Set `Agent: true`; leave `Connected` unset, since the lock says who holds it.
  - Lock: `flock` on `<connstore.Dir()>/serve-<first 16 hex of sha256(project + link)>.lock`, held for the lifetime of `Serve`.
  - Keep the granted conversations in a map that agent events update. One function opens every wanted conversation that is not open; it runs after each event, and again after `hubconn.ReconnectBackoff` while any is missing.
  - Per conversation: `OnActivity` drains the events, starts each match in a goroutine (never run a command inside the callback), then confirms the last cursor. Call the drain once after installing it, for events that came first.
  - Busy state is per rule. The reply uses format `text` where `AcceptedFormats` has it, otherwise the default. A failed or unacknowledged reply is logged, not repeated.
  - Call `opts.Replaced` after each run and every `CheckEvery`. Once true, start no new run, wait for the running ones, close the agent, release the lock, return `ErrReplaced`.
- [ ] **Step 4: Run** `go test -race ./internal/cmdagent ./internal/hubconn ./internal/mcptools`. Expected: PASS.

### Task 4: Command line, self-update and documentation

**Files:**
- Create: `cmd/mcp-hub-client/serve.go`, `serve_test.go`, `exec_unix.go`, `exec_windows.go`, `selfupdate.go`, `selfupdate_test.go` in the same directory
- Modify: `cmd/mcp-hub-client/main.go` (dispatch and the list in the unknown-command message), `README.adoc` (new section after "Sending from a script")

**Interfaces:**
- Consumes: `cmdagent.Load`, `cmdagent.Serve`, `cmdagent.ErrReplaced`; `selfupdate.Check`, `selfupdate.Apply`, `selfupdate.ExecutablePath`.
- Produces: `func runServe(args []string, stderr io.Writer) int` (0 stopped by a signal, 1 error, 2 usage or config error); `func runSelfUpdate(args []string, stdout, stderr io.Writer) int` (0 installed, 3 already current, 1 failed, 2 usage); `var execSelf func(path string, argv, env []string) error`, `syscall.Exec` on Unix.

- [ ] **Step 1: Write failing tests:** `TestServeUsage`: no `--config` and an extra argument give 2 and the usage text. `TestServeConfigError`: a config without `senders` gives 2 and names the rule. `TestServeCheck`: `--check` with a valid config gives 0 without dialling. `TestServeExecs`: with `execSelf` stubbed and the stand-in binary replaced, it is called once with `ExecutablePath()` and the original arguments; with a config made invalid meanwhile it is not called, the reason is logged and a message still runs. `TestSelfUpdate`: against a fake release API (as in `internal/selfupdate/update_test.go`) the exit codes are 0, 3 and 1, and the output names both versions.
- [ ] **Step 2: Run** `go test ./cmd/mcp-hub-client -run 'Serve|SelfUpdate'`. Expected: FAIL.
- [ ] **Step 3: Implement.** `Replaced` is `selfupdate.Check().Stale` and a config that still loads, with `CheckEvery` one minute. On `ErrReplaced` call `execSelf`; if that fails, log it and exit 1 so a supervisor restarts it. `signal.NotifyContext` for SIGINT and SIGTERM; `slog.NewTextHandler` on stderr with UTC times; `--check` only validates the config. On Windows print `serve is not supported on Windows` and return 1.
- [ ] **Step 4: Document in `README.adoc`:** the config example from the spec, what `*` covers, the skipped offline messages, the trust paragraph, that the regex must exclude options where a command must not get any, a systemd unit with `Restart=on-failure` (outside tmux), the `self-update` command with its exit codes, the update rule from the spec, and that `serve` replaces itself after an update.
- [ ] **Step 5: Verify:** `go vet ./... && go test ./...`, `GOOS=windows go build -o /dev/null ./cmd/mcp-hub-client`, and `asciidoctor -o /dev/null README.adoc`. Expected: all pass, no warnings.
- [ ] **Step 6: Live check** once Steffen has supplied an agent link: a harmless rule (`/ping` runs `/bin/date -u`), one message from an allowed and one from another sender. Expected: one private reply, one log line for the refusal.
