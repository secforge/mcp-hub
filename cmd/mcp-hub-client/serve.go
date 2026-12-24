package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/secforge/mcp-hub/internal/cmdagent"
	"github.com/secforge/mcp-hub/internal/selfupdate"
	"github.com/secforge/mcp-hub/internal/version"
)

// Exit codes of the serve command.
const (
	serveStopped = 0
	serveError   = 1
	serveUsage   = 2
)

const serveUsageText = `usage: mcp-hub-client serve --config <file> [--check]

Connects as an agent without a model: a message that matches a rule of the
config and comes from one of the rule's senders runs the rule's commands,
and their output goes back to the sender. Runs until it gets SIGINT or
SIGTERM, and replaces itself when its binary was updated.

  --config FILE   the rules (JSON), readable by its owner only
  --check         only check the config

Exit codes: 0 stopped, 1 error, 2 usage or config error.`

// serveCheckEvery is how often a running serve looks for a replaced binary.
var serveCheckEvery = time.Minute

func runServe(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	config := fs.String("config", "", "")
	check := fs.Bool("check", false, "")
	if err := fs.Parse(args); err != nil || *config == "" || fs.NArg() > 0 {
		fmt.Fprintln(stderr, serveUsageText)
		return serveUsage
	}
	if runtime.GOOS == "windows" {
		fmt.Fprintln(stderr, "serve is not supported on Windows")
		return serveError
	}
	cfg, err := cmdagent.Load(*config)
	if err != nil {
		fmt.Fprintf(stderr, "serve: %v\n", err)
		return serveUsage
	}
	if *check {
		fmt.Fprintf(stderr, "serve: the config is valid (%d rule(s))\n", len(cfg.Rules))
		return serveStopped
	}

	log := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey {
				a.Value = slog.TimeValue(a.Value.Time().UTC())
			}
			return a
		},
	}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("starting", "version", version.Short(), "rules", len(cfg.Rules))
	err = cmdagent.Serve(ctx, cfg, cmdagent.Options{
		Log: log, Replaced: replacedWithValidConfig(*config, log), CheckEvery: serveCheckEvery,
	})
	switch {
	case err == nil:
		log.Info("stopped")
		return serveStopped
	case !errors.Is(err, cmdagent.ErrReplaced):
		log.Error("stopped", "error", err)
		return serveError
	}
	if ctx.Err() != nil {
		// The new process would not know of the signal.
		log.Info("stopped")
		return serveStopped
	}
	path, err := selfupdate.ExecutablePath()
	if err == nil {
		log.Info("restarting", "binary", path)
		err = execSelf(path, os.Args, os.Environ())
	}
	if err != nil {
		log.Error("the new binary could not be started", "error", err)
		return serveError
	}
	return serveStopped
}

// replacedWithValidConfig reports a replaced binary, but only while the
// config still loads: the new process would otherwise exit at once and
// leave nothing serving. Each different config error is logged once.
func replacedWithValidConfig(config string, log *slog.Logger) func() bool {
	said := ""
	started := executableFile()
	return func() bool {
		st := selfupdate.Check()
		// A version of its own says it runs; the file's identity says it
		// is new, which its date alone does not.
		if st.Err != nil || (st.OnDisk == st.Running && sameFile(started, executableFile())) {
			return false
		}
		if _, err := cmdagent.Load(config); err != nil {
			if err.Error() != said {
				said = err.Error()
				log.Error("the client binary was replaced, but the config is not valid; still running the old one",
					"error", err)
			}
			return false
		}
		return true
	}
}

// executableFile is the file at this process's own path, nil if there is
// none.
func executableFile() os.FileInfo {
	path, err := selfupdate.ExecutablePath()
	if err != nil {
		return nil
	}
	fi, err := os.Stat(path)
	if err != nil {
		return nil
	}
	return fi
}

func sameFile(a, b os.FileInfo) bool {
	if a == nil || b == nil {
		return a == b
	}
	return os.SameFile(a, b) && a.ModTime().Equal(b.ModTime()) && a.Size() == b.Size()
}
