package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/secforge/mcp-hub/internal/selfupdate"
	"github.com/secforge/mcp-hub/internal/version"
)

// Exit codes of the self-update command. Only an installed update is 0, so
// that what a script or rule runs next runs only after one.
const (
	updateInstalled = 0
	updateFailed    = 1
	updateUsage     = 2
	updateCurrent   = 3
)

const updateUsageText = `usage: mcp-hub-client self-update

Installs the newest release over this binary, once its signature is
verified. Processes already running keep the old version until they restart;
serve restarts by itself.

Exit codes: 0 installed, 1 failed (the binary is untouched), 2 usage,
3 already current.`

var applyUpdate = selfupdate.Apply

func runSelfUpdate(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		fmt.Fprintln(stderr, updateUsageText)
		return updateUsage
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	running := version.Short()
	res, err := applyUpdate(ctx, running)
	if err != nil {
		fmt.Fprintf(stderr, "self-update: %v\nThis client is still %s and its binary is untouched.\n", err, running)
		return updateFailed
	}
	if !res.Replaced {
		fmt.Fprintf(stdout, "already current: this client is %s, the newest release is %s\n", running, res.Latest)
		return updateCurrent
	}
	fmt.Fprintf(stdout, "installed %s over %s at %s\n", res.Latest, running, res.Path)
	return updateInstalled
}
