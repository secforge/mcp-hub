package main

import (
	"flag"
	"fmt"
	"io"

	"github.com/secforge/mcp-hub/internal/mcptools"
)

// runMoveLinks moves every stored link on this machine into its project's
// own agent connection, without a session running.
func runMoveLinks(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("move-links", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dryRun := fs.Bool("dry-run", false, "list the links that would be moved, and dial nothing")
	match := fs.String("match", "", "only links containing this text, e.g. a server's host name")
	forgetDead := fs.Bool("forget-dead", false, "delete the stored entry of a link its server refuses "+
		"for good (expired, revoked, removed, or its session gone)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if failed := mcptools.MoveStoredLinks(stdout, *match, *dryRun, *forgetDead); failed > 0 {
		fmt.Fprintf(stderr, "%d link(s) were not moved\n", failed)
		return 1
	}
	return 0
}
