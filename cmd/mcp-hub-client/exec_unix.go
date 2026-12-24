//go:build !windows

package main

import "syscall"

// execSelf replaces this process with the program at path.
var execSelf = syscall.Exec
