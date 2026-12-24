package cmdagent

import "os/exec"

// setProcessGroup does nothing here: serve does not run on Windows.
func setProcessGroup(*exec.Cmd) {}

func killProcessGroup(cmd *exec.Cmd) error { return cmd.Process.Kill() }
