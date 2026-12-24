package main

import "errors"

var execSelf = func(path string, argv, env []string) error {
	return errors.New("a process cannot replace itself on Windows")
}
