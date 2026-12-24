package cmdagent

import (
	"bufio"
	"errors"
	"io/fs"
	"os"
	"sync"
)

// handled remembers, over restarts, every message that matched a rule, so
// that one delivered again does not run again. Its file holds one id per
// line and only grows: what a server may repeat has no age limit.
type handled struct {
	mu   sync.Mutex
	path string
	ids  map[string]bool
}

func loadHandled(path string) (*handled, error) {
	h := &handled{path: path, ids: map[string]bool{}}
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return h, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	lines := bufio.NewScanner(f)
	for lines.Scan() {
		h.ids[lines.Text()] = true
	}
	return h, lines.Err()
}

// add records id. first is false when it was recorded before. An id that
// could not be written is not recorded, and its message must not run.
func (h *handled) add(id string) (first bool, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ids[id] {
		return false, nil
	}
	f, err := os.OpenFile(h.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return false, err
	}
	_, err = f.WriteString(id + "\n")
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return false, err
	}
	h.ids[id] = true
	return true, nil
}
