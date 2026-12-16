// Package systemid keeps this client's system id: a random secret stored
// once per machine and OS user, beside the stored connections. What a
// server is sent is derived from it per server (For), so a value one
// server saw is useless on another and two servers cannot match their
// users. A server that sees two peers send the same value marks them
// local to each other.
package systemid

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/wire"
)

var (
	mu    sync.Mutex
	cache = map[string]string{}
)

// beforePublish runs just before a new value is published; tests use it
// to stand in for another process creating the file first.
var beforePublish = func() {}

// Get returns the system id, creating it on first use and replacing a
// stored value that is not one. Of two processes creating it at once, the
// second takes the first one's value, so both send the same.
func Get() (string, error) {
	dir := connstore.Dir()
	mu.Lock()
	defer mu.Unlock()
	if v, ok := cache[dir]; ok {
		return v, nil
	}
	path := filepath.Join(dir, "system-id")
	for attempt := 0; attempt < 3; attempt++ {
		if v, ok := read(path); ok {
			cache[dir] = v
			return v, nil
		}
		v, err := create(dir, path)
		if err == nil {
			cache[dir] = v
			return v, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return "", err
		}
	}
	return "", errors.New("the stored system id keeps changing")
}

func read(path string) (string, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", false
	}
	v := strings.TrimSpace(string(raw))
	return v, wire.ValidSystemID(v)
}

// create writes a new value and publishes it only where no file exists,
// so a value another process stored first is never overwritten: that
// answers os.ErrExist. An invalid stored file is removed first.
func create(dir, path string) (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	v := base64.RawURLEncoding.EncodeToString(b)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(dir, ".system-id-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	_, werr := tmp.WriteString(v)
	cerr := tmp.Close()
	if werr != nil {
		return "", werr
	}
	if cerr != nil {
		return "", cerr
	}
	if err := os.Chmod(tmp.Name(), 0o600); err != nil {
		return "", err
	}
	if _, err := os.Stat(path); err == nil {
		if _, valid := read(path); !valid {
			os.Remove(path)
		}
	}
	beforePublish()
	if err := os.Link(tmp.Name(), path); err != nil {
		return "", err
	}
	return v, nil
}

// For is the system id as sent to the server at host: an HMAC of the
// stored secret over the lower-cased host, in the same form as the secret.
func For(host string) (string, error) {
	secret, err := Get()
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("mcp-hub system id\x00" + strings.ToLower(host)))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}
