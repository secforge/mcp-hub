package systemid

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/secforge/mcp-hub/internal/wire"
)

func TestGetCreatesOnceAndReuses(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MCP_HUB_CONNSTORE_DIR", dir)
	a, err := Get()
	if err != nil {
		t.Fatal(err)
	}
	b, err := Get()
	if err != nil || a != b {
		t.Fatalf("second Get: %q, %v; first %q", b, err, a)
	}
	if !wire.ValidSystemID(a) || len(a) != 43 {
		t.Fatalf("value %q", a)
	}
	st, err := os.Stat(filepath.Join(dir, "system-id"))
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("file: %v %v", st, err)
	}
}

func TestGetReplacesAGarbageFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MCP_HUB_CONNSTORE_DIR", dir)
	path := filepath.Join(dir, "system-id")
	os.WriteFile(path, []byte("bad value!"), 0o600)
	v, err := Get()
	if err != nil || !wire.ValidSystemID(v) || len(v) != 43 {
		t.Fatalf("Get: %q, %v", v, err)
	}
	if raw, _ := os.ReadFile(path); string(raw) != v {
		t.Fatalf("file holds %q, not %q", raw, v)
	}
}

func TestGetFailsWithoutAWritableDir(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes anywhere")
	}
	parent := t.TempDir()
	os.Chmod(parent, 0o500)
	t.Cleanup(func() { os.Chmod(parent, 0o700) })
	t.Setenv("MCP_HUB_CONNSTORE_DIR", filepath.Join(parent, "cfg"))
	if v, err := Get(); err == nil {
		t.Fatalf("Get returned %q without a writable directory", v)
	}
}

// Two processes creating the value at once agree on one: the one that
// loses the race takes the winner's instead of keeping its own.
func TestALosingCreatorTakesTheStoredValue(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MCP_HUB_CONNSTORE_DIR", dir)
	other := "OtherProcessWonTheRace_0123456789abcdefghij"
	beforePublish = func() { os.WriteFile(filepath.Join(dir, "system-id"), []byte(other), 0o600) }
	t.Cleanup(func() { beforePublish = func() {} })
	v, err := Get()
	if err != nil || v != other {
		t.Fatalf("Get: %q, %v; want the other process's %q", v, err, other)
	}
}

// What a server sees is derived per server: two servers cannot match it
// against each other, and neither learns the stored secret.
func TestForDerivesOneValuePerServer(t *testing.T) {
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	secret, err := Get()
	if err != nil {
		t.Fatal(err)
	}
	a1, err1 := For("relay.example:443")
	a2, err2 := For("RELAY.example:443")
	b, err3 := For("other.example")
	if err1 != nil || err2 != nil || err3 != nil {
		t.Fatal(err1, err2, err3)
	}
	if a1 != a2 || a1 == b || a1 == secret || b == secret {
		t.Fatalf("a1 %q a2 %q b %q secret %q", a1, a2, b, secret)
	}
	if !wire.ValidSystemID(a1) || !wire.ValidSystemID(b) {
		t.Fatalf("invalid derived values %q %q", a1, b)
	}
}
