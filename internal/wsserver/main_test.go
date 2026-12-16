package wsserver

import (
	"os"
	"testing"
)

// TestMain provides a default MCP_HUB_LOG_DIR for tests that don't care
// where the PoC session log ends up (tests that do care override it per-test
// via t.Setenv, which layers on top of this default safely). The config
// directory goes there too, so a client dial in these tests never stores a
// system id in this machine's own.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "mcp-hub-wsserver-logs")
	if err != nil {
		panic(err)
	}
	os.Setenv("MCP_HUB_LOG_DIR", dir)
	os.Setenv("MCP_HUB_CONNSTORE_DIR", dir)
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}
