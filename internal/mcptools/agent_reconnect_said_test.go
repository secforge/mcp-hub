package mcptools

import (
	"testing"
	"time"

	"github.com/secforge/mcp-hub/internal/agenttest"
	"github.com/secforge/mcp-hub/internal/wire"
)

// Once the reader was told the agent connection is down, its return is
// pushed too: "you will be told when it succeeds" is a promise.
func TestAReconnectAfterAnAnnouncedDropIsPushed(t *testing.T) {
	prevGrace, prevMin := downGrace, downMin
	downGrace, downMin = 10*time.Millisecond, 10*time.Millisecond
	defer func() { downGrace, downMin = prevGrace, prevMin }()
	in := newHarnessInbox(t)
	srv := agenttest.New(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	h := NewHub()
	connectAgentForTest(t, h, srv)
	hold := make(chan struct{})
	srv.HoldDial = hold
	srv.Drop()
	waitUntil(t, "the drop to be pushed", func() bool { return in.has("is DOWN") })
	srv.HoldDial = nil
	close(hold)
	waitUntil(t, "the return to be pushed", func() bool { return in.has("reconnected by itself") })
}
