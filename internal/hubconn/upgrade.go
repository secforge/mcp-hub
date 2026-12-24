package hubconn

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/gorilla/websocket"

	"github.com/secforge/mcp-hub/internal/wire"
)

// AgentUpgradeOffer is what the server declared about moving this
// connection into an agent, when it declared it in a shape this client
// can use: a realm, and an agent URL to dial that carries no credential.
func (c *Conn) AgentUpgradeOffer() (wire.AgentUpgradeFeature, bool) {
	raw, ok := c.features[wire.FeatureAgentUpgrade]
	if !ok {
		return wire.AgentUpgradeFeature{}, false
	}
	var f wire.AgentUpgradeFeature
	if json.Unmarshal(raw, &f) != nil || f.Realm == "" || strings.Contains(f.AgentURL, "#") ||
		!(strings.HasPrefix(f.AgentURL, "wss://") || strings.HasPrefix(f.AgentURL, "ws://")) {
		return wire.AgentUpgradeFeature{}, false
	}
	return f, true
}

// AgentUpgrade commits this connection to the agent whose token hashes to
// commit and waits for the answer: an "agentUpgradeAck", or an "error".
// answered is false when no answer came in time or the connection ended.
func (c *Conn) AgentUpgrade(commit string) (Event, bool, error) {
	return c.awaitAnswer("agentUpgradeAck", func(id string) any {
		return wire.AgentUpgrade{Type: wire.TypeAgentUpgrade, ID: id, Commit: commit}
	})
}

// RefusedError is a dial the server answered with an "error" frame in
// place of "joined".
type RefusedError struct {
	Code string
	Text string
	// Retryable is the server saying the same request may succeed later.
	Retryable bool
}

func (e *RefusedError) Error() string {
	return fmt.Sprintf("the server refused: %s (%s)", e.Text, e.Code)
}

// codeMoved is the error code a server answers a dial of a moved
// identity with, before closing with wire.CloseMoved.
const codeMoved = "moved"

// Moved reports whether err is a dial the server answered as moved into
// an agent: the "moved" error frame, or the wire.CloseMoved close.
func Moved(err error) bool {
	var ce *websocket.CloseError
	var re *RefusedError
	return (errors.As(err, &ce) && ce.Code == wire.CloseMoved) || (errors.As(err, &re) && re.Code == codeMoved)
}

// MovedAway reports whether the server closed this connection because it
// moved into an agent.
func (c *Conn) MovedAway() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeCode == wire.CloseMoved
}
