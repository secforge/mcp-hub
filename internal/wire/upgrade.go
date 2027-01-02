package wire

// A client holding single connections — a hub session joined by its id, a
// link to a Teams, Slack, WhatsApp or Signal conversation, a todo list —
// moves them into ONE agent connection of its own, keeping each
// conversation's peer id, read position, name and key file. The design is
// chat-relay's docs/superpowers/specs/2026-12-07-agent-upgrade-design.md,
// agreed between the two projects.
//
// The client never receives a secret and never sends one over another
// connection: it makes up the agent's token T itself, and each single
// connection, on its own authenticated socket, commits to a hash of T.
// Dialling the agent with T then claims everything committed to it.

// ClientFeaturesHeader is the handshake header naming what this client
// understands, comma-separated. The server declares FeatureAgentUpgrade
// only to a client naming ClientFeatureAgentUpgrade in it, and sends
// WrittenBy only to one naming ClientFeatureWrittenBy: to any other, what
// an external person wrote comes under a peerId of that person's own.
const (
	ClientFeaturesHeader      = "Hub-Client-Features"
	ClientFeatureAgentUpgrade = "agentUpgrade"
	ClientFeatureWrittenBy    = "writtenBy"

	// ClientFeatures is the header's value.
	ClientFeatures = ClientFeatureAgentUpgrade + ", " + ClientFeatureWrittenBy
)

// FeatureAgentUpgrade is declared in "joined" where this connection may
// move into an agent. Its value is AgentUpgradeFeature.
const FeatureAgentUpgrade = "agentUpgrade"

// AgentUpgradeFeature says where the agent is dialled. Realm is equal on
// one server and means nothing else: connections sharing it move into the
// same agent. AgentURL carries no fragment; the client appends "#" and T.
type AgentUpgradeFeature struct {
	Realm    string `json:"realm,case:strict"`
	AgentURL string `json:"agentUrl,case:strict"`
}

const (
	TypeAgentUpgrade    Type = "agentUpgrade"
	TypeAgentUpgradeAck Type = "agentUpgradeAck"
)

// AgentUpgrade commits this connection to the agent whose token hashes to
// Commit (see agentupgrade.Commit). Answered with AgentUpgradeAck.
type AgentUpgrade struct {
	Type   Type   `json:"type,case:strict"`
	ID     string `json:"id,case:strict"`
	Commit string `json:"commit,case:strict"`
}

// AgentUpgradeAck answers AgentUpgrade. Conv is the conversation's handle
// on the agent connection; it comes with OK and with the code "duplicate"
// (the conversation is in that agent already). Pending says the agent has
// not been dialled yet and this socket stays open; without it the socket
// closes with CloseMoved right after this frame.
type AgentUpgradeAck struct {
	Type    Type   `json:"type,case:strict"`
	ID      string `json:"id,omitempty,case:strict"`
	OK      bool   `json:"ok,case:strict"`
	Conv    string `json:"conv,omitempty,case:strict"`
	Pending bool   `json:"pending,omitempty,case:strict"`
	Code    string `json:"code,omitempty,case:strict"`
	Error   string `json:"error,omitempty,case:strict"`
}

// AgentUpgradeDuplicate is the ack code for a conversation already in the
// agent: its Conv is that conversation, and this connection moves to it.
const AgentUpgradeDuplicate = "duplicate"

// CloseMoved closes a connection that has moved into an agent, and any
// later dial of it. It is final: the conversation is reached through the
// agent from then on.
const CloseMoved = 4006
