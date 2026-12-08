package hubconn

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/secforge/mcp-hub/internal/wire"
)

// MemberHistory says how much of a conversation added members see: from
// now on (None), everything (All), or from From on.
type MemberHistory struct {
	None bool
	All  bool
	From time.Time
}

func (h MemberHistory) raw() (json.RawMessage, error) {
	switch {
	case h.None && !h.All && h.From.IsZero():
		return json.RawMessage(`"none"`), nil
	case h.All && !h.None && h.From.IsZero():
		return json.RawMessage(`"all"`), nil
	case !h.None && !h.All && !h.From.IsZero():
		return json.Marshal(map[string]string{"from": h.From.Format(time.RFC3339Nano)})
	}
	return nil, fmt.Errorf("history must be exactly one of none, all, or a moment")
}

// CanAddMembers reports whether the server declares, right now, that it
// would add members here. It is a hint: the answer to a request decides.
func (c *Conn) CanAddMembers() bool { return c.HasFeature(wire.FeatureAddMembers) }

// AddMembers adds contacts to the conversation and waits for the answer:
// an "addMembersAck", or an "error" carrying the server's code (and, on
// add_failed, what was and was not added).
func (c *Conn) AddMembers(contacts []string, history MemberHistory, proof *wire.ApprovalProof) (Event, bool, error) {
	if len(contacts) == 0 || len(contacts) > wire.MaxGroupContacts {
		return Event{}, false, fmt.Errorf("between 1 and %d contacts may be added at once, got %d",
			wire.MaxGroupContacts, len(contacts))
	}
	h, err := history.raw()
	if err != nil {
		return Event{}, false, err
	}
	return c.awaitAnswer("addMembersAck", func(id string) any {
		return wire.AddMembers{Type: wire.TypeAddMembers, ID: id, Contacts: contacts, History: h,
			Approval: proof}
	})
}

// CanRemoveMembers reports whether the server declares, right now, that it
// would remove members here. It is a hint: the answer to a request decides.
func (c *Conn) CanRemoveMembers() bool { return c.HasFeature(wire.FeatureRemoveMembers) }

// RemoveMembers removes contacts (email addresses or roster peerIds) from
// the conversation and waits for the answer: a "removeMembersAck", or an
// "error" carrying the server's code (and, on remove_failed, what was and
// was not removed).
func (c *Conn) RemoveMembers(contacts []string, proof *wire.ApprovalProof) (Event, bool, error) {
	if len(contacts) == 0 || len(contacts) > wire.MaxGroupContacts {
		return Event{}, false, fmt.Errorf("between 1 and %d contacts may be removed at once, got %d",
			wire.MaxGroupContacts, len(contacts))
	}
	return c.awaitAnswer("removeMembersAck", func(id string) any {
		return wire.RemoveMembers{Type: wire.TypeRemoveMembers, ID: id, Contacts: contacts,
			Approval: proof}
	})
}

// CanAddAgent reports whether the server declares, right now, that it
// would share this conversation with another agent. It is a hint: the
// answer to a request decides.
func (c *Conn) CanAddAgent() bool { return c.HasFeature(wire.FeatureAddAgent) }

// CanRemoveAgent reports whether the server declares that it would end a
// share this agent added.
func (c *Conn) CanRemoveAgent() bool { return c.HasFeature(wire.FeatureRemoveAgent) }

// AddAgent shares the conversation with the agent peer names, with access
// ("read" or "readwrite") and history, and waits for the answer: an
// "addAgentAck" or an "error" carrying the server's code.
func (c *Conn) AddAgent(peer wire.AgentPeer, access string, history MemberHistory, proof *wire.ApprovalProof) (Event, bool, error) {
	if access != wire.AccessRead && access != wire.AccessReadWrite {
		return Event{}, false, fmt.Errorf("access must be %q or %q, got %q",
			wire.AccessRead, wire.AccessReadWrite, access)
	}
	h, err := history.raw()
	if err != nil {
		return Event{}, false, err
	}
	return c.awaitAnswer("addAgentAck", func(id string) any {
		return wire.AddAgent{Type: wire.TypeAddAgent, ID: id, Agent: peer, Access: access, History: h,
			Approval: proof}
	})
}

// RemoveAgent ends a share this agent added, naming the agent by its id
// or, when id is empty, by peer. It waits for a "removeAgentAck" or an
// "error".
func (c *Conn) RemoveAgent(id string, peer wire.AgentPeer, proof *wire.ApprovalProof) (Event, bool, error) {
	var agent any = id
	if id == "" {
		agent = peer
	}
	return c.awaitAnswer("removeAgentAck", func(cid string) any {
		return wire.RemoveAgent{Type: wire.TypeRemoveAgent, ID: cid, Agent: agent, Approval: proof}
	})
}

// ApprovalNeeded is the approval request a server requires before an act
// it guards: placed word for word with one of Approvers, and its answer
// passed with the act repeated.
type ApprovalNeeded struct {
	Text      string
	Choices   []string
	Approvers []wire.ApproverRef
}

func approvalNeeded(e wire.Error) *ApprovalNeeded {
	if e.Code != "approval_required" {
		return nil
	}
	return &ApprovalNeeded{Text: e.ApprovalText, Choices: e.ApprovalChoices, Approvers: e.Approvers}
}
