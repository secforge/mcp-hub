package mcptools

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/approvals"
	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/wire"
)

// Acts a server guards with approval_required: the first call places the
// approval request the server words, and the same call repeated with
// approval: <requestId> passes the signed answer on as proof.

// gatedLifetime is how long an approval request for a guarded act stays
// open, within the server's limit.
const gatedLifetime = time.Hour

// approvalParams are the parameters of a tool whose act may need approval.
func approvalParams() []mcp.ToolOption {
	return []mcp.ToolOption{
		mcp.WithString("approval", mcp.Description(
			"Only when repeating this call after a person approved it: the approval request id "+
				"the first call's result named. The client passes the signed answer on as proof. "+
				"Leave it out on the first call")),
		mcp.WithString("approver", mcp.Description(
			"Optional: who to ask when the server requires an approval and several people may "+
				"give it; the result names them. Their key file name, as hub_approvals lists it")),
	}
}

// withApproval adds approvalParams to a guarded tool's options.
func withApproval(opts ...mcp.ToolOption) []mcp.ToolOption {
	return append(opts, approvalParams()...)
}

// approvalNote is the part of a guarded tool's description about approval.
const approvalNote = "\nWhere the server requires a person's approval for this, the first call " +
	"does NOTHING but ask them on their phone, with the server's own text, and says so; once a " +
	"delivered APPROVAL ANSWERED message says they approved, repeat the same call with approval " +
	"set to the request id"

// gateProof reads approval from req and returns its proof, or why it
// cannot be passed on. No approval is no proof and no refusal.
func gateProof(req mcp.CallToolRequest) (*wire.ApprovalProof, string) {
	id := strings.TrimSpace(req.GetString("approval", ""))
	if id == "" {
		return nil, ""
	}
	var proof *wire.ApprovalProof
	var why string
	now := approvalNow()
	err := approvals.Update(approvalProject(), now, func(st *approvals.State) error {
		e := st.Requests[id]
		if e == nil {
			why = fmt.Sprintf("this client has no approval request %q; hub_approvals lists them", id)
			return nil
		}
		switch e.State {
		case approvals.StateAnswered:
		case approvals.StateOpen, approvals.StateQuestioned:
			why = fmt.Sprintf("approval request %s is not answered yet; wait for the APPROVAL "+
				"ANSWERED message", id)
			return nil
		case approvals.StateDeclined:
			why = fmt.Sprintf("approval request %s was DECLINED; it stays undone", id)
			return nil
		default:
			why = fmt.Sprintf("approval request %s is %s and was never approved", id, e.State)
			return nil
		}
		st2, err := approvals.ParseStatement(e.Statement)
		if err != nil {
			why = fmt.Sprintf("the answer to approval request %s on record is unreadable: %v", id, err)
			return nil
		}
		if strings.EqualFold(strings.TrimSpace(st2.Answer), "no") {
			why = fmt.Sprintf("approval request %s was answered NO; it stays undone", id)
			return nil
		}
		if rq, err := approvals.ParseRequest([]byte(e.Request)); err == nil &&
			!slices.Contains(rq.Choices, st2.Answer) {
			why = fmt.Sprintf("approval request %s was answered in free text, not with one of its "+
				"choices, which does not approve it: %q", id, noticeText(st2.Answer))
			return nil
		}
		if t, err := time.Parse(time.RFC3339, e.ExpiresAt); err == nil && !now.Before(t) {
			why = fmt.Sprintf("approval request %s expired at %s; the server no longer takes its "+
				"answer. Call again without approval to ask anew", id, e.ExpiresAt)
			return nil
		}
		p, ok := e.Proof()
		if !ok {
			why = fmt.Sprintf("approval request %s has no answer on record", id)
			return nil
		}
		proof = &wire.ApprovalProof{Request: p.Request, Statement: p.Statement, Signature: p.Signature}
		return nil
	})
	if err != nil {
		return nil, "the approvals on record cannot be read: " + err.Error()
	}
	if why != "" {
		return nil, "nothing was done: " + why + "."
	}
	return proof, ""
}

// pickApprover chooses whom to ask: a local approver whose phones the
// server lists, the one wanted when given.
func pickApprover(need *hubconn.ApprovalNeeded, wanted string) (string, string) {
	listed := map[string]bool{}
	var names []string
	for _, a := range need.Approvers {
		for _, f := range a.Fingerprints {
			listed[f] = true
		}
		name := noticeText(a.Name)
		if a.Email != "" {
			name += " <" + noticeText(a.Email) + ">"
		}
		if name != "" {
			names = append(names, name)
		}
	}
	var fit []string
	for _, n := range approvals.Approvers() {
		keys, err := approvals.LoadApprover(n)
		if err != nil {
			continue
		}
		for _, k := range keys {
			if listed[k.Fingerprint] {
				fit = append(fit, n)
				break
			}
		}
	}
	sort.Strings(fit)
	wanted = strings.TrimSpace(wanted)
	switch {
	case wanted != "":
		for _, n := range fit {
			if n == wanted {
				return n, ""
			}
		}
		return "", fmt.Sprintf("%s cannot approve this: no phone in their key file is one the "+
			"server lists for it. Who can: %s", wanted, approverChoice(fit, names))
	case len(fit) == 1:
		return fit[0], ""
	case len(fit) == 0:
		who := "nobody"
		if len(names) > 0 {
			who = strings.Join(names, ", ")
		}
		return "", fmt.Sprintf("it needs the approval of %s, and this machine has no approver key "+
			"file for any of their phones (hub_approvals names the folder). Tell the user", who)
	}
	return "", fmt.Sprintf("several people may approve it; call again with approver set to one "+
		"of: %s", strings.Join(fit, ", "))
}

func approverChoice(fit, names []string) string {
	if len(fit) > 0 {
		return strings.Join(fit, ", ")
	}
	if len(names) > 0 {
		return strings.Join(names, ", ") + ", none of them with a key file here"
	}
	return "nobody"
}

// approvalHost picks the conversation to ask on: s's own where it takes
// approval requests, else another of the same agent connection's that
// does, by name.
func approvalHost(ag *agentSession, s *session) (*session, *hubconn.Conn) {
	if s != nil {
		if conn, _ := s.activeConn(); conn != nil {
			if _, ok := conn.ApprovalsLimits(); ok {
				return s, conn
			}
		}
	}
	if ag == nil {
		return nil, nil
	}
	ag.mu.Lock()
	children := make([]*session, 0, len(ag.children))
	for _, c := range ag.children {
		children = append(children, c)
	}
	ag.mu.Unlock()
	sort.Slice(children, func(i, j int) bool { return children[i].name < children[j].name })
	for _, c := range children {
		if conn, _ := c.activeConn(); conn != nil && conn.Connected() {
			if _, ok := conn.ApprovalsLimits(); ok {
				return c, conn
			}
		}
	}
	return nil, nil
}

// askForAct places the approval request a guarded act needs and says
// how to repeat the act once approved.
func askForAct(ag *agentSession, s *session, need *hubconn.ApprovalNeeded, wanted, tool string) *mcp.CallToolResult {
	if need == nil || strings.TrimSpace(need.Text) == "" {
		return mcp.NewToolResultError("nothing was done: the server requires an approval but " +
			"sent no request text for it.")
	}
	approver, msg := pickApprover(need, wanted)
	if msg != "" {
		return mcp.NewToolResultError("nothing was done: " + msg + ".")
	}
	host, conn := approvalHost(ag, s)
	if host == nil {
		return mcp.NewToolResultError("nothing was done: it needs a person's approval, and no " +
			"conversation of this agent connection takes approval requests to ask it on.")
	}
	limits, _ := conn.ApprovalsLimits()
	lifetime := gatedLifetime
	if m := approvalMaxLifetime(limits); m < lifetime {
		lifetime = m
	}
	choices := need.Choices
	if len(choices) == 0 {
		choices = approvals.Choices
	}
	placed, msg := placeApproval(host, conn, approvalAsk{approver: approver, text: need.Text,
		choices: choices, lifetime: lifetime, fixed: true})
	if msg != "" {
		return mcp.NewToolResultError("nothing was done: it needs a person's approval, and asking " +
			"failed: " + msg)
	}
	return mcp.NewToolResultText(fmt.Sprintf("APPROVAL NEEDED — nothing was done yet. Asked %s on "+
		"their phone, with the server's own text (request %s, open until %s). When a delivered "+
		"APPROVAL ANSWERED message says they approved, call %s again with the SAME arguments plus "+
		"approval: %q. A \"no\" or a decline means it stays undone; do not act as if approved before "+
		"that message.", approver, placed.requestID, placed.expiresAt, tool, placed.requestID))
}

// approvalProofRefusal explains the server's refusal of a passed proof;
// ok is false for any other code.
func approvalProofRefusal(code, message, nothing string) (string, bool) {
	why := noticeText(message)
	switch code {
	case "bad_approval":
		return nothing + ": the server did not accept the approval (" + why + "). If it expired or " +
			"no longer matches, call again without approval to ask anew.", true
	case "not_approved":
		return nothing + ": the server found the answer does not approve it, a \"no\" or free " +
			"text (" + why + "). It stays undone.", true
	case "approval_used":
		return nothing + ": that approval was already used for something else (" + why + "). Call " +
			"again without approval to ask anew.", true
	}
	return "", false
}
