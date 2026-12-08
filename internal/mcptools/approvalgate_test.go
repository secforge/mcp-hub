package mcptools

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"

	"github.com/secforge/mcp-hub/internal/approvals"
	"github.com/secforge/mcp-hub/internal/wire"
)

// The test phone's fingerprint, as the server lists it among approvers.
const testPhoneFingerprint = "5s3w8ZbPBmOuQFpOSMyhpm"

func TestAGuardedActAsksTheServersTextAndPassesTheAnswerOn(t *testing.T) {
	as := newApprovalServer(t)
	as.answer = func(rq approvals.Request, plain []byte) []approvals.Signed {
		return []approvals.Signed{sign(statementFor(rq, plain, rq.Choices[0], ""))}
	}
	const text = "Add **a@x.de** to Alpha?\n\nRef: `ar1:abc`"
	choices := []string{"yes", "no"}
	var mu sync.Mutex
	var proofs []*wire.ApprovalProof
	as.other = func(conn *websocket.Conn, typ string, raw []byte) {
		if typ != string(wire.TypeAddMembers) {
			return
		}
		var q wire.AddMembers
		json.Unmarshal(raw, &q)
		if q.Approval == nil {
			conn.WriteJSON(wire.Error{Type: wire.TypeError, ID: q.ID, Code: "approval_required",
				Message: "needs approval", ApprovalText: text, ApprovalChoices: choices,
				Approvers: []wire.ApproverRef{{Name: "Steffen", Email: "s@x.de",
					Fingerprints: []string{testPhoneFingerprint}}}})
			return
		}
		mu.Lock()
		proofs = append(proofs, q.Approval)
		mu.Unlock()
		conn.WriteJSON(wire.AddMembersAck{Type: wire.TypeAddMembersAck, ID: q.ID, OK: true, Added: 1})
	}
	h := connectApprovals(t, as)
	res := fileCall(t, h.handleAddMembers, map[string]any{"connection": testConn,
		"contacts": []any{"a@x.de"}, "history": "none"})
	m := requestIDIn.FindStringSubmatch(textOf(res))
	if res.IsError || m == nil || !strings.Contains(textOf(res), "APPROVAL NEEDED — nothing was done") ||
		!strings.Contains(textOf(res), "Asked steffen") {
		t.Fatalf("first call: %s", textOf(res))
	}
	id := m[1]
	as.mu.Lock()
	q := as.requests[0]
	as.mu.Unlock()
	if len(q.Approvers) != 1 || q.Approvers[0] != testPhoneFingerprint {
		t.Fatalf("asked: %+v", q)
	}
	received(t, h, "APPROVAL ANSWERED")

	res = fileCall(t, h.handleAddMembers, map[string]any{"connection": testConn,
		"contacts": []any{"a@x.de"}, "history": "none", "approval": id})
	if res.IsError || !strings.Contains(textOf(res), "Added 1") {
		t.Fatalf("repeat: %s", textOf(res))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(proofs) != 1 {
		t.Fatalf("proofs passed: %d", len(proofs))
	}
	var rq approvals.Request
	if err := json.Unmarshal([]byte(proofs[0].Request), &rq); err != nil || rq.Text != text ||
		strings.Join(rq.Choices, ",") != "yes,no" || rq.RequestID != id || proofs[0].Signature == "" ||
		!strings.Contains(proofs[0].Statement, approvals.Hash([]byte(proofs[0].Request))) {
		t.Fatalf("proof: %+v", proofs[0])
	}
}

func TestAnApprovalThatCannotCountIsNeverPassedOn(t *testing.T) {
	as := newApprovalServer(t)
	as.answer = func(rq approvals.Request, plain []byte) []approvals.Signed {
		return []approvals.Signed{sign(statementFor(rq, plain, "no", ""))}
	}
	sent := 0
	var mu sync.Mutex
	as.other = func(conn *websocket.Conn, typ string, raw []byte) {
		if typ != string(wire.TypeAddMembers) {
			return
		}
		var q wire.AddMembers
		json.Unmarshal(raw, &q)
		mu.Lock()
		sent++
		mu.Unlock()
		if q.Approval == nil {
			conn.WriteJSON(wire.Error{Type: wire.TypeError, ID: q.ID, Code: "approval_required",
				Message: "needs approval", ApprovalText: "Add?", ApprovalChoices: []string{"yes", "no"},
				Approvers: []wire.ApproverRef{{Name: "Someone", Fingerprints: []string{"unknownFingerprint"}}}})
		}
	}
	h := connectApprovals(t, as)
	res := fileCall(t, h.handleAddMembers, map[string]any{"connection": testConn,
		"contacts": []any{"a@x.de"}, "history": "none"})
	if !res.IsError || !strings.Contains(textOf(res), "no approver key file for any of their phones") ||
		!strings.Contains(textOf(res), "Someone") {
		t.Fatalf("no local approver: %s", textOf(res))
	}
	res = fileCall(t, h.handleAddMembers, map[string]any{"connection": testConn,
		"contacts": []any{"a@x.de"}, "history": "none", "approval": "rUnknownRequest0000000"})
	if !res.IsError || !strings.Contains(textOf(res), "has no approval request") {
		t.Fatalf("unknown id: %s", textOf(res))
	}
	res = fileCall(t, h.handleApprovalRequest, map[string]any{"connection": testConn, "approver": "steffen",
		"text": "Add?"})
	id := requestIDIn.FindStringSubmatch(textOf(res))[1]
	received(t, h, "APPROVAL ANSWERED")
	res = fileCall(t, h.handleAddMembers, map[string]any{"connection": testConn,
		"contacts": []any{"a@x.de"}, "history": "none", "approval": id})
	if !res.IsError || !strings.Contains(textOf(res), "answered NO") {
		t.Fatalf("a no: %s", textOf(res))
	}
	mu.Lock()
	defer mu.Unlock()
	if sent != 1 {
		t.Fatalf("%d additions sent; only the first, unapproved one should have been", sent)
	}
}
