package mcptools

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/secforge/mcp-hub/internal/agenttest"
	"github.com/secforge/mcp-hub/internal/approvals"
	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/wire"
)

// approverOnDisk writes the test phone's key file for "steffen".
func approverOnDisk(t *testing.T) {
	t.Helper()
	t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())
	os.MkdirAll(approvals.ApproversDir(), 0o700)
	os.WriteFile(approvals.ApproverFile("steffen"), []byte(phoneKeyLine+"\n"), 0o600)
}

// takeApprovals makes srv take approvals on the agent connection itself;
// its phone answers yes at once, or every request is refused with refuse.
func takeApprovals(srv *agenttest.Server, refuse string) {
	if srv.AgentFeatures == nil {
		srv.AgentFeatures = map[string]json.RawMessage{}
	}
	srv.AgentFeatures["approvals"] = json.RawMessage(`{"maxEnvelopeBytes":65536,"maxLifetimeSeconds":604800,"decline":true,"questions":true}`)
	phone, _ := age.ParseX25519Identity(phoneIdentity)
	srv.OnApproval = func(typ wire.Type, raw []byte) []any {
		switch typ {
		case wire.TypeApprovalRequest:
			var q wire.ApprovalRequest
			json.Unmarshal(raw, &q)
			if refuse != "" {
				return []any{wire.Error{Type: wire.TypeError, ID: q.ID, Code: refuse, Message: "refused"}}
			}
			out := []any{wire.ApprovalRequestAck{Type: wire.TypeApprovalRequestAck, ID: q.ID, OK: true,
				RequestID: q.RequestID, State: "open"}}
			plain, err := approvals.Open(q.Envelope, phone, 1<<16)
			if err != nil {
				return out
			}
			var rq approvals.Request
			json.Unmarshal(plain, &rq)
			asker, _ := age.ParseX25519Recipient(rq.Asker.AgeRecipient)
			body, _ := json.Marshal(sign(statementFor(rq, plain, rq.Choices[0], "")))
			return append(out, wire.ApprovalAnswer{Type: wire.TypeApprovalAnswer, RequestID: rq.RequestID,
				Envelope: sealTo(body, asker), AnsweredAt: rq.CreatedAt})
		case wire.TypeApprovalWithdraw:
			var w wire.ApprovalWithdraw
			json.Unmarshal(raw, &w)
			return []any{wire.ApprovalWithdrawAck{Type: wire.TypeApprovalWithdrawAck, ID: w.ID, OK: true,
				State: "withdrawn"}}
		}
		return nil
	}
}

// agentApprovalServer is an agent connection that takes approvals on the
// connection itself, connected as "desk".
func agentApprovalServer(t *testing.T, refuse string) (*agenttest.Server, *Hub) {
	t.Helper()
	approverOnDisk(t)
	srv := agenttest.New(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	takeApprovals(srv, refuse)
	h := NewHub()
	connectAgentForTest(t, h, srv)
	return srv, h
}

// sentTopLevel is every top-level frame of type typ the client sent.
func sentTopLevel(srv *agenttest.Server, typ wire.Type) []json.RawMessage {
	var out []json.RawMessage
	for _, raw := range srv.Controls() {
		if wire.FrameType(raw) == typ {
			out = append(out, raw)
		}
	}
	return out
}

func TestAnAgentAsksForApprovalOnItsOwnConnection(t *testing.T) {
	srv, h := agentApprovalServer(t, "")
	child := childNamed(t, h, "conv-1").name
	res := fileCall(t, h.handleApprovalRequest, map[string]any{"connection": child, "approver": "steffen",
		"text": "Deploy?"})
	if res.IsError {
		t.Fatalf("request: %s", textOf(res))
	}
	id := requestIDIn.FindStringSubmatch(textOf(res))[1]
	if len(sentTopLevel(srv, wire.TypeApprovalRequest)) != 1 {
		t.Fatal("the request was not sent top-level on the agent connection")
	}
	for _, f := range srv.Frames("conv-1") {
		if strings.HasPrefix(string(f.Type), "approval") {
			t.Fatalf("an approval frame went into the conversation: %s", f.Raw)
		}
	}
	waitUntil(t, "the answer to be acked on the agent connection", func() bool {
		return len(sentTopLevel(srv, wire.TypeApprovalAnswerAck)) == 1
	})
	res = fileCall(t, h.handleApprovals, map[string]any{"requestId": id})
	if !strings.Contains(textOf(res), "ANSWERED") {
		t.Fatalf("approvals: %s", textOf(res))
	}
	e := loadEntry(t, id)
	if e.Connection != "desk" {
		t.Fatalf("recorded under %q, not the agent", e.Connection)
	}
}

func TestAnAgentMayNotAskARefusalSaysSo(t *testing.T) {
	_, h := agentApprovalServer(t, "not_allowed")
	res := fileCall(t, h.handleApprovalRequest, map[string]any{"connection": "desk", "approver": "steffen",
		"text": "Deploy?"})
	if !res.IsError || !strings.Contains(textOf(res), "has not allowed this agent") {
		t.Fatalf("refusal: %s", textOf(res))
	}
}

func TestARequestAskedOnAConversationIsWithdrawnOnTheAgent(t *testing.T) {
	srv, h := agentApprovalServer(t, "")
	child := childNamed(t, h, "conv-1").name
	err := approvals.Update(approvalProject(), approvalNow(), func(st *approvals.State) error {
		st.Requests["old-request-1"] = &approvals.Entry{RequestID: "old-request-1", Approver: "steffen",
			Connection: child, ExpiresAt: approvalNow().Add(3600e9).UTC().Format("2006-01-02T15:04:05Z"),
			State: approvals.StateOpen}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	res := fileCall(t, h.handleApprovalWithdraw, map[string]any{"connection": "desk", "requestId": "old-request-1"})
	if res.IsError {
		t.Fatalf("withdraw: %s", textOf(res))
	}
	if len(sentTopLevel(srv, wire.TypeApprovalWithdraw)) != 1 {
		t.Fatal("the withdraw was not sent on the agent connection")
	}
}

func loadEntry(t *testing.T, id string) approvals.Entry {
	t.Helper()
	var e approvals.Entry
	_ = approvals.Update(approvalProject(), approvalNow(), func(st *approvals.State) error {
		if p := st.Requests[id]; p != nil {
			e = *p
		}
		return nil
	})
	return e
}

func TestAStartNeedingApprovalAsksOnTheAgentConnection(t *testing.T) {
	approverOnDisk(t)
	srv := startServer(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	takeApprovals(srv, "")
	srv.OnStart = func(q wire.StartConversation) any {
		return wire.Error{Type: wire.TypeError, ID: q.ID, Code: "approval_required", Message: "needs approval",
			ApprovalText: "Start a chat with hasan?", ApprovalChoices: []string{"yes", "no"},
			Approvers: []wire.ApproverRef{{Name: "Steffen", Fingerprints: []string{testPhoneFingerprint}}}}
	}
	h := NewHub()
	connectAgentForTest(t, h, srv)
	res, _ := h.handleStartConversation(context.Background(), startReq("desk", "assistant@secforge.de", "hasan@example.com"))
	if !strings.Contains(textOf(res), "APPROVAL NEEDED") {
		t.Fatalf("result: %s", textOf(res))
	}
	if len(sentTopLevel(srv, wire.TypeApprovalRequest)) != 1 {
		t.Fatal("the approval was not asked on the agent connection")
	}
}

func TestTheAnswerNoticeReachesTheReader(t *testing.T) {
	_, h := agentApprovalServer(t, "")
	h.takeAutoReconnectNote()
	res := fileCall(t, h.handleApprovalRequest, map[string]any{"connection": "desk", "approver": "steffen",
		"text": "Deploy?"})
	if res.IsError {
		t.Fatalf("request: %s", textOf(res))
	}
	var notes string
	waitUntil(t, "the APPROVAL ANSWERED notice", func() bool {
		notes += h.takeAutoReconnectNote()
		return strings.Contains(notes, "APPROVAL ANSWERED")
	})
}

func TestAnAgentSocketClosedUnusedLeavesAnAnswerForTheNextOne(t *testing.T) {
	approverOnDisk(t)
	srv := agenttest.New(t, agentGrant("conv-1", "Alpha", wire.AccessReadWrite))
	srv.AfterAssignments = []any{wire.ApprovalAnswer{Type: wire.TypeApprovalAnswer, RequestID: "pending-answer-1",
		Envelope: "not an envelope", AnsweredAt: "2026-12-17T00:00:00Z"}}
	_, a, err := hubconn.DialAny(srv.Link(), hubconn.DialOptions{ReconnectSecret: "s"})
	if err != nil || a == nil {
		t.Fatalf("dial: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	a.Close()
	time.Sleep(100 * time.Millisecond)
	if n := len(sentTopLevel(srv, wire.TypeApprovalAnswerAck)); n != 0 {
		t.Fatal("a socket nobody used acked an answer, so its notice is lost")
	}
}

func TestARequestOfAConversationSinceGoneIsStillTheAgents(t *testing.T) {
	srv, h := agentApprovalServer(t, "")
	err := approvals.Update(approvalProject(), approvalNow(), func(st *approvals.State) error {
		st.Requests["gone-request-1"] = &approvals.Entry{RequestID: "gone-request-1", Approver: "steffen",
			Connection: "desk-revoked-1a2b3c", ExpiresAt: approvalNow().Add(time.Hour).UTC().Format(time.RFC3339),
			State: approvals.StateOpen}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	res := fileCall(t, h.handleApprovalWithdraw, map[string]any{"connection": "desk", "requestId": "gone-request-1"})
	if res.IsError {
		t.Fatalf("withdraw: %s", textOf(res))
	}
	if e := loadEntry(t, "gone-request-1"); e.State != approvals.StateWithdrawn {
		t.Fatalf("state %s", e.State)
	}
	if len(sentTopLevel(srv, wire.TypeApprovalWithdraw)) != 1 {
		t.Fatal("no withdraw sent")
	}
}

func TestALateApprovalReplyIsSaid(t *testing.T) {
	orig := hubconn.AckWaitTimeout
	hubconn.AckWaitTimeout = 100 * time.Millisecond
	t.Cleanup(func() { hubconn.AckWaitTimeout = orig })
	srv, h := agentApprovalServer(t, "")
	srv.OnApproval = func(typ wire.Type, raw []byte) []any {
		if typ != wire.TypeApprovalRequest {
			return nil
		}
		var q wire.ApprovalRequest
		json.Unmarshal(raw, &q)
		time.Sleep(300 * time.Millisecond)
		return []any{wire.Error{Type: wire.TypeError, ID: q.ID, Code: "not_allowed", Message: "refused"}}
	}
	h.takeAutoReconnectNote()
	res := fileCall(t, h.handleApprovalRequest, map[string]any{"connection": "desk", "approver": "steffen",
		"text": "Deploy?"})
	if !res.IsError || !strings.Contains(textOf(res), "did not answer") {
		t.Fatalf("request: %s", textOf(res))
	}
	var notes string
	waitUntil(t, "a notice about the late refusal", func() bool {
		notes += h.takeAutoReconnectNote()
		return strings.Contains(notes, "late") && strings.Contains(notes, "approval")
	})
}

func TestAQuestionAndARevisionTravelOnTheAgentConnection(t *testing.T) {
	srv, h := agentApprovalServer(t, "")
	phone, _ := age.ParseX25519Identity(phoneIdentity)
	srv.OnApproval = func(typ wire.Type, raw []byte) []any {
		switch typ {
		case wire.TypeApprovalRequest:
			var q wire.ApprovalRequest
			json.Unmarshal(raw, &q)
			plain, _ := approvals.Open(q.Envelope, phone, 1<<16)
			var rq approvals.Request
			json.Unmarshal(plain, &rq)
			asker, _ := age.ParseX25519Recipient(rq.Asker.AgeRecipient)
			body, _ := json.Marshal(signQuestion(rq, plain, "Which one?", approvals.QuestionPrefix))
			return []any{
				wire.ApprovalRequestAck{Type: wire.TypeApprovalRequestAck, ID: q.ID, OK: true, RequestID: q.RequestID, State: "open"},
				wire.ApprovalQuestion{Type: wire.TypeApprovalQuestion, RequestID: q.RequestID,
					Envelope: sealTo(body, asker), AskedAt: rq.CreatedAt},
			}
		case wire.TypeApprovalRevise:
			var v wire.ApprovalRevise
			json.Unmarshal(raw, &v)
			plain, _ := approvals.Open(v.Envelope, phone, 1<<16)
			var rq approvals.Request
			json.Unmarshal(plain, &rq)
			asker, _ := age.ParseX25519Recipient(rq.Asker.AgeRecipient)
			body, _ := json.Marshal(sign(statementFor(rq, plain, "yes", "")))
			return []any{
				wire.ApprovalReviseAck{Type: wire.TypeApprovalReviseAck, ID: v.ID, OK: true, RequestID: v.RequestID, State: "open"},
				wire.ApprovalAnswer{Type: wire.TypeApprovalAnswer, RequestID: rq.RequestID,
					Envelope: sealTo(body, asker), AnsweredAt: rq.CreatedAt},
			}
		}
		return nil
	}
	h.takeAutoReconnectNote()
	res := fileCall(t, h.handleApprovalRequest, map[string]any{"connection": "desk", "approver": "steffen",
		"text": "Export?"})
	if res.IsError {
		t.Fatalf("request: %s", textOf(res))
	}
	id := requestIDIn.FindStringSubmatch(textOf(res))[1]
	var notes string
	waitUntil(t, "the question", func() bool {
		notes += h.takeAutoReconnectNote()
		return strings.Contains(notes, "QUESTION from")
	})
	if len(sentTopLevel(srv, wire.TypeApprovalQuestionAck)) != 1 {
		t.Fatal("the question was not acked on the agent connection")
	}
	res = fileCall(t, h.handleApprovalRevise, map[string]any{"connection": "desk", "requestId": id,
		"text": "The monthly export?"})
	if res.IsError {
		t.Fatalf("revise: %s", textOf(res))
	}
	waitUntil(t, "the answer to the revision", func() bool {
		notes += h.takeAutoReconnectNote()
		return strings.Contains(notes, "APPROVAL ANSWERED")
	})
}

func TestTheSameAnswerTwiceIsSaidOnce(t *testing.T) {
	srv, h := agentApprovalServer(t, "")
	phone, _ := age.ParseX25519Identity(phoneIdentity)
	srv.OnApproval = func(typ wire.Type, raw []byte) []any {
		if typ != wire.TypeApprovalRequest {
			return nil
		}
		var q wire.ApprovalRequest
		json.Unmarshal(raw, &q)
		plain, _ := approvals.Open(q.Envelope, phone, 1<<16)
		var rq approvals.Request
		json.Unmarshal(plain, &rq)
		asker, _ := age.ParseX25519Recipient(rq.Asker.AgeRecipient)
		body, _ := json.Marshal(sign(statementFor(rq, plain, "yes", "")))
		answer := wire.ApprovalAnswer{Type: wire.TypeApprovalAnswer, RequestID: rq.RequestID,
			Envelope: sealTo(body, asker), AnsweredAt: rq.CreatedAt}
		return []any{wire.ApprovalRequestAck{Type: wire.TypeApprovalRequestAck, ID: q.ID, OK: true,
			RequestID: q.RequestID, State: "open"}, answer, answer}
	}
	h.takeAutoReconnectNote()
	if res := fileCall(t, h.handleApprovalRequest, map[string]any{"connection": "desk", "approver": "steffen",
		"text": "Deploy?"}); res.IsError {
		t.Fatalf("request: %s", textOf(res))
	}
	waitUntil(t, "both answers acked", func() bool { return len(sentTopLevel(srv, wire.TypeApprovalAnswerAck)) == 2 })
	time.Sleep(100 * time.Millisecond)
	notes := h.takeAutoReconnectNote()
	if strings.Count(notes, "APPROVAL ANSWERED") != 1 || strings.Contains(notes, "CONFLICTING") {
		t.Fatalf("notes: %s", notes)
	}
}
