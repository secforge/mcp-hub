package hubconn

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/secforge/mcp-hub/internal/wire"
)

// ApprovalsLimits is what the server declares about approvals on this
// agent connection, and whether the agent may ask for them here at all.
func (a *Agent) ApprovalsLimits() (wire.ApprovalsFeature, bool) {
	raw, ok := a.joined.Features[wire.FeatureApprovals]
	if !ok {
		return wire.ApprovalsFeature{}, false
	}
	var f wire.ApprovalsFeature
	_ = json.Unmarshal(raw, &f)
	return f, true
}

// ApprovalRequest sends a request on the agent connection and waits for
// the answer: an "approvalRequestAck", or an "error" carrying the
// server's code. answered is false when nothing came in time or the
// socket went down first.
func (a *Agent) ApprovalRequest(requestID string, approvers []string, envelope, expiresAt string) (Event, bool, error) {
	return a.awaitApproval(func(id string) any {
		return wire.ApprovalRequest{Type: wire.TypeApprovalRequest, ID: id, RequestID: requestID,
			Approvers: approvers, Envelope: envelope, ExpiresAt: expiresAt}
	})
}

// ApprovalWithdraw takes back a request and waits for the answer.
func (a *Agent) ApprovalWithdraw(requestID string) (Event, bool, error) {
	return a.awaitApproval(func(id string) any {
		return wire.ApprovalWithdraw{Type: wire.TypeApprovalWithdraw, ID: id, RequestID: requestID}
	})
}

// ApprovalRevise sends a revision answering a question and waits for the
// answer.
func (a *Agent) ApprovalRevise(requestID, envelope string) (Event, bool, error) {
	return a.awaitApproval(func(id string) any {
		return wire.ApprovalRevise{Type: wire.TypeApprovalRevise, ID: id, RequestID: requestID, Envelope: envelope}
	})
}

// ApprovalAnswerAck stops the server redelivering an answer. Send it only
// once the outcome is durably recorded.
func (a *Agent) ApprovalAnswerAck(requestID string) error {
	return a.writeFrame(wire.ApprovalAnswerAck{Type: wire.TypeApprovalAnswerAck, RequestID: requestID})
}

// ApprovalQuestionAck stops the server redelivering a question. Send it
// only once the question is durably recorded.
func (a *Agent) ApprovalQuestionAck(requestID string) error {
	return a.writeFrame(wire.ApprovalQuestionAck{Type: wire.TypeApprovalQuestionAck, RequestID: requestID})
}

// approvalCallPrefix starts the id of every approval call on an agent
// connection, so a reply that comes too late is still known for one.
const approvalCallPrefix = "approval-"

func (a *Agent) awaitApproval(frame func(id string) any) (Event, bool, error) {
	ch := make(chan searchAnswer, 1)
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return Event{}, false, errAgentDown
	}
	a.searchSeq++
	id := fmt.Sprintf("%s%d", approvalCallPrefix, a.searchSeq)
	a.searches[id] = ch
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		delete(a.searches, id)
		a.mu.Unlock()
	}()
	if err := a.writeFrame(frame(id)); err != nil {
		return Event{}, false, err
	}
	timer := time.NewTimer(AckWaitTimeout)
	defer timer.Stop()
	select {
	case ans := <-ch:
		if ans.approval != nil {
			return *ans.approval, true, nil
		}
		if se, ok := ans.err.(*SearchError); ok {
			return Event{Kind: "error", CorrelationID: id, Code: se.Code, Text: se.Message}, true, nil
		}
		return Event{}, false, ans.err
	case <-a.done:
		return Event{}, false, nil
	case <-timer.C:
		return Event{}, false, nil
	}
}

// approvalFrame handles a top-level approval frame: an ack goes to the
// call waiting for it, or is said as late; an answer, question or close
// is queued for dispatch, where ApprovalHandler verifies, records and
// acks it and its notice becomes an "approval" event. It reports whether
// raw was an approval frame.
func (a *Agent) approvalFrame(t wire.Type, raw []byte) bool {
	ev, ok := decodeApproval(t, raw)
	if !ok {
		switch t {
		case wire.TypeApprovalRequestAck, wire.TypeApprovalWithdrawAck, wire.TypeApprovalReviseAck,
			wire.TypeApprovalAnswer, wire.TypeApprovalQuestion, wire.TypeApprovalClosed:
			debugf("agent: unreadable %s dropped: %s", t, raw)
			return true
		}
		return false
	}
	switch ev.Kind {
	case "approvalRequestAck", "approvalWithdrawAck", "approvalReviseAck":
		if !a.answerSearch(ev.CorrelationID, searchAnswer{approval: &ev}) {
			if text, ok := formatApprovalEvent(ev); ok {
				a.emit(AgentEvent{Kind: "approval", Reason: text})
			}
		}
		return true
	}
	a.emit(AgentEvent{Kind: "approvalFrame", approval: &ev})
	return true
}
