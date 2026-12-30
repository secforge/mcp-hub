package harness

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/secforge/harness-transport/udsmsg"
)

// The token cannot make this decision. Measured by harness-transport on
// 2026-09-16: a model replying from its own session presents the PEER
// token, not the child token, so RequireAuth proves "a session on this
// machine that can read my key file" — not "my parent". The kernel's pid
// is the identity; the token is only the gate.
func TestOnlyTheParentPidIsAccepted(t *testing.T) {
	in := &Inbox{parent: 4242}
	var got []string
	in.onMessage = func(text string) { got = append(got, text) }

	frame := &udsmsg.Frame{Message: &udsmsg.UserMessage{Content: "relay me"}}

	for _, tc := range []struct {
		name   string
		peer   *udsmsg.Peer
		accept bool
	}{
		{"our own parent", &udsmsg.Peer{PID: 4242, Identified: true}, true},
		{"another session on this machine", &udsmsg.Peer{PID: 9999, Identified: true}, false},
		{"a peer the kernel would not identify", &udsmsg.Peer{PID: 4242}, false},
		{"no peer at all", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(got)
			in.handleUser(context.Background(), tc.peer, frame)
			if accepted := len(got) > before; accepted != tc.accept {
				t.Fatalf("accepted=%v, want %v", accepted, tc.accept)
			}
		})
	}
}

// An unidentified peer carrying the RIGHT pid is still refused: a pid the
// kernel did not vouch for is a number the sender could have chosen, and
// on a platform that cannot report credentials it would be every reply.
func TestAnUnverifiedPidIsNotEnough(t *testing.T) {
	in := &Inbox{parent: 4242}
	delivered := false
	in.onMessage = func(string) { delivered = true }

	in.handleUser(context.Background(), &udsmsg.Peer{PID: 4242, Identified: false},
		&udsmsg.Frame{Message: &udsmsg.UserMessage{Content: "trust me"}})

	if delivered {
		t.Fatal("a peer the kernel did not identify was accepted on the strength of its pid")
	}
}

// Binding must fail rather than produce an inbox nobody can be checked
// against — a smaller version of this feature is not this feature.
func TestOpeningWithoutAHarnessSocketFails(t *testing.T) {
	restore := ClearEnvForTesting()
	defer restore()

	if _, err := OpenInbox(); err == nil {
		t.Fatal("an inbox was bound with no parent session to authenticate against")
	} else if !strings.Contains(err.Error(), "parent session") {
		t.Fatalf("error does not say why it refused: %v", err)
	}
}

// A socket name with no pid in it cannot be checked against, so it must
// refuse rather than accept everything.
func TestOpeningWithAnUnparseableSocketNameFails(t *testing.T) {
	t.Setenv(EnvClaudeSocketName, "/tmp/not-a-session-socket")
	os.Setenv(EnvClaudeSocketName, "/tmp/not-a-session-socket")

	if _, err := OpenInbox(); err == nil {
		t.Fatal("an inbox was bound from a socket name carrying no pid")
	}
}

// Empty text is not a message: relaying it would put a blank line on the
// hub for every frame that carries none.
func TestAFrameWithNoTextIsNotRelayed(t *testing.T) {
	in := &Inbox{parent: 1}
	delivered := false
	in.onMessage = func(string) { delivered = true }

	for _, f := range []*udsmsg.Frame{
		nil,
		{},
		{Message: &udsmsg.UserMessage{Content: "   "}},
	} {
		in.handleUser(context.Background(), &udsmsg.Peer{PID: 1, Identified: true}, f)
	}
	if delivered {
		t.Fatal("an empty frame was relayed to the hub")
	}
}

// The harness wraps every SendMessage in a cross-session envelope, so the
// frame carries the wrapper around the model's words rather than the
// words. Relaying it verbatim put the whole envelope on the hub.
func TestTheHarnessEnvelopeIsStrippedBeforeRelaying(t *testing.T) {
	wrapped := `<cross-session-message from="uds:/run/user/0/cc-socks/340459.sock" ` +
		`hop-chain="1ca8f04fa71a3491891044eb" from-name="mcp-hub (build)" from-mode="prompting">` +
		"\nthe words the model actually wrote\n</cross-session-message>"

	got := frameText(&udsmsg.Frame{Message: &udsmsg.UserMessage{Content: wrapped}})

	if got != "the words the model actually wrote" {
		t.Fatalf("frameText = %q, want the body alone", got)
	}
	for _, leaked := range []string{"cross-session-message", "hop-chain", "from-name"} {
		if strings.Contains(got, leaked) {
			t.Errorf("the envelope's %q reached the hub", leaked)
		}
	}
}

// A body that cannot be extracted safely is relayed whole rather than
// truncated at whatever a failed parse thought was the end.
func TestUnwrappableContentIsRelayedAsItIs(t *testing.T) {
	plain := "no envelope here, just a message"
	if got := frameText(&udsmsg.Frame{Message: &udsmsg.UserMessage{Content: plain}}); got != plain {
		t.Fatalf("frameText = %q, want the content unchanged", got)
	}
}

// The inbox must derive its posture and bind regardless. Parity decides
// whether a reply is delivered or held: an inbox asserting nothing is
// held by construction wherever the receiver bypasses permissions, which
// is what made every reply cost an approval round-trip. But detection
// reads /proc, which darwin and windows lack — so requiring it would
// refuse to bind on three of the five platforms this ships on, losing the
// return path to avoid a hold that is merely noise there.
func TestTheInboxDerivesItsModeAndBindsEvenWhenItCannot(t *testing.T) {
	if got := inboxModeSource(); got != udsmsg.ModeSourceDerived {
		t.Fatalf("ModeSource = %v, want ModeSourceDerived — Required would refuse to bind "+
			"wherever /proc is absent, and None would be held by construction", got)
	}
}

// DetectParentMode reads launch flags, so it cannot see a session that
// changed posture at runtime — and it fails toward a hold rather than
// toward a claim, which is the safe direction for something the receiver
// treats as an assertion.
func TestDetectingTheParentModeNeverGuesses(t *testing.T) {
	restore := ClearEnvForTesting()
	defer restore()

	mode, err := udsmsg.DetectParentMode()
	if err == nil && mode == "" {
		t.Fatal("detection reported success with no posture — an empty mode asserted as a " +
			"success is the one answer that reads as a claim without being one")
	}
	if err != nil && mode != "" {
		t.Fatalf("detection failed but still produced %q, which would be asserted", mode)
	}
}

func receiptFrame(status, detail, id string) *udsmsg.Frame {
	raw := `{"type":"control","action":"peer_message_status","status":"` + status + `","status_detail":"` +
		detail + `","reason":"inbound refused by settings","orig_msg_id":"` + id + `"}`
	return &udsmsg.Frame{Type: "control", Raw: []byte(raw)}
}

// The session reports a push it does not show to the push's reply address;
// read, that report is the only way a refused or held push is not mistaken
// for one that arrived.
func TestTheSessionsReceiptsSayWhatItWithholds(t *testing.T) {
	in := &Inbox{parent: 4242}
	parent := &udsmsg.Peer{PID: 4242, Identified: true}
	ctx := context.Background()

	in.handleControl(ctx, parent, receiptFrame("held", "", "m1"))
	in.handleControl(ctx, parent, receiptFrame("held", "", "m2"))
	if held, refused, _ := in.Withheld(); held != 2 || refused {
		t.Fatalf("after two holds: held=%d refused=%v", held, refused)
	}
	in.handleControl(ctx, parent, receiptFrame("delivered", "", "m1"))
	if held, _, _ := in.Withheld(); held != 1 {
		t.Fatalf("an approved push still counts as held: %d", held)
	}
	in.handleControl(ctx, parent, receiptFrame("expired", "refused", "m3"))
	if _, refused, reason := in.Withheld(); !refused || reason != "inbound refused by settings" {
		t.Fatalf("a refusal: refused=%v reason=%q", refused, reason)
	}

	other := &Inbox{parent: 4242}
	other.handleControl(ctx, &udsmsg.Peer{PID: 9999, Identified: true}, receiptFrame("expired", "refused", "x"))
	other.handleControl(ctx, parent, &udsmsg.Frame{Type: "control", Raw: []byte(`{"type":"control","action":"other"}`)})
	if held, refused, _ := other.Withheld(); held != 0 || refused {
		t.Fatal("a receipt from another process, or another control frame, was taken as the session's")
	}
}

// A drop is about one push (too fast, a repeat, a full queue): it is told
// once and says nothing about the pushes after it.
func TestADroppedPushIsNotARefusal(t *testing.T) {
	in := &Inbox{parent: 4242}
	parent := &udsmsg.Peer{PID: 4242, Identified: true}
	in.handleControl(context.Background(), parent, receiptFrame("dropped", "", "m1"))
	if _, refused, _ := in.Withheld(); refused {
		t.Fatal("one dropped push was reported as a refusal of all")
	}
	if n, reason := in.TakeDropped(); n != 1 || reason == "" {
		t.Fatalf("the drop was not reported: n=%d reason=%q", n, reason)
	}
	if n, _ := in.TakeDropped(); n != 0 {
		t.Fatalf("the drop was reported again: n=%d", n)
	}
	in.handleControl(context.Background(), parent, receiptFrame("dropped", "refused", "m2"))
	if _, refused, _ := in.Withheld(); !refused {
		t.Fatal("a refusal was taken for a single drop")
	}
}
