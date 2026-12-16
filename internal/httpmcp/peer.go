// Package httpmcp implements a Streamable-HTTP MCP endpoint for
// mcp-hub-server, backed directly by internal/hubsession — an in-process
// alternative to mcp-hub-client dialing out over a websocket to itself.
package httpmcp

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/google/uuid"

	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/wire"
)

// maxBufferedEvents is how much undelivered traffic one HTTP-MCP peer
// will hold before its connection is given up entirely.
//
// Generous — a reader that is working never approaches it — and finite,
// because the alternative is one abandoned MCP session holding every
// message of a busy conversation until the process ends.
//
// Past it the peer is DISCONNECTED rather than trimmed. Dropping the
// oldest would leave a live connection whose stream has a hole in it,
// and every later message would arrive looking perfectly normal; the
// reader would have no way to know it had missed anything. Ending the
// connection makes the state unambiguous, and nothing is lost: the
// server holds the messages and the position only advances on
// confirmation, so reconnecting and catching up rebuilds exactly what
// was missed.
const maxBufferedEvents = 2000

// httpPeer implements hubsession.Peer directly, buffering delivered events
// for hub_receive/hub_wait/the /watch endpoint to drain — a lighter,
// in-process sibling of hubconn.Conn's own buffer/Peek/Drain, minus
// websocket/reconnect machinery, since events here are native Go values
// (from Session.Broadcast/DeliverTo/Join) rather than JSON read off a
// socket.
type httpPeer struct {
	id           string
	name         string
	agePublicKey string

	// watchToken identifies this exact peer to the /watch endpoint —
	// unrelated to peerId or sessionId, minted once at connect time and
	// known only to whoever received it from hub_connect's result.
	watchToken string

	mu     sync.Mutex
	buffer []hubconn.Event
	// abandoned records that this peer was given up because its buffer
	// grew past what a reader that is reading could ever leave undrained
	// — see maxBufferedEvents.
	abandoned bool
	// onAbandon ends the connection when that happens. Set by whoever
	// owns the peer, since the peer itself knows nothing about sessions.
	onAbandon func()
	// woken is closed (and immediately replaced) every time Deliver adds to
	// buffer, waking anything blocked in Wait — the same
	// close-and-replace-a-channel pattern used to broadcast "something
	// changed" to any number of waiters without a lost-wakeup race.
	woken chan struct{}
}

func newHTTPPeer(id, name, agePublicKey string) *httpPeer {
	return &httpPeer{
		id:           id,
		name:         name,
		agePublicKey: agePublicKey,
		watchToken:   uuid.NewString(),
		woken:        make(chan struct{}),
	}
}

func (p *httpPeer) ID() string           { return p.id }
func (p *httpPeer) Name() string         { return p.name }
func (p *httpPeer) AgePublicKey() string { return p.agePublicKey }

// SystemID is empty: this transport carries no system id, so its peers
// are local to nobody.
func (p *httpPeer) SystemID() string { return "" }

// Deliver implements hubsession.Peer. event is always one of the wire.*
// values Session.Join/Leave/Broadcast/DeliverTo already construct for the
// websocket path (wire.PeerEvent, wire.RosterComplete, wire.Msg,
// wire.Error) — marshaling it back to JSON and decoding that via
// hubconn.DecodeEvent reuses that package's already-tested
// decode/normalize logic instead of a second, hand-rolled conversion.
func (p *httpPeer) Deliver(event any) {
	raw, err := json.Marshal(event)
	if err != nil {
		return
	}
	ev, ok := hubconn.DecodeEvent(raw)
	if !ok {
		return
	}
	p.mu.Lock()
	p.buffer = append(p.buffer, ev)
	// Only the FIRST crossing gives up the connection. Every later
	// Deliver still sees an over-full buffer, and firing again would
	// repeat a teardown that has already happened.
	abandoned := len(p.buffer) > maxBufferedEvents && !p.abandoned
	if abandoned {
		p.abandoned = true
	}
	close(p.woken)
	p.woken = make(chan struct{})
	p.mu.Unlock()
	if abandoned && p.onAbandon != nil {
		// ON ITS OWN GOROUTINE, not merely outside this peer's lock.
		// Deliver is called from Session.broadcastExceptLocked with the
		// SESSION's mutex held, and giving up the connection ends by
		// calling Session.Leave, which takes that same non-reentrant
		// mutex: the session deadlocked on itself, and with it every
		// other peer in it. Releasing p.mu here was never enough,
		// because p.mu was not the lock in the cycle.
		go p.onAbandon()
	}
}

// Abandoned reports whether this peer was given up because nothing was
// draining it. A reader needs the difference: every other ending is "the
// connection dropped", while this one is "you were not reading".
func (p *httpPeer) Abandoned() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.abandoned
}

// Close implements hubsession.Peer — see its doc comment. httpPeer has no
// real transport to sever (it's an in-process buffer, not a socket), so
// this delivers a synthetic error event instead, which surfaces through
// the next hub_receive/hub_wait exactly like any other server-sent
// error. Known simplification: the httpHub that owns this peer (see
// hub.go) has no background loop watching for this the way wsserver's
// peer does, so nothing here clears hub.p — a subsequent hub_send against
// this now-superseded connection will still nominally reach the session
// under a peerID it no longer actually owns, until an explicit
// hub_disconnect. Full disconnect-detection for this in-process path is
// a separate gap, not solved here.
func (p *httpPeer) Close(code int, reason string) {
	p.Deliver(wire.NewError(reason))
}

// Drain returns and clears everything buffered so far, without blocking.
func (p *httpPeer) Drain() []hubconn.Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	events := p.buffer
	p.buffer = nil
	return events
}

// Wait blocks until at least one event is buffered or ctx is done, then
// drains and returns everything buffered. Returns a non-nil error (ctx's
// own error) on cancellation/timeout with nothing delivered.
func (p *httpPeer) Wait(ctx context.Context) ([]hubconn.Event, error) {
	for {
		p.mu.Lock()
		if len(p.buffer) > 0 {
			events := p.buffer
			p.buffer = nil
			p.mu.Unlock()
			return events, nil
		}
		woken := p.woken
		p.mu.Unlock()

		select {
		case <-woken:
			continue
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
