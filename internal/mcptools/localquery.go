package mcptools

import (
	"strings"

	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/wire"
)

// localScanMax bounds how many messages one step of a local search reads
// without a match before it hands back where it stopped.
var localScanMax = 2000

// localScanLimit is the event kind a local search answers with when it
// stopped at localScanMax without a match.
const localScanLimit = "localScanLimit"

// localQuery searches an encrypted conversation in this client: the
// server reads without the query, and only messages whose opened text
// contains it, ignoring case, are kept.
type localQuery struct {
	query string
	// scanned counts the messages read since the last match.
	scanned int
	// lastCursor is the last message read, matching or not: where the
	// next read continues.
	lastCursor string
}

func (l *localQuery) matches(ev hubconn.Event) bool {
	return ev.Kind == "msg" && ev.Presence == nil &&
		strings.Contains(strings.ToLower(ev.Text), strings.ToLower(l.query))
}

// wrap turns a read of the next message into a read of the next message
// that matches, with the query reported as applied.
func (l *localQuery) wrap(next func(wire.Anchor, wire.Filter) (hubconn.Event, bool, error),
	serverFilter wire.Filter) func(wire.Anchor, wire.Filter) (hubconn.Event, bool, error) {
	return func(anchor wire.Anchor, _ wire.Filter) (hubconn.Event, bool, error) {
		l.scanned = 0
		for {
			ev, ok, err := next(anchor, serverFilter)
			if err != nil || !ok || ev.Kind == "error" {
				return ev, ok, err
			}
			ev.Matching = l.applied(ev.Matching)
			if ev.Kind == "noMoreMessages" {
				return ev, ok, nil
			}
			l.lastCursor = ev.Cursor
			if l.matches(ev) {
				return ev, true, nil
			}
			l.scanned++
			if ev.Cursor == "" {
				// Nothing to continue from: said as the walk's end.
				return hubconn.Event{Kind: localScanLimit}, true, nil
			}
			if l.scanned >= localScanMax {
				return hubconn.Event{Kind: localScanLimit}, true, nil
			}
			anchor = wire.Anchor{Cursor: ev.Cursor}
		}
	}
}

// applied is the filter as applied: what the server echoes, and the query
// this client applied itself.
func (l *localQuery) applied(echo *wire.Filter) *wire.Filter {
	f := wire.Filter{Query: l.query}
	if echo != nil {
		f.Sender = echo.Sender
	}
	return &f
}
