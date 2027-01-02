package cmdagent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gofrs/flock"
	"github.com/google/uuid"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/hubenc"
	"github.com/secforge/mcp-hub/internal/wire"
)

// ErrReplaced ends Serve once Options.Replaced has reported true and every
// run has finished and replied.
var ErrReplaced = errors.New("the client binary was replaced")

// Options are Serve's surroundings.
type Options struct {
	Log *slog.Logger
	// Replaced reports that Serve should end with ErrReplaced. It is asked
	// after each run and every CheckEvery. Nil never does.
	Replaced   func() bool
	CheckEvery time.Duration
}

// tidyInterval is how often conversations that ended or could not be
// opened are looked at.
const tidyInterval = time.Second

// server is one Serve call.
type server struct {
	cfg    *Config
	opts   Options
	log    *slog.Logger
	keys   [][]byte
	target connstore.Target
	seen   *handled
	// drained is closed once draining is set and no run is left.
	drained chan struct{}

	// askMu lets one goroutine at a time ask Options.Replaced.
	askMu sync.Mutex

	mu       sync.Mutex
	busy     map[string]bool
	running  int
	draining bool
	// stopped is set when Serve is ending: nothing is started any more.
	stopped bool
	runs    sync.WaitGroup
}

// Serve connects cfg's agent and runs its rules until ctx ends, which
// kills what is running and returns nil. A lost connection is made again.
// It returns ErrReplaced as described there, and any other error when
// connecting again cannot help.
func Serve(ctx context.Context, cfg *Config, opts Options) error {
	target := connstore.Target{Link: cfg.Link, Project: connstore.NormalizeProject(cfg.Project + "+serve")}
	state, unlock, err := lock(cfg.Link)
	if err != nil {
		return err
	}
	defer unlock()
	seen, err := loadHandled(state + ".handled")
	if err != nil {
		return fmt.Errorf("reading which messages were handled: %w", err)
	}

	s := &server{cfg: cfg, opts: opts, log: opts.Log, target: target, seen: seen,
		busy: map[string]bool{}, drained: make(chan struct{})}
	for _, path := range cfg.KeyFiles {
		key, err := hubenc.ReadKeyFile(path)
		if err != nil {
			return err
		}
		s.keys = append(s.keys, key)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer s.stop()
	defer cancel()
	go s.watchReplaced(ctx)

	for attempt := 1; ; attempt++ {
		began := time.Now()
		delay := time.Duration(0)
		agent, err := s.dial(ctx)
		if err == nil {
			delay, err = s.serveAgent(ctx, agent)
			if time.Since(began) > time.Minute {
				attempt = 1
			}
		}
		var fatal *fatalError
		switch {
		case ctx.Err() != nil:
			return nil
		case errors.Is(err, ErrReplaced):
			return err
		case errors.As(err, &fatal):
			return fatal.err
		}
		if delay == 0 {
			delay = hubconn.ReconnectBackoff(attempt)
		}
		s.log.Warn("not connected", "error", err, "retry", delay.Round(time.Second))
		select {
		case <-ctx.Done():
			return nil
		case <-s.drained:
			return ErrReplaced
		case <-time.After(delay):
		}
	}
}

// fatalError is a failure that connecting again cannot fix.
type fatalError struct{ err error }

func (e *fatalError) Error() string { return e.err.Error() }

// lock keeps a second process from serving the same link, where a message
// could run in both. state is the path that files kept for the link start
// with.
func lock(link string) (state string, unlock func(), err error) {
	if err := os.MkdirAll(connstore.Dir(), 0o700); err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256([]byte(link))
	state = filepath.Join(connstore.Dir(), "serve-"+hex.EncodeToString(sum[:8]))
	l := flock.New(state + ".lock")
	ok, err := l.TryLock()
	if err != nil {
		return "", nil, fmt.Errorf("locking %s: %w", l.Path(), err)
	}
	if !ok {
		return "", nil, errors.New("this link is already served by another process")
	}
	return state, func() { _ = l.Unlock() }, nil
}

// dial connects the agent under its stored identity, which the first
// connect makes. It gives up when ctx ends or the last run before a restart
// is over. A connection made after that is closed again, and leaves the
// store alone: the link may be another process's by then.
func (s *server) dial(ctx context.Context) (*hubconn.Agent, error) {
	stored, _, err := connstore.Get(s.target)
	if err != nil {
		return nil, &fatalError{fmt.Errorf("reading the connection store: %w", err)}
	}
	if stored.ReconnectSecret == "" {
		stored.ReconnectSecret = uuid.NewString()
		if err := connstore.SetReconnectSecret(s.target, stored.ReconnectSecret); err != nil {
			return nil, &fatalError{fmt.Errorf("recording this agent's identity: %w", err)}
		}
	}

	type result struct {
		agent *hubconn.Agent
		err   error
	}
	made := make(chan result)
	left := make(chan struct{})
	defer close(left)
	go func() {
		agent, err := s.connect(stored)
		select {
		case made <- result{agent, err}:
		case <-left:
			if agent != nil {
				agent.Close()
			}
		}
	}()
	var r result
	select {
	case r = <-made:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.drained:
		return nil, ErrReplaced
	}
	if r.err != nil {
		return nil, r.err
	}
	if err := connstore.Upsert(s.target, connstore.Entry{
		PeerID: r.agent.AgentID(), Name: r.agent.Name(), LocalName: "serve", ReconnectSecret: stored.ReconnectSecret,
		LastConnectedAt: time.Now().UTC(), Agent: true,
	}); err != nil {
		s.log.Error("the identity could not be stored; the next start may be refused", "error", err)
	}
	return r.agent, nil
}

// connect is dial's network part.
func (s *server) connect(stored connstore.Entry) (*hubconn.Agent, error) {
	name := s.cfg.Name
	if name == "" {
		name = filepath.Base(s.cfg.Project)
	}
	conn, agent, err := hubconn.DialAny(s.target.Link, hubconn.DialOptions{
		ReconnectSecret: stored.ReconnectSecret, AgentID: stored.PeerID, Name: name,
	})
	if err != nil {
		var handshake *hubconn.HandshakeRefusedError
		var refused *hubconn.RefusedError
		if (errors.As(err, &handshake) && handshake.Deliberate()) || (errors.As(err, &refused) && !refused.Retryable) {
			return nil, &fatalError{fmt.Errorf("the server refused the link: %w", err)}
		}
		return nil, err
	}
	if agent == nil {
		conn.Close()
		return nil, &fatalError{errors.New("this is a link to one conversation; serve needs an agent link")}
	}
	return agent, nil
}

// watchReplaced asks for a replaced binary at every interval.
func (s *server) watchReplaced(ctx context.Context) {
	if s.opts.Replaced == nil || s.opts.CheckEvery <= 0 {
		return
	}
	tick := time.NewTicker(s.opts.CheckEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if s.checkReplaced() {
				return
			}
		}
	}
}

// checkReplaced starts draining if the binary was replaced: no new run
// begins, and drained closes with the last one.
func (s *server) checkReplaced() bool {
	if s.opts.Replaced == nil {
		return false
	}
	s.askMu.Lock()
	defer s.askMu.Unlock()
	s.mu.Lock()
	draining := s.draining
	s.mu.Unlock()
	if draining {
		return true
	}
	if !s.opts.Replaced() {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.draining = true
	s.log.Info("the client binary was replaced; restarting once nothing runs", "running", s.running)
	if s.running == 0 {
		close(s.drained)
	}
	return true
}

// conversation is one conversation of a connected agent.
type conversation struct {
	grant wire.Assignment
	conn  *hubconn.Conn
	// opening is set while open works on it.
	opening bool
	// unserved is set when opening it again cannot help until its grant
	// changes.
	unserved bool
	attempt  int
	// nextTry is when it may be opened next.
	nextTry time.Time
}

type opened struct {
	conv     string
	c        *conversation
	conn     *hubconn.Conn
	err      error
	unserved bool
}

// serveAgent serves a connected agent until its connection ends. The delay
// is what the server asked to wait before connecting again, 0 for none.
func (s *server) serveAgent(ctx context.Context, a *hubconn.Agent) (time.Duration, error) {
	left := make(chan struct{})
	events := make(chan hubconn.AgentEvent)
	results := make(chan opened)
	defer close(left)
	defer a.Close()
	a.OnEvent(func(ev hubconn.AgentEvent) {
		select {
		case events <- ev:
		case <-left:
		}
	})
	convs := map[string]*conversation{}
	add := func(g wire.Assignment) {
		if old := convs[g.Conv]; old != nil && old.conn != nil && old.conn.Connected() {
			old.grant = g
			return
		}
		convs[g.Conv] = &conversation{grant: g}
	}
	for _, g := range a.Assignments() {
		add(g)
	}
	s.log.Info("connected", "agent", a.AgentID(), "conversations", len(convs))

	tick := time.NewTicker(tidyInterval)
	defer tick.Stop()
	for {
		for conv, c := range convs {
			if c.conn != nil && !c.conn.Connected() {
				reason, permanent := c.conn.PermanentFailure()
				s.log.Warn("conversation ended", "conversation", conv, "reason", reason)
				c.conn, c.unserved = nil, permanent
			}
			if c.conn != nil || c.opening || c.unserved || !c.grant.Writable() || time.Now().Before(c.nextTry) {
				continue
			}
			c.opening = true
			c.attempt++
			c.nextTry = time.Now().Add(hubconn.ReconnectBackoff(c.attempt))
			go func() {
				r := s.open(ctx, a, conv)
				r.c = c
				select {
				case results <- r:
				case <-left:
				}
			}()
		}

		select {
		case <-ctx.Done():
			// The runs were cancelled with ctx; what they still have to say
			// goes out before the connection closes.
			s.stop()
			return 0, nil
		case <-s.drained:
			// Refusals may still be on their way out.
			s.stop()
			return 0, ErrReplaced
		case <-a.Done():
			if reason, permanent := a.PermanentFailure(); permanent {
				return 0, &fatalError{errors.New(reason)}
			}
			return a.SuggestedReconnectDelay(), errors.New("the connection dropped" + a.DisconnectNote())
		case <-tick.C:
		case r := <-results:
			r.c.opening = false
			if convs[r.conv] != r.c {
				// The grant went or was replaced meanwhile.
				if r.conn != nil {
					r.conn.Close()
				}
				continue
			}
			r.c.conn, r.c.unserved = r.conn, r.unserved
			if r.err != nil {
				s.log.Warn("conversation not served", "conversation", r.conv, "title", r.c.grant.Title,
					"error", r.err, "final", r.unserved)
				continue
			}
			s.log.Info("serving", "conversation", r.conv, "title", r.c.grant.Title)
		case ev := <-events:
			switch ev.Kind {
			case "assigned", "changed":
				add(ev.Item)
				if c := convs[ev.Conv]; c.conn != nil && !c.grant.Writable() {
					c.conn.Close()
					convs[ev.Conv] = &conversation{grant: c.grant}
				}
			case "assignments":
				listed := map[string]bool{}
				for _, g := range ev.Items {
					listed[g.Conv] = true
					add(g)
				}
				for conv, c := range convs {
					if !listed[conv] {
						s.drop(convs, conv, c)
					}
				}
			case "revoked":
				if c := convs[ev.Conv]; c != nil {
					s.drop(convs, ev.Conv, c)
				}
			case "closed":
				// The grant stands, so a session the server asks to reopen
				// is opened at once and any other after a wait.
				if c := convs[ev.Conv]; c != nil && c.conn != nil && !c.conn.Connected() && ev.Reopen {
					convs[ev.Conv] = &conversation{grant: c.grant}
				}
			case "error":
				s.log.Warn("the server reported an error", "code", ev.ErrCode, "error", ev.Reason)
			}
		}
	}
}

func (s *server) drop(convs map[string]*conversation, conv string, c *conversation) {
	delete(convs, conv)
	if c.conn != nil {
		c.conn.Close()
	}
	s.log.Info("conversation no longer shared", "conversation", conv)
}

// open opens one conversation, an encrypted one with the first key that
// fits, and starts handling its messages. A conversation that was once
// encrypted is only ever opened with a key: the server could otherwise
// stop declaring the encryption and write messages in anyone's name.
func (s *server) open(ctx context.Context, a *hubconn.Agent, conv string) opened {
	r := opened{conv: conv}
	target := connstore.AgentConvTarget(s.target, conv)
	stored, _, err := connstore.Get(target)
	if err != nil {
		r.err = fmt.Errorf("reading the connection store: %w", err)
		return r
	}
	var conn *hubconn.Conn
	encrypted := stored.KeyFile != ""
	if !encrypted {
		if conn, err = a.Open(conv, nil); err != nil {
			r.err = err
			return r
		}
		if encrypted, _ = conn.Encrypted(); encrypted {
			conn.Close()
			conn = nil
		} else if s.cfg.EncryptedOnly {
			conn.Close()
			r.err, r.unserved = errors.New("it is not encrypted, and encryptedOnly is set"), true
			return r
		}
	}
	if encrypted {
		var keyFile string
		conn, keyFile, err = s.openEncrypted(a, conv)
		if err != nil {
			r.err = err
			r.unserved = errors.Is(err, errNoKeyFits) || errors.Is(err, hubconn.ErrNotEncrypted)
			return r
		}
		if err := connstore.Upsert(target, connstore.Entry{LocalName: conv, KeyFile: keyFile}); err != nil {
			conn.Close()
			r.err = fmt.Errorf("recording that it is encrypted: %w", err)
			return r
		}
	}
	if conn.IsTodo() {
		conn.Close()
		r.err, r.unserved = errors.New("it is a todo list, which has no messages"), true
		return r
	}
	r.conn = conn
	h := &handler{server: s, ctx: ctx, conv: conv, conn: conn}
	conn.OnActivity(h.drain)
	// What came before the callback was installed raised no signal for it.
	h.drain()
	return r
}

var errNoKeyFits = errors.New("it is encrypted and no key file fits")

func (s *server) openEncrypted(a *hubconn.Agent, conv string) (conn *hubconn.Conn, keyFile string, err error) {
	for i, key := range s.keys {
		conn, err := a.Open(conv, key)
		if errors.Is(err, hubenc.ErrWrongKey) {
			continue
		}
		if errors.Is(err, hubconn.ErrNotEncrypted) {
			return nil, "", fmt.Errorf("it was encrypted before and is no longer encrypted: %w", err)
		}
		return conn, s.cfg.KeyFiles[i], err
	}
	return nil, "", errNoKeyFits
}

// handler acts on one open conversation's messages.
type handler struct {
	*server
	ctx     context.Context
	conv    string
	conn    *hubconn.Conn
	drainMu sync.Mutex
	// receipt is the cursor to confirm next; confirming says a goroutine
	// is at it.
	receiptMu  sync.Mutex
	receipt    string
	confirming bool
	// sendMu keeps replies apart: a server that does not correlate its
	// answers can only have one outstanding.
	sendMu sync.Mutex
}

func (h *handler) drain() {
	h.drainMu.Lock()
	defer h.drainMu.Unlock()
	events, _ := h.conn.DrainEvents()
	last := ""
	for _, ev := range events {
		if ev.Kind != "msg" || ev.Historical {
			continue
		}
		if ev.Cursor != "" {
			last = ev.Cursor
		}
		h.message(ev)
	}
	if last != "" {
		h.confirm(last)
	}
}

// confirm keeps handled messages from counting as unread. It waits for the
// server's answer on a goroutine of its own, since a server may never give
// one and the next messages must not wait for it.
func (h *handler) confirm(cursor string) {
	h.receiptMu.Lock()
	defer h.receiptMu.Unlock()
	h.receipt = cursor
	if h.confirming {
		return
	}
	h.confirming = true
	go func() {
		for {
			h.receiptMu.Lock()
			next := h.receipt
			h.receipt = ""
			if next == "" {
				h.confirming = false
				h.receiptMu.Unlock()
				return
			}
			h.receiptMu.Unlock()
			// A receipt that fails changes nothing here: messages missed
			// are never run, whatever the server counts as unread.
			_, _ = h.conn.ConfirmReceived(next)
		}
	}()
}

// statusLine is what reply writes. It never starts a run: in a mirrored
// conversation two command agents see each other's, and would answer them
// without end.
var statusLine = regexp.MustCompile(`\A[^\n]+: (?:step \d+ of \d+ )?(?:exit \d+, [\d.]+s|killed, [\d.]+s|` +
	`timed out after \S+|could not start: |already running\z|restarting, try again\z|not run, )`)

// message starts the run ev asks for, if it asks for one.
func (h *handler) message(ev hubconn.Event) {
	if ev.Own || ev.Presence != nil || ev.PeerID == hubconn.SystemPeerIDSystem {
		return
	}
	if ev.WrittenBy != nil {
		// PeerID is the account's, and a rule allowing it means its owner.
		h.log.Warn("message ignored: an external person wrote it through the account",
			"sender", ev.PeerID, "conversation", h.conv)
		return
	}
	id := ""
	if ev.ExternalID != "" {
		id = "id " + h.conv + " " + ev.ExternalID
	}
	if encrypted, _ := h.conn.Encrypted(); encrypted {
		if ev.Enc == nil || ev.Enc.Rev != 0 || strings.HasPrefix(ev.Text, "[encrypted message") {
			// Not sealed as a new message by a participant, or not
			// readable: the text is the server's, an edit's or a notice.
			h.log.Warn("message ignored: it is not validly encrypted", "sender", ev.PeerID, "conversation", h.conv)
			return
		}
		// Both are sealed with the message, where the server can change
		// ExternalID and give the same session another handle.
		id = "mid " + ev.PeerID + " " + ev.Enc.Mid
	}
	if statusLine.MatchString(ev.Text) {
		return
	}
	m, denied := h.cfg.Find(ev.Text, ev.PeerID)
	if m == nil {
		if denied != "" {
			h.log.Warn("sender not allowed", "rule", denied, "sender", ev.PeerID, "conversation", h.conv)
		}
		return
	}
	log := h.log.With("rule", m.Rule.Name, "sender", ev.PeerID, "conversation", h.conv)
	if id != "" {
		first, err := h.seen.add(id)
		if err != nil {
			log.Error("not run: it could not be recorded as handled", "error", err)
			h.background(func() { h.reply(log, ev.PeerID, m.Rule.Name+": not run, "+err.Error(), "", false) })
			return
		}
		if !first {
			log.Warn("not run: this message was delivered again")
			return
		}
	}
	run := func() {
		log.Info("run", "args", m.Steps)
		r := Run(h.ctx, m, ev.PeerID, h.conv)
		log.Info("ran", "step", r.Step, "exit", r.ExitCode, "timedOut", r.TimedOut, "error", r.StartErr,
			"duration", r.Duration.Round(time.Millisecond))
		h.idle(m.Rule.Name)
		h.reply(log, ev.PeerID, m.Rule.Name+": "+r.status(m.Rule), r.Output, m.Rule.Markdown)
		h.checkReplaced()
	}
	if refusal := h.begin(m.Rule.Name, run); refusal != "" {
		log.Warn("not run", "reason", refusal)
		// Off this goroutine: a reply waits for its acknowledgement, and
		// the messages behind this one would wait with it.
		h.background(func() { h.reply(log, ev.PeerID, m.Rule.Name+": "+refusal, "", false) })
	}
}

// begin starts run for rule in the background, or says why it cannot run
// now. While Serve is ending it does neither.
func (s *server) begin(rule string, run func()) (refusal string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.stopped:
		return ""
	case s.draining:
		return "restarting, try again"
	case s.busy[rule]:
		return "already running"
	}
	s.busy[rule] = true
	s.running++
	s.runs.Add(1)
	go func() {
		defer s.end()
		run()
	}()
	return ""
}

// background runs f on a goroutine Serve waits for before it returns.
func (s *server) background(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	s.runs.Add(1)
	go func() {
		defer s.runs.Done()
		f()
	}()
}

// stop lets nothing new start and waits for what runs.
func (s *server) stop() {
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
	s.runs.Wait()
}

func (s *server) idle(rule string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.busy, rule)
}

// end is a run's last act, after its reply.
func (s *server) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.running--
	s.runs.Done()
	if s.draining && s.running == 0 {
		close(s.drained)
	}
}

// reply sends status and output to the sender alone. A conversation
// mirrored from a chat platform has no private messages, so there
// everyone gets the status and nobody the output.
func (h *handler) reply(log *slog.Logger, to, status, output string, markdown bool) {
	accepted := h.conn.AcceptedFormats()
	format, gap := "", "\n"
	switch {
	case markdown && output != "" && slices.Contains(accepted, "markdown"):
		// A table right under the status would be read as its paragraph.
		format, gap = "markdown", "\n\n"
	case slices.Contains(accepted, "text"):
		format = "text"
	}
	text := status
	if kind := h.conn.ConversationKind(); kind != "" && kind != "hub" {
		to = ""
		if output != "" {
			text += " (output not shown: this conversation has no private messages)"
		}
	} else if output != "" {
		text += gap + output
	}
	h.sendMu.Lock()
	defer h.sendMu.Unlock()
	ev, answered, err := h.conn.SendAwaitingAck(text, to, nil, format, "", nil)
	switch {
	case err != nil:
		log.Error("reply not delivered", "error", err)
	case !h.conn.WantsActionAcks():
	case !answered:
		log.Error("reply not delivered", "error", "the server did not acknowledge it")
	case ev.Kind != "sendAck" || !ev.ActionOK:
		log.Error("reply not delivered", "error", strings.TrimSpace(ev.Code+" "+ev.Text))
	}
}
