package mcptools

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/hubconn"
	"github.com/secforge/mcp-hub/internal/wire"
)

// Moving single connections into one agent connection (wire/upgrade.go).
// A link a server offers to move is moved the moment it connects: this
// client commits it to its own agent for that server, records where it
// went, closes the link and opens the conversation on the agent under the
// name the caller gave. A later hub_connect with the same link opens it
// there too, so a caller never has to learn the agent's link.

// agentUpgradeCommitPrefix separates the commit from the agent's token
// lookup on the server, which hashes the bare token.
const agentUpgradeCommitPrefix = "chat-relay-agent-upgrade v1\n"

// newAgentToken makes up the token T an upgraded agent is dialled with:
// 32 random bytes, base64url.
func newAgentToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// agentCommit is what a single connection commits to: a hash of the
// agent's token that cannot be turned into the token or its lookup hash.
func agentCommit(token string) string {
	sum := sha256.Sum256([]byte(agentUpgradeCommitPrefix + token))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// sameServer reports whether link and agentURL have the same origin:
// scheme (ws and http alike, wss and https alike), host and port, a
// missing port read as the scheme's default.
func sameServer(link, agentURL string) bool {
	l, err1 := url.Parse(link)
	a, err2 := url.Parse(agentURL)
	if err1 != nil || err2 != nil || l.Hostname() == "" {
		return false
	}
	return origin(l) == origin(a)
}

// origin is u's scheme, lowercased host and effective port.
func origin(u *url.URL) string {
	secure := u.Scheme == "wss" || u.Scheme == "https"
	port := u.Port()
	if port == "" {
		port = "80"
		if secure {
			port = "443"
		}
	}
	return fmt.Sprintf("%t|%s|%s", secure, strings.ToLower(u.Hostname()), port)
}

// defaultAgentName is what this client's own agent connection is called
// when nothing else is stored.
const defaultAgentName = "agent"

// freeAgentName is want when no connection holds it, else the first free
// "agent", "agent-2", … .
func (h *Hub) freeAgentName(want string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	taken := func(n string) bool {
		_, s := h.sessions[n]
		_, a := h.agents[n]
		return s || a
	}
	if want != "" && len(want) <= maxAgentNameLen && validSessionName(want) == nil && !taken(want) {
		return want
	}
	if !taken(defaultAgentName) {
		return defaultAgentName
	}
	for i := 2; ; i++ {
		if n := fmt.Sprintf("%s-%d", defaultAgentName, i); !taken(n) {
			return n
		}
	}
}

// liveAgent is the open agent connection dialled with link, if any.
func (h *Hub) liveAgent(link string) *agentSession {
	for _, ag := range h.allAgents() {
		if ag.linkNow() == link {
			return ag
		}
	}
	return nil
}

// closeIf frees name if s still holds it.
func (h *Hub) closeIf(name string, s *session) {
	h.mu.Lock()
	if h.sessions[name] == s {
		delete(h.sessions, name)
	}
	h.mu.Unlock()
}

// giveUpName hands back the name a hub_connect reserved with s, so the
// conversation can open under it on the agent.
func (h *Hub) giveUpName(s *session) {
	s.mu.Lock()
	s.redialLink, s.redialName = "", ""
	s.redialTarget = connstore.Target{}
	s.mu.Unlock()
	h.closeIf(s.name, s)
}

// moveRequest is what hub_connect knows about the link it is moving.
type moveRequest struct {
	from     connstore.Target
	display  string
	ageKey   string
	keyFile  string
	echoes   bool
	presence bool
}

// moveIntoAgent moves the link conn was just dialled on into this
// client's agent for the server's realm. It returns the connect result
// when the link moved; otherwise nil and, where the server refused or did
// not answer, why — the link then stays an ordinary connection.
//
// s is the session hub_connect reserved the name with; conn is not
// installed in it yet. When the link moves, conn is closed and the name
// goes to the conversation on the agent.
func (h *Hub) moveIntoAgent(s *session, conn *hubconn.Conn, offer wire.AgentUpgradeFeature, r moveRequest) (*mcp.CallToolResult, string) {
	h.moveMu.Lock()
	defer h.moveMu.Unlock()
	// The agent has to be on the server the link is on. A server naming
	// another server's agent would otherwise be handed this client's
	// commit to it, which is all it takes to put a conversation into that
	// agent.
	if !sameServer(r.from.Link, offer.AgentURL) {
		return nil, "the server named an agent on another server"
	}
	agentTarget, agentEntry, found, err := connstore.RealmAgent(r.from.Project, offer.Realm, offer.AgentURL)
	if err != nil {
		return nil, fmt.Sprintf("its agent could not be looked up in this client's store (%v)", err)
	}
	if !found {
		token, err := newAgentToken()
		if err != nil {
			return nil, fmt.Sprintf("no agent token could be made (%v)", err)
		}
		agentTarget = connstore.Target{Project: r.from.Project, Link: offer.AgentURL + "#" + token}
		agentEntry = connstore.Entry{Agent: true, Realm: offer.Realm, ReconnectSecret: uuid.NewString(),
			Name: r.display, LocalName: h.freeAgentName("")}
		// Stored BEFORE the commit: a commit to a token this client could
		// lose would move the link into an agent nobody can dial.
		if err := connstore.Upsert(agentTarget, agentEntry); err != nil {
			return nil, fmt.Sprintf("its agent could not be recorded (%v)", err)
		}
	}
	_, token, _ := strings.Cut(agentTarget.Link, "#")

	// A live agent opens the conversation itself when the server shares
	// it; holding its lock until the move is recorded and the name is
	// free makes it open under the caller's name rather than a derived one.
	ag := h.liveAgent(agentTarget.Link)
	if ag != nil {
		ag.opMu.Lock()
	}
	unlock := func() {
		if ag != nil {
			ag.opMu.Unlock()
			ag = nil
		}
	}
	defer unlock()
	live := ag

	ev, answered, err := conn.AgentUpgrade(agentCommit(token))
	switch {
	case err != nil:
		return nil, fmt.Sprintf("the move could not be asked for (%v)", err)
	case !answered:
		return nil, "the server did not answer the move in time"
	case ev.Kind == "error":
		return nil, fmt.Sprintf("the server refused the move: %s (%s)", ev.Text, ev.Code)
	case ev.Upgrade == nil:
		return nil, "the server answered the move with something else"
	}
	ack := *ev.Upgrade
	duplicate := !ack.OK && ack.Code == wire.AgentUpgradeDuplicate
	if (!ack.OK && !duplicate) || ack.Conv == "" {
		why := ack.Error
		if why == "" {
			why = "no reason given"
		}
		return nil, fmt.Sprintf("the server refused the move: %s (%s)", why, ack.Code)
	}

	topic := ""
	if t := conn.Topic(); t != nil {
		topic = *t
	}
	before, created, err := connstore.Move(r.from, agentTarget, ack.Conv, connstore.Entry{
		PeerID: conn.PeerID(), Name: conn.Name(), Topic: topic, LocalName: s.name, NameChosen: true,
		KeyFile: r.keyFile, LastConnectedAt: time.Now().UTC(),
	})
	if err != nil {
		if ack.Pending {
			// Nothing has moved yet: the link stays as it is, and the
			// next connect commits it again.
			return nil, fmt.Sprintf("the move could not be recorded (%v)", err)
		}
		conn.Close()
		return mcp.NewToolResultError(fmt.Sprintf("the server moved this link into this client's "+
			"agent connection, but the move could not be recorded in this client's store (%v). "+
			"Nothing was connected. Tell the user: the conversation is now %s on this client's "+
			"agent connection for that server.", err, ack.Conv)), ""
	}

	if live != nil {
		live.mu.Lock()
		if live.moving == nil {
			live.moving = map[string]bool{}
		}
		live.moving[ack.Conv] = true
		live.mu.Unlock()
		conn.Close()
		h.giveUpName(s)
		unlock()
		return h.openMoved(live, ack.Conv, s.name, true), ""
	}
	if !ack.Pending {
		// Moved already, into an agent this process does not hold open.
		conn.Close()
		return h.dialMovedAgent(s, agentTarget, agentEntry, ack.Conv, r, true), ""
	}
	// The first link of a new agent: dialling it claims the move. Until
	// that succeeds nothing has moved, so a failed dial leaves the link
	// exactly as it was, connected and usable.
	placeholder, agent, display, secret, err := h.dialAgent(agentTarget, agentEntry, r)
	if err != nil && movedMeanwhile(conn) {
		// The server claimed the move although this dial failed, and
		// closed the link: the move stands, and the next connect dials
		// the agent again.
		conn.Close()
		return mcp.NewToolResultError(fmt.Sprintf("%s\nBut connecting the agent connection "+
			"failed: %v. hub_connect with the same link tries again.",
			movedNote(s.name, defaultAgentName, true), err)), ""
	}
	if err != nil {
		if uerr := connstore.Unmove(r.from, agentTarget, ack.Conv, before, created); uerr != nil {
			conn.Close()
			return mcp.NewToolResultError(fmt.Sprintf("connecting this client's agent connection "+
				"failed (%v), and taking the move back in this client's store failed too (%v). "+
				"Nothing was connected; hub_connect with the same link tries again.", err, uerr)), ""
		}
		return nil, fmt.Sprintf("connecting this client's agent connection failed (%v)", err)
	}
	conn.Close()
	h.giveUpName(s)
	return h.finishMovedAgent(placeholder, agent, agentTarget, display, secret, ack.Conv, s.name, true), ""
}

// connectMoved is hub_connect for a link that has moved: it opens the
// conversation on the agent under the caller's name, dialling the agent
// when it is not open.
func (h *Hub) connectMoved(s *session, stored connstore.Entry, r moveRequest) *mcp.CallToolResult {
	h.moveMu.Lock()
	defer h.moveMu.Unlock()
	agentTarget := connstore.Target{Project: r.from.Project, Link: stored.MovedTo.Agent}
	conv := stored.MovedTo.Conv
	agentEntry, found, err := connstore.Get(agentTarget)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("this link moved into an agent connection, and "+
			"that agent's entry could not be read (%v). Nothing was connected.", err))
	}
	if !found {
		return mcp.NewToolResultError("this link moved into an agent connection this client no " +
			"longer has a record of. Nothing was connected. Tell the user.")
	}
	ag := h.liveAgent(agentTarget.Link)
	open := false
	if ag != nil {
		ag.mu.Lock()
		open = ag.children[conv] != nil
		ag.mu.Unlock()
	}
	// The name the caller gave is the one the conversation opens under,
	// unless it is open already: then it keeps the name it has.
	convTarget := connstore.AgentConvTarget(agentTarget, conv)
	if e, ok, err := connstore.Get(convTarget); !open && err == nil && ok && (e.LocalName != s.name || !e.NameChosen) {
		e.LocalName, e.NameChosen = s.name, true
		_ = connstore.Upsert(convTarget, e)
	}
	if ag != nil {
		h.giveUpName(s)
		return h.openMoved(ag, conv, s.name, false)
	}
	return h.dialMovedAgent(s, agentTarget, agentEntry, conv, r, false)
}

// movedMeanwhile waits a moment for the server to close conn as moved,
// and reports whether it did.
func movedMeanwhile(conn *hubconn.Conn) bool {
	deadline := time.Now().Add(time.Second)
	for conn.Connected() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	return conn.MovedAway()
}

// movedNote opens a connect result for a link that moved.
func movedNote(name, agent string, justNow bool) string {
	when := movedVerb(justNow)
	return fmt.Sprintf("This link %s into this client's agent connection %q, which carries all of "+
		"its conversations on one socket. The conversation is open there as %q — the same name, "+
		"identity and read position as before, so every tool works with it as it did. hub_connect "+
		"with the same link opens it there again.", when, agent, name)
}

// childUp reports whether s has a live connection.
func childUp(s *session) bool {
	c, _ := s.activeConn()
	return c != nil && c.Connected()
}

func movedVerb(justNow bool) string {
	if justNow {
		return "MOVED just now"
	}
	return "has MOVED"
}

// openMoved opens conv on the live agent ag under name, or reports where
// it is open already.
func (h *Hub) openMoved(ag *agentSession, conv, name string, justNow bool) *mcp.CallToolResult {
	note := movedNote(name, ag.name, justNow)
	// The server shares a conversation that just moved with the live
	// agent itself; it is waited for here so the result can say it is
	// open.
	deadline := time.Now().Add(hubconn.AckWaitTimeout)
	for {
		ag.mu.Lock()
		child := ag.children[conv]
		it, granted := ag.grants[conv]
		a := ag.agent
		ag.mu.Unlock()
		switch {
		case child != nil && child.name == name && !childUp(child) && time.Now().Before(deadline):
			// Registered, and still opening: the report waits for it.
		case child != nil && child.name == name:
			return mcp.NewToolResultText(note + "\n" + ag.childLine(child) +
				fmt.Sprintf("\nCall hub_catch_up(connection: %q) before acting in it.", name))
		case child != nil:
			// Open under another name already — a second link to the same
			// conversation, or a name that was taken. The conversation
			// keeps it: renaming would pull it from under whoever uses it.
			return mcp.NewToolResultText(fmt.Sprintf("This link %s into this client's agent "+
				"connection %q, where its conversation is open already as %q. Use that name: it is "+
				"the same conversation, and %q does not name anything.\n%s", movedVerb(justNow),
				ag.name, child.name, name, ag.childLine(child)))
		case granted && a != nil:
			// Shared but not open: the caller closed it, opening failed,
			// or it is being opened right now — which holds opMu, so it
			// is open once opMu is ours.
			ag.opMu.Lock()
			ag.mu.Lock()
			delete(ag.userClosed, conv)
			open := ag.children[conv] != nil
			ag.mu.Unlock()
			var err error
			if !open {
				_, err = ag.openChild(a, it, nil, nil, nil)
			}
			ag.opMu.Unlock()
			if err != nil {
				return mcp.NewToolResultError(fmt.Sprintf("%s\nBut opening it failed: %v. It is "+
					"tried again when the agent connection reconnects.", note, err))
			}
			continue
		}
		if time.Now().After(deadline) {
			return mcp.NewToolResultError(fmt.Sprintf("%s\nBut the agent connection %q does not "+
				"carry it (yet): the server has not shared it with the agent. hub_list_connections "+
				"shows what the agent carries.", note, ag.name))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// dialMovedAgent connects this client's agent, which opens every
// conversation it carries, conv among them under the name s holds. s
// keeps the name while the agent is dialled, so the agent cannot take it,
// and hands it over only once the agent is there to open conv under it.
func (h *Hub) dialMovedAgent(s *session, agentTarget connstore.Target, agentEntry connstore.Entry, conv string,
	r moveRequest, justNow bool) *mcp.CallToolResult {
	placeholder, agent, display, secret, err := h.dialAgent(agentTarget, agentEntry, r)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("%s\nBut connecting the agent connection failed: "+
			"%v. hub_connect with the same link tries again.", movedNote(s.name, defaultAgentName, justNow), err))
	}
	h.giveUpName(s)
	return h.finishMovedAgent(placeholder, agent, agentTarget, display, secret, conv, s.name, justNow)
}

// dialAgent dials this client's agent under its stored name, or a free
// one, holding that name with the returned placeholder.
func (h *Hub) dialAgent(agentTarget connstore.Target, agentEntry connstore.Entry, r moveRequest) (
	placeholder *session, agent *hubconn.Agent, display, secret string, err error) {
	as := h.freeAgentName(agentEntry.LocalName)
	if placeholder, err = h.open(as); err != nil {
		return nil, nil, "", "", err
	}
	placeholder.mu.Lock()
	placeholder.ownEchoes, placeholder.presence = r.echoes, r.presence
	placeholder.mu.Unlock()
	display = agentEntry.Name
	if display == "" {
		display = r.display
	}
	secret = agentEntry.ReconnectSecret
	if secret == "" {
		secret = uuid.NewString()
		if err = connstore.SetReconnectSecret(agentTarget, secret); err != nil {
			h.closeIf(as, placeholder)
			return nil, nil, "", "", fmt.Errorf("its identity could not be recorded: %w", err)
		}
	}
	conn, agent, err := hubconn.DialAny(agentTarget.Link, hubconn.DialOptions{
		ReconnectSecret: secret, AgentID: agentEntry.PeerID, Name: display, AgePublicKey: r.ageKey,
	})
	if err == nil && agent == nil {
		conn.Close()
		err = errors.New("the server answered as a single conversation, not as an agent")
	}
	if err != nil {
		h.closeIf(as, placeholder)
		return nil, nil, "", "", err
	}
	return placeholder, agent, display, secret, nil
}

// finishMovedAgent installs a dialled agent, which opens every
// conversation it carries, and reports conv as open under name.
func (h *Hub) finishMovedAgent(placeholder *session, agent *hubconn.Agent, agentTarget connstore.Target,
	display, secret, conv, name string, justNow bool) *mcp.CallToolResult {
	res, err := h.connectAgent(placeholder, agent, agentConnect{link: agentTarget.Link, display: display,
		target: agentTarget, secret: secret}, "")
	if err != nil || res.IsError {
		return res
	}
	ag := h.liveAgent(agentTarget.Link)
	if ag == nil {
		return res
	}
	opened := h.openMoved(ag, conv, name, justNow)
	text := textOfResult(opened) + "\n\n" + textOfResult(res)
	if opened.IsError {
		return mcp.NewToolResultError(text)
	}
	return mcp.NewToolResultText(text)
}

// movedAlreadyOpen answers a hub_connect whose name is already a
// conversation of an agent connection, when the link it gives moved into
// exactly that conversation: there is nothing to connect. Nil otherwise,
// and hub_connect goes on as usual.
func (h *Hub) movedAlreadyOpen(ctx context.Context, req mcp.CallToolRequest, as string) *mcp.CallToolResult {
	h.mu.Lock()
	prev := h.sessions[as]
	h.mu.Unlock()
	link := req.GetString("link", "")
	if prev == nil || prev.agent == nil || link == "" {
		return nil
	}
	target := targetForLink(ctx, link)
	if dir := req.GetString("projectDir", ""); dir != "" && filepath.IsAbs(dir) {
		target.Project = connstore.NormalizeProject(dir)
	}
	stored, ok, err := connstore.Get(target)
	if err != nil || !ok || stored.MovedTo == nil || prev.agent.linkNow() != stored.MovedTo.Agent ||
		prev.conv != stored.MovedTo.Conv {
		return nil
	}
	return mcp.NewToolResultText(movedNote(as, prev.agent.name, false) + "\n" + prev.agent.childLine(prev) +
		fmt.Sprintf("\nIt is open already. Call hub_catch_up(connection: %q) before acting in it.", as))
}

// movedKeyFile reports whether keyFile is the key file the conversation a
// link moved into keeps, so the same hub_connect as before still works.
func (h *Hub) movedKeyFile(stored connstore.Entry, project, keyFile string) bool {
	abs, err := filepath.Abs(keyFile)
	if err != nil {
		return false
	}
	agent := connstore.Target{Project: project, Link: stored.MovedTo.Agent}
	e, ok, err := connstore.Get(connstore.AgentConvTarget(agent, stored.MovedTo.Conv))
	return err == nil && ok && e.KeyFile == abs
}
