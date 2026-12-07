package mcptools

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/secforge/mcp-hub/internal/connstore"
	"github.com/secforge/mcp-hub/internal/hubconn"
)

// MoveStoredLinks moves every stored link of every project scope on this
// machine into that scope's own agent, as a hub_connect would, without a
// session running. A link whose stored connection a running client holds
// is left to that client: dialling it here would take its identity from
// under it. match, when not empty, limits the run to links containing it.
// With dryRun nothing is dialled; the links that would be are listed.
// With forgetDead, a link that could not be moved and that its server
// refuses for good (an expired or revoked link, a removed identity, a
// session that is gone) is deleted from the store.
// It returns how many links could not be moved for a reason other than
// the server not offering it, not counting the ones forgotten.
func MoveStoredLinks(w io.Writer, match string, dryRun, forgetDead bool) int {
	projects, err := connstore.Projects()
	if err != nil {
		fmt.Fprintf(w, "the connection store could not be read: %v\n", err)
		return 1
	}
	failed := 0
	for _, project := range projects {
		entries, err := connstore.ListForProject(project)
		if err != nil {
			fmt.Fprintf(w, "%s: could not be read: %v\n", project, err)
			failed++
			continue
		}
		conversations := connstore.AgentConversations(entries)
		var todo []connstore.ListedEntry
		for _, le := range entries {
			e := le.Entry
			link := le.Target.Link
			switch {
			case e.Agent || e.MovedTo != nil || conversations[link] || e.ReconnectSecret == "":
				continue
			case match != "" && !strings.Contains(link, match):
				continue
			case e.Connected && HolderLive(e.Holder):
				fmt.Fprintf(w, "%s: %s — held by a running client (pid %d); it moves on that client's "+
					"next connect\n", project, label(le), e.Holder.PID)
				continue
			}
			todo = append(todo, le)
		}
		if len(todo) == 0 {
			continue
		}
		if dryRun {
			for _, le := range todo {
				fmt.Fprintf(w, "%s: %s — would be connected and moved\n", project, label(le))
			}
			continue
		}
		failed += moveProject(w, project, todo, forgetDead)
	}
	return failed
}

// moveProject connects each of todo in project with hub_connect, which
// moves it where its server offers that, and then disconnects everything
// again.
func moveProject(w io.Writer, project string, todo []connstore.ListedEntry, forgetDead bool) int {
	h := NewHub()
	defer func() {
		for _, ag := range h.allAgents() {
			h.handleDisconnect(context.Background(), connReq(ag.name))
		}
		for _, s := range h.allSessions() {
			if s.agent == nil {
				h.handleDisconnect(context.Background(), connReq(s.name))
			}
		}
		h.Shutdown()
	}()
	failed := 0
	used := map[string]bool{}
	for i, le := range todo {
		as := le.Entry.LocalName
		if validSessionName(as) != nil || used[as] || as == defaultAgentName {
			as = fmt.Sprintf("link-%d", i+1)
		}
		used[as] = true
		req := mcp.CallToolRequest{}
		req.Params.Arguments = map[string]any{"as": as, "link": le.Target.Link, "projectDir": project}
		res, err := h.handleConnect(context.Background(), req)
		text := textOfResult(res)
		switch {
		case err != nil || res == nil:
			fmt.Fprintf(w, "%s: %s — FAILED: %v\n", project, label(le), err)
			failed++
		case strings.Contains(text, "MOVED"):
			fmt.Fprintf(w, "%s: %s — moved\n", project, label(le))
		case res.IsError && forgetDead && refusedForGood(le):
			first, _, _ := strings.Cut(text, "\n")
			if _, err := connstore.Delete(le.Target); err != nil {
				fmt.Fprintf(w, "%s: %s — dead, but could not be forgotten: %v\n", project, label(le), err)
				failed++
				continue
			}
			fmt.Fprintf(w, "%s: %s — dead (%s), FORGOTTEN\n", project, label(le), first)
		case res.IsError:
			first, _, _ := strings.Cut(text, "\n")
			fmt.Fprintf(w, "%s: %s — FAILED: %s\n", project, label(le), first)
			failed++
		case strings.Contains(text, "The server offered to move this link"):
			_, why, _ := strings.Cut(text, "stays an ordinary connection for now: ")
			why, _, _ = strings.Cut(why, "\n")
			fmt.Fprintf(w, "%s: %s — NOT moved: %s\n", project, label(le), why)
			failed++
		default:
			fmt.Fprintf(w, "%s: %s — its server does not offer moving it; left as it is\n", project, label(le))
		}
	}
	return failed
}

// refusedForGood dials le once more and reports whether its server
// refuses it deliberately: the link's credential is not honoured, or the
// server has no such link. Anything else — a network failure, a server
// restarting — is no reason to forget it.
func refusedForGood(le connstore.ListedEntry) bool {
	conn, agent, err := hubconn.DialAny(le.Target.Link, hubconn.DialOptions{
		ReconnectSecret: le.Entry.ReconnectSecret, AgentID: le.Entry.PeerID})
	if err == nil {
		if conn != nil {
			conn.Close()
		}
		if agent != nil {
			agent.Close()
		}
		return false
	}
	var refused *hubconn.HandshakeRefusedError
	return errors.As(err, &refused) && refused.Deliberate()
}

// label names a stored link for a report without its credential.
func label(le connstore.ListedEntry) string {
	at, _, _ := strings.Cut(le.Target.Link, "#")
	name := le.Entry.LocalName
	if name == "" {
		name = le.Entry.Topic
	}
	if name == "" {
		return at
	}
	return fmt.Sprintf("%q (%s)", name, at)
}

func connReq(name string) mcp.CallToolRequest {
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{"connection": name}
	return req
}
