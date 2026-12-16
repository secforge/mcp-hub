# Local Peers Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every roster entry tells the model whether that peer runs on the same machine as the same OS user, so it hands local peers paths and uploads only for the rest.

**Architecture:** The client sends a private random value (`Agent-System-Id`) on every connect. The server compares stored values per viewer and puts only `local: true` on roster members. The client shows it in the roster notice, `hub_peers`, the connect note and the `hub_file_upload` description.

**Tech Stack:** Go (module `github.com/secforge/mcp-hub`), gorilla/websocket, mcp-go. Tests: `go test` (the release builds with `GOEXPERIMENT=jsonv2`).

**Spec:** `docs/superpowers/specs/2026-12-16-local-peers-design.adoc`

## Global Constraints

- Header name `Agent-System-Id`; roster field `local` (bool, omitempty); feature key `localPeers` with value `true`.
- Client value: 32 random bytes, unpadded base64url (43 chars), file `<connstore.Dir()>/system-id`, mode 0600, created once, reused after.
- Server accepts 16–128 chars of `[A-Za-z0-9_-]`; anything else counts as absent (never a refusal).
- The value never leaves the server: not in rosters, `joined`, logs (`hublog`), or errors.
- `local` is absent for the receiving peer itself, for peers that sent no value, and on the httpmcp transport.
- Code comments state current behaviour only (no dates, no history).
- Nothing is committed (Steffen decides commit/release separately); the "Commit" steps below are replaced by a `git status` check.

## Review Focus

- A system-id file that exists but is empty, truncated or garbage: the client must replace it with a fresh valid value instead of sending junk (test in Task 1).
- An unreadable config dir (permissions): connect must still work, just without the header (test in Task 1).
- Two peers with the same value in one session: each sees the other as local, and neither sees itself (test in Task 2).
- A peer that reconnects without a value after having one: the next roster no longer marks it local (test in Task 2).
- An agent conversation whose server declares no `localPeers`: the connect note says nothing about locality, and no `local` is shown even if a malformed roster carries it (test in Task 3).

---

### Task 1: Client system id and header

**Files:**
- Create: `internal/systemid/systemid.go`, `internal/systemid/systemid_test.go`
- Modify: `internal/wire/wire.go` (constants and validator), `internal/hubconn/conn.go:1094` area (dial headers)

**Interfaces:**
- Produces: `wire.SystemIDHeader = "Agent-System-Id"`, `wire.FeatureLocalPeers = "localPeers"`, `wire.ValidSystemID(s string) bool`; `systemid.Get() (string, error)`.

- [ ] **Step 1: Write failing tests** in `systemid_test.go` (use `t.Setenv("MCP_HUB_CONNSTORE_DIR", t.TempDir())`):
  - `TestGetCreatesOnceAndReuses`: two `Get()` calls return the same value; `wire.ValidSystemID(v)`; `len(v) == 43`; file mode `0o600`.
  - `TestGetReplacesAGarbageFile`: write `"bad value!"` to the file; `Get()` returns a valid 43-char value and rewrites the file.
  - `TestGetFailsWithoutAWritableDir`: point the env at a path under a 0o500 dir (skip as root); `Get()` returns an error.
  - In `internal/wire`: `TestValidSystemID`: 15 chars false, 16 true, 128 true, 129 false, `"a/b…"` false.
- [ ] **Step 2: Run** `go test ./internal/systemid ./internal/wire -run 'Get|ValidSystemID'`. Expected: FAIL (undefined).
- [ ] **Step 3: Implement** `wire.ValidSystemID` (regexp `^[A-Za-z0-9_-]{16,128}$`) and `systemid.Get`. Read the file; if valid, return it. Otherwise generate it with `crypto/rand` and `base64.RawURLEncoding`, and write tmp + rename with 0o600 under `MkdirAll(dir, 0o700)`. Cache it in a package `sync.Once`-free mutex-guarded var so tests with different dirs still work: cache key = dir.
- [ ] **Step 4: Add the header in `conn.go`'s dial**: `if id, err := systemid.Get(); err == nil { header.Set(wire.SystemIDHeader, id) }`. No error surfaced.
- [ ] **Step 5: Test the header is sent**: in `internal/hubconn/conn_test.go`, `TestConnectSendsTheSystemID`: an httptest server records `r.Header.Get("Agent-System-Id")` on upgrade; after `Connect`, it equals `systemid.Get()`.
- [ ] **Step 6: Run** `go test ./internal/systemid ./internal/wire ./internal/hubconn`. Expected: PASS.

### Task 2: mcp-hub-server marks local per viewer

**Files:**
- Modify: `internal/hubsession/session.go` (Peer interface, `membersLocked`, Join/broadcastRoster), `internal/wsserver/server.go` (read header, peer field, feature on joined), `internal/httpmcp/peer.go` (interface method), `internal/wire/wire.go` (`RosterMember.Local`, `NewJoined` features)
- Test: `internal/hubsession/session_test.go`, `internal/wsserver/server_test.go`

**Interfaces:**
- Consumes: `wire.SystemIDHeader`, `wire.ValidSystemID`, `wire.FeatureLocalPeers` (Task 1).
- Produces: `hubsession.Peer.SystemID() string`; `RosterMember.Local bool` (`json:"local,omitempty,case:strict"`); `func (s *Session) membersForLocked(viewer Peer) []wire.RosterMember`.

- [ ] **Step 1: Write failing tests**:
  - `TestRosterMarksPeersWithTheSameSystemIDLocal` (hubsession, fake peers): A and B have value X, C has Y, D has "". A's roster: B local, C and D not, A itself not. C's roster: nobody local.
  - `TestAPeerThatReconnectsWithoutAValueIsNoLongerLocal`: B rejoins (same secret) with ""; A's next roster has B not local.
  - `TestTheSystemIDNeverLeavesTheServer` (wsserver): connect two clients with the same header; neither the `joined` nor the `roster` raw frames contain the value; each roster marks the other `local: true`; `joined.features.localPeers == true`.
  - `TestAMalformedSystemIDCountsAsAbsent` (wsserver): header `"short"` → connect succeeds, nobody local.
- [ ] **Step 2: Run** `go test ./internal/hubsession ./internal/wsserver -run 'Local|SystemID'`. Expected: FAIL.
- [ ] **Step 3: Implement**: wsserver reads `r.Header.Get(wire.SystemIDHeader)` and keeps it only if `ValidSystemID`, storing it on `peer.systemID`. `httpPeer.SystemID()` returns "". `membersForLocked(viewer)` sets `Local` when `viewer.SystemID() != "" && m.SystemID() == viewer.SystemID() && m.ID() != viewer.ID()`. Join and broadcastRoster deliver a roster built per recipient instead of one shared value. wsserver's joined carries `Features{"localPeers": true}`. `hublog` is untouched: the value is never passed to it.
- [ ] **Step 4: Run** `go test ./internal/hubsession ./internal/wsserver ./internal/httpmcp`. Expected: PASS.

### Task 3: Client shows locality to the model

**Files:**
- Modify: `internal/hubconn/conn.go` (`PeerInfo.Local`, roster decode, `func (c *Conn) LocalPeersDeclared() bool`), `internal/hubconn/format.go` (`rosterName`), `internal/mcptools/tools.go` (`handlePeers`, connect note near `FilesLimits`), `internal/mcptools/files.go` (`hub_file_upload` description)
- Test: `internal/hubconn/format_test.go`, `internal/mcptools/files_test.go` (connect note), `internal/mcptools` peers test

**Interfaces:**
- Consumes: `RosterMember.Local`, `wire.FeatureLocalPeers`.
- Produces: `PeerInfo.Local bool`; `Conn.LocalPeersDeclared() bool` (true when the conversation's features carry `localPeers: true`).

- [ ] **Step 1: Write failing tests**:
  - `TestRosterSaysWhichPeersAreLocal` (format_test): decoding a roster with `"local":true` on one member, on a conn that declared the feature, gives `office (…, owner "Ann Lee" us_1, local)`; a member without it has no `local`.
  - `TestLocalIsIgnoredWhereTheServerDeclaresNone`: same roster, feature undeclared → no `local` anywhere.
  - `TestPeersListsLocal` (mcptools): `hub_peers` line ends with ` local` for that peer.
  - `TestConnectNoteExplainsLocalPeers`: with the feature, the connect result contains `marked local share this machine and user`; without it, no such sentence.
- [ ] **Step 2: Run** the four tests. Expected: FAIL.
- [ ] **Step 3: Implement.** The roster decode sets `Local: m.Local && c.LocalPeersDeclared()`, decided where the conn's features are known. `rosterName` appends `, local` after the owner. `handlePeers` appends ` local`. The connect note adds: "Peers marked local share this machine and user: give them file paths directly; use hub_file_upload only for the others." The `hub_file_upload` description adds: "Not needed for a peer marked local (same machine and user): give it the path instead."
- [ ] **Step 4: Run** `go test ./internal/hubconn ./internal/mcptools`. Expected: PASS.

### Task 4: Docs and full verification

**Files:**
- Modify: `docs/wire-protocol.md` (§ connect headers near `Agent-Name`; § 2.3 roster; features list), `README.adoc` (`hub_peers` / `hub_file_upload` rows)

- [ ] **Step 1:** Document the header (format, absent-if-malformed, never forwarded), `local` on roster members (per viewer, never for self or people), and `features.localPeers`.
- [ ] **Step 2:** `asciidoctor README.adoc` builds without warnings other than the missing optional `rouge` gem.
- [ ] **Step 3:** `GOEXPERIMENT=jsonv2 go vet ./... && GOEXPERIMENT=jsonv2 go test ./...` — all `ok`.
- [ ] **Step 4:** `git status --short` lists only the intended files; nothing committed.
