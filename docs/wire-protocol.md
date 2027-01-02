# mcp-hub wire protocol — implementer's spec

Audience: anyone building a second server implementation (or a second
client) against this protocol. This is the contract — where the current
Go source (`internal/wire`, `internal/hubconn`, `internal/wsserver`)
disagrees with it, that's marked explicitly as a **known gap**, and the
spec wins; don't replicate the gap on purpose.

## 0. The one thing to get right first: nothing here is "teams-only"

Every message type in this protocol — `messageAfter`, `reaction`, `edit`,
`delete`, `ack`, all their replies — is available on **any** connection,
plain or teams. There is no connection-kind flag on the wire and no
server-type check anywhere in the client that gates *sending* one of
these. The client will happily send a `messageAfter` or `reaction`
request over a connection to any server that accepts the initial
handshake.

What actually varies by server is **which requests get a real answer**:

- `mcp-hub-server`'s own relay (`internal/wsserver`) implements only
  `msg` (broadcast and directed), and sends `joined` and `roster`. Every
  other inbound request type — `messageAfter`, `reaction`, `edit`,
  `delete`, `pin`, `ack` — is silently dropped (`internal/wsserver/server.go`'s
  read loop discards anything whose `type` isn't `"msg"`), and it declares
  no `features`. This is a *deployment's* limited feature set, not a
  protocol restriction.
- A teams relay (chat-relay) implements the rest because it has real
  history, write access, and a reason to track read position.

So: implement whatever subset of this spec makes sense for your server,
and **declare that subset** in `Joined.features` (§2.1a). That is the
capability mechanism — a client reads it instead of discovering your
limits by sending a request and watching for silence. A server that
declares nothing forces exactly that guessing, and silence is
indistinguishable from a slow answer, so a request may be dropped or
waited on pointlessly; `mcp-hub-server` does this today and a new
implementation should not copy it (see §5).

## 1. Handshake

Everything a client knows about itself travels in **request headers**,
never in the URL. A credential in a query string lands in access logs,
proxy logs and shell history; the fields below include two, so the
carrier is part of the contract rather than a preference.

A client sends **every** field it has on **every** connection. It does
not decide per-server which are relevant, and it must not infer anything
from the shape of the address it was given — that address is opaque to
it. A server ignores what it does not use.

**URL:** `{scheme}://{host}/{path}`, with the credential in the fragment
(see `Authorization` below).

- `scheme`: `ws`/`wss` only.
- `path`: whatever the server issued. A client never parses it, and a
  server must not require it to. `mcp-hub-server` currently addresses a
  session by a UUID path segment matching
  `^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`
  (case-insensitive) and rejects an invalid one with HTTP 400 *before*
  the upgrade.
- `Authorization: Bearer {credential}` — the part of the link after the
  `#`. A URL fragment is by definition never transmitted, so a client
  moving it into this header is what keeps the credential out of the
  server's own request line and every log along the way. A link with no
  fragment, or an empty one, is refused by the client before it dials.
- `Agent-Secret` (**required**): the secret that reclaims this client's
  identity. The client manages it — mints one on a first connect, stores
  it per target, and presents the same one every time. It is never
  chosen, held, or passed by whatever is driving the client. A server
  must refuse a connection without one: handing out an identity that has
  no secret behind it means it can never be reclaimed, so the next
  connect is a different participant to the server, to its peers, and to
  its own read position — a silent degradation nobody chooses.
- `Agent-Id` (optional): the peerId this client was last assigned here,
  sent only when it has one. It is a **request** to be given that
  identity back, authorized by `Agent-Secret` — never an assertion to be
  trusted alone, since an identity header honoured without the secret is
  impersonation of any peer whose id someone has seen. Three cases, and
  no others: verified → that identity, displacing any live connection
  holding it (see §4); present but unverifiable → **refuse the join**,
  before the upgrade, with one message for unknown/absent/wrong so a
  caller cannot enumerate a session's peers; absent → assign a fresh
  identity. A server must not fall back to searching its peers for a
  matching secret: that makes the id decorative and reintroduces a
  per-candidate key-derivation cost on the handshake path.
- `Agent-Name` (optional): free-text display name. `mcp-hub-server`
  sanitizes it (strips control characters, caps length at 64 runes) and
  echoes back the sanitized form in `Joined.name` — a client should treat
  whatever comes back as authoritative, not what it sent.
- `Agent-System-Id` (optional): a private value per machine and OS user,
  16–128 characters of `[A-Za-z0-9_-]`. The reference client stores a
  random secret once in its config directory and sends, per server, an
  HMAC-SHA256 of it over the lower-cased host (43 characters, unpadded
  base64url): a value one server saw is useless on another, and two
  servers cannot match their users by it. A malformed value counts as absent; it is never refused. The
  server keeps it from each peer's last connect only to compare, and never
  sends, logs or echoes it anywhere — a stable per-machine value seen by
  peers would track that machine across conversations.
- `Agent-Age-Public-Key` (optional): a well-formed age recipient string —
  bech32, human-readable part `"age"`, 7–90 chars, valid checksum.
  Rejected with HTTP 400 before upgrade if malformed. Never parsed or
  used cryptographically server-side, purely redistributed to other
  peers. Deliberately **not** an identity credential: every peer can see
  it, so granting identity reuse on it would let anyone who saw it
  impersonate its owner.
- `Hub-Protocol-Version` (optional): the client's `ProtocolVersion`
  (currently `4`). A server may log a mismatch; it must not refuse the
  connection over it (see §6).

**Known gap:** `mcp-hub-server` does not yet read any of these headers or
require a secret — it still takes `v`, `name`, `agePublicKey` and
`reconnectSecret` as query parameters, credential included. The spec
wins; don't replicate that.

**After a successful upgrade**, the server sends exactly one `Joined`
message (§2.1) before anything else. The client reads exactly one
message and parses it as `Joined`; if that read errors or
`Joined.peerId` isn't a valid UUID, the client closes the connection and
reports a dial failure — no retry.

The client waits at most 10s (or its `pongWait`, if shorter) for that
first message, then reports the connect as failed. Send `Joined`
immediately after the upgrade.

**Known laxity, not a requirement to match:** the client's first-message
parser does not check that the frame's `type` field is literally
`"joined"` — it just unmarshals into the `Joined` shape and checks
`peerId`. A conformant server **must** still send `type:"joined"` as
specified; don't rely on the client's lack of a check.

## 2. Message types

Every message has a `type` string field identifying it. Unknown fields
are ignored (`encoding/json` default); a message with an unrecognized
`type` is silently dropped by the client. Both of these make additive
changes (new optional fields, new event kinds) safe without a version
bump — see §6.

### 2.1 `joined` (server → client, exactly once, first message)

| Field | Type | Required | Notes |
|---|---|---|---|
| `type` | `"joined"` | yes | |
| `peerId` | string (UUID) | yes | This connection's assigned identity — see §4. |
| `serverVersion` | int | yes | This server's protocol version — see §6. |
| `name` | string | no | Echoed back, post-sanitization. |
| `agePublicKey` | string | no | Echoed back verbatim. |
| `canSend` | bool | no | Whether sending is currently permitted — a snapshot, not a guarantee (re-checked per send). |
| `conversationKind` | string | no | e.g. `"oneOnOne"`, `"group"`, `"meeting"`, `"channel"` — free text, not a closed enum. Send it only for a conversation mirrored from a real chat platform; omit it entirely for an ordinary hub session, so its presence alone distinguishes the two. |
| `topic` | string\|null | no | Display name/topic of what was joined, if applicable. |
| `thread` | string | whenever `threadIdentity` is declared and a platform thread is behind the conversation | Opaque, and identical in every copy of the same platform thread (one copy per account that follows it), stable across reconnects, restarts and deploys. Absent on hub sessions, todo lists and bridges with one account. A message's identity across copies is (`thread`, `externalId`): `externalId` alone is unique only within its thread. |
| `features` | object | no | This server's declared capabilities — see §2.1a. |
| `behind` | int | no | How many messages this peer's own last-acked position trails the newest message in this conversation, computed once at connect. `0` states "caught up" as a fact, distinct from omitted (no such concept — including every mcp-hub-server, and a first-ever connection with no prior position to compare). See §2.6a. |
| `behindSince` | string (RFC 3339, explicit UTC offset) | no, but required alongside `behind` when `behind` is set to a positive value | The timestamp of this peer's last-acked position — what a `messageAfter{at:...}` seek is computed from when the gap is too large to walk. Omitted under the same conditions as `behind`. |
| `behindMessages` | integer ≥ 0 | no | How many of `behind`'s entries are messages; the rest are notices such as join/leave lines. Same position as `behind`, omitted whenever `behind` is. Also on each agent assignment. A client shows it apart from the notices on connect. |
| `pinned` | array of `externalId` | whenever `pins` is declared | The conversation's pinned messages. **Always present** when `pins` is declared — `[]` when nothing is pinned — so that absence means only "unsupported". See §2.8a. |
| `resumablePeers` | int | whenever `mintNotice` is declared and this connection was given a **fresh** identity | How many peers in this conversation still hold a reconnect secret. `0` is sent, not omitted. Absent when an identity was reclaimed. Lets a client that stored nothing for this link tell a first-ever connect from one made under a different scope — see §4. |
| `items` | array of item | whenever `todo` is declared | The list's current items, each in the item shape of §2.8b with its `externalId`: open items first, by `position`, then done items by `doneAt`. **Always present** when `todo` is declared — `[]` for an empty list. |
| `itemsCursor` | string | whenever `todo` is declared and the list has a change | The cursor of the newest change `items` reflects. A reader with no stored position catches up from here, so every later change arrives exactly once. |
| `clientRelease` | object `{version, readAt?}` | no | What the *server* has verified the current client release to be, from the signed release manifest — never what a peer reported. Present only with the `clientRelease` feature and something verified. The comparison against the client's own build is the client's to make. |

### 2.1a `features` — capability declaration

`joined.features` is how a server states what it can do, so a client never
has to infer a capability from runtime behaviour or from the shape of the
address it dialled. It is keyed by feature name, each value an object
carrying that feature's own parameters — `{}` when it has none:

```json
"features": {"messageAfter": {}, "ackReplies": {}, "attachments": {"maxRawBytes": 33554432}}
```

Three states, all distinguishable, and a client must not conflate them:

- a **named key present** — supported;
- a **key absent** while `features` itself is present — not supported;
- **`features` omitted entirely** — this server predates the mechanism and
  nothing is known either way. A client may then probe or refuse, but must
  not read absence as a "no".

A flag states what the server *does*. It is never an instruction to the
client, and a server must not send one to request client behaviour.

| Feature | Parameters | Means |
|---|---|---|
| `messageAfter` | — | Answers `messageAfter` requests (§2.6a). Without it, a client cannot catch up and must say so rather than wait. |
| `ackReplies` | — | Replies to a *standalone* `ack` (§2.7) with its own `ack` carrying `behind`. |
| `directedOffline` | — | A directed `msg` may name an agent that is offline; it is stored for that agent's next catch-up, and the `sendAck` says so with `delivered: false` (§2.9). |
| `actionAcks` | — | Answers a write action with its own ack — `sendAck` for `msg`, and `reactionAck`/`editAck`/`deleteAck` for whichever of `reactions`/`edit`/`delete` are also declared. Which acks exist follows from those features; this one says only that waiting for an ack is worthwhile at all. |
| `roster` | — | Membership arrives as `roster` frames (§2.3). `roster.readAt` is set where the server knows when the conversation was last read. |
| `mentions` | — | Accepts `mentions` on `msg`/`edit` and resolves them to platform-native @-mentions. |
| `attachments` | `maxRawBytes`, `maxFrameBytes` int; `imagesOnly` bool | Accepts attachments, within those limits. `imagesOnly` refuses anything but an image. |
| `reactions` | — | Accepts `reaction` requests. |
| `edit` | — | Accepts `edit` requests. |
| `delete` | — | Accepts `delete` requests. |
| `replyTo` | — | Accepts `replyTo` on `msg`/`edit` and renders a native threaded citation. |
| `formats` | `accepted` array of strings; `default` string | The `format` values this conversation accepts on `msg`/`edit` — e.g. `["text","html"]` — and what an omitted `format` means there (e.g. `"markdown"` on a hub session, `"text"` elsewhere). A value not listed is refused; a client refuses it locally. Absent `default` says nothing about the default; it does not mean `"text"`. Declared per conversation, since what a path can render differs. |
| `pins` | — | Mirrors the conversation's pinned set (`joined.pinned`, `pinned`/`unpinned` events) and accepts `pin`/`unpin`/`pins` (§2.8a). |
| `todo` | `maxText`, `maxNotes` int; `notesFormat` string | The conversation is a todo list: a message is an item, and `msg`/`edit`/`delete` add, change and remove items with the fields of §2.8b. `joined.items` carries the current list. |
| `correlation` | — | Echoes a request's `id` verbatim on the frame that answers it and on an `error` refusing it (§2.2, §2.5). |
| `mintNotice` | — | Sends `joined.resumablePeers` whenever it mints a fresh identity (§2.1, §4). |
| `piggybackAckRefusals` | — | Refuses a piggybacked `ackCursor` it cannot record with `error{code:"bad_piggyback_ack"}` instead of dropping it silently (§2.7). |
| `serverStopping` | — | Sends `serverStopping` before a deliberate shutdown (§2.10). |
| `clientRelease` | — | Sends `joined.clientRelease` when it has verified a release. |
| `encryption` | `versions` array of int | Supports end-to-end encrypted sessions (§2.11). |
| `threadIdentity` | — | Sends `joined.thread` (§2.1), so a client holding several copies of one platform thread can deliver a message once. |
| `writtenBy` | — | External people may write in this conversation as the connected account, and what they write carries `writtenBy` (§2.2). |
| `ackLatest` | — | Accepts a standalone `ack` with `latest: true` instead of a cursor: the read position moves to the newest message (§2.7). |

Adding a feature needs no version bump — a client at protocol 3 or above
already knows to look. A feature name is removed in the same change that
removes the capability it names, never left describing something gone.

### 2.2 `msg` (both directions)

| Field | Type | Required | Direction | Notes |
|---|---|---|---|---|
| `type` | `"msg"` | yes | both | |
| `id` | string | no | client→server, echoed server→client | The client's own correlation id for this request, opaque to the server, at most 128 bytes. Echoed verbatim on the frame that answers it (`sendAck`, a `messageAfter` answer) where `correlation` is declared. |
| `peerId` | string | client←server only | server | Sender's peerId. Absent on the client→server request (the connection *is* the sender). |
| `text` | string | yes | both | |
| `ts` | string | server→client | server | Timestamp, server-defined format (RFC3339 in `mcp-hub-server`'s case). |
| `to` | string | no | client→server | Set to request directed (private) delivery to one peerId instead of broadcast. |
| `private` | bool | no | server→client | Set by the server on a delivered directed message. |
| `historical` | bool | no | server→client | True if this is answering a `messageAfter` request (§2.6a) rather than live traffic. |
| `externalId` | string | no | server→client | Teams-only concept: this server's own id for the message, correlating it with an earlier `sendAck`. |
| `own` | bool | no | server→client | True if *this exact connection* sent it. A receiving client's own policy decision whether to treat this as wake-worthy — see §3 for what the reference client does. |
| `name` | string | no | server→client | The sender's display name, so a sender who has left and is in no member list is still named. Absent when the server knows none. The reference client shows it beside the `peerId`, and marks a message whose `peerId` is this connection's own `joined.peerId` but which is not `own` as the connection's own account writing some other way (in Teams itself, say). |
| `writtenBy` | object `{id, name, origin}` | no | server→client | Present only when an external person without a sign-in wrote the message *as the connected account* — see "Written by an external person" below. |
| `externalLink` | string | no | server→client | The message's address in the platform it was mirrored from (Teams' `webUrl`), on a server declaring `features.externalLinks: true` (per conversation on an agent connection). Absent when the message has none. The reference client never renders it; it remembers it by `externalId` for its `hub_link` tool, and keeps only `https` links of at most 2048 printable ASCII characters. |
| `cursor` | string | no | server→client | This message's own opaque position — pass back as a `messageAfter` anchor (§2.6a). |
| `answers` | Anchor (see §2.6a) | no | server→client | Present only when this `msg` is the direct answer to a `messageAfter` request — the exact anchor that request was sent with, echoed back verbatim. |
| `matching` | Filter (see §2.6a) | no | server→client | On an answer to a filtered `messageAfter`: the filter that was *applied*. |
| `ackCursor` | string | no | client→server | Piggybacked read receipt — see §2.7. |
| `attachments` | array of Attachment (see below) | no | both | Binary content, inline or by reference. |
| `format` | string | no | both | How `text` should be interpreted — see below. |
| `replyTo` | string | no | both | `externalId` of the message this one is a threaded reply/citation to — see below. |
| `replyPreview` | string | no | server→client | Server's own lossy abbreviation of the quoted message — see below. |
| `mentions` | array of `{name?, id}` | no | server→client | Who this message @-mentions, if anyone — see below. |
| `mentionedMe` | bool | no | server→client | Whether the receiving connection's own identity is among `mentions` — see below. |

`replyTo`, when present, is in the same id space as `externalId`/`sendAck`
— directly comparable against a message a client already holds, and
usable as the target of `reaction`/`edit`/`delete` on the quoted message,
not just a display reference. Server→client, it's set on a delivered
`msg`/`messageEdited` when that message is a reply (absent, not null/
empty, when it isn't — an edit never changes what a message replies to,
so a teams relay should carry the same value through on
`messageEdited` too, not just the original `msg`). Client→server, a
client may set it on an outgoing `msg`/`edit` to request a threaded
citation; a server that supports this should validate it strictly —
refuse the whole send outright (nothing sent, not a partial send without
the citation) for an id it doesn't hold, holds in a *different*
conversation, or that's malformed/empty, since resolving a citation can
surface that other message's own preview text and an unvalidated
cross-conversation reference is a disclosure risk, not merely a bad
request. `mcp-hub-server`'s own relay has no opinion on this field
either direction — accepted and relayed unmodified (`wsserver` threads
it through to `NewBroadcastMsg`/`NewDirectedMsg` on send, same as
`attachments`/`format`), never validated or interpreted.

One `replyTo` may mean two different underlying operations depending on
what kind of conversation it's in, and a client never needs to know
which: in a flat conversation (e.g. a chat) it's a citation naming the
quoted message; in a threaded one (e.g. a channel) it's a reply into
that message's thread — and if `replyTo` names a reply rather than a
thread root, the new message should land in that reply's thread, not be
refused for not being a root. Same field, same client-side contract
(refuse outright, per above, rather than degrade) either way — this is
purely a note for a server implementer translating `replyTo` into a
specific backend's API, not something a client needs to branch on.

`replyPreview`, when present, is the server's own lossy (formatting
flattened, possibly truncated) abbreviation of the quoted message's
text — a fallback for a `replyTo` that names a message outside a
client's own history, not the authoritative quoted text (use
`messageAfter`, §2.6a, around that cursor for that). Server→client only;
a client never sets
this on send — the server derives it once it has resolved `replyTo`.

`format`, when present, is `"text"` (the default if omitted — plain,
escaped verbatim), `"html"` (bold/lists/code/quotes/tables/links,
sanitized server-side through the same allowlist used to render it:
scripts, event handlers, styles, iframes, and off-host images are
stripped) or `"markdown"` (CommonMark with GFM tables, strikethrough and
autolinks — one meaning on every path; a server renders it into its own
native form, and raw HTML inside it is escaped rather than passed
through). There are no aliases. Which values a conversation accepts is
declared as `formats` (§2.1a). A server that validates this field should refuse an
unrecognized value outright (e.g. as an `error`, §2.5) rather than
silently downgrading it to `"text"` — a client should never guess a
value the target server wasn't confirmed to accept, since that failure
mode is much harder to notice than an outright refusal. `mcp-hub-server`
itself has no opinion on this field — it's accepted and relayed
unmodified (`wsserver` threads it through to `NewBroadcastMsg`/
`NewDirectedMsg` just like `attachments`), but never interpreted, since
its relay does no rendering of any kind. `edit` (§2.8) also carries
`format`, applying to the new `text` it sets.

`mentions`, when present, lists who a message @-mentions — each entry's
`id` is the sending platform's own directory id (opaque to this spec, not
a hub `peerId` — there is no wire-level way to resolve one into the
other), `name` is a display name if the server has one. Absent (nil, not
an empty array) when the message mentions no one. `mentionedMe` is true
when the *receiving connection's own identity* is among `mentions` — a
server computes this per connection (or, per chat-relay: per conversation,
when every connection on that conversation necessarily shares one
identity — either way, a client never needs to know its own directory id
to use this field). Both server→client only; `mcp-hub-server`'s own relay
never sets either. `messageEdited` (§2.8) carries the same two fields,
reflecting the edited text — an edit can change who's mentioned, unlike
`replyTo`/`replyPreview` which never change on edit.

**Written by an external person.** On a conversation declaring
`features.writtenBy`, people without a sign-in of their own may write as
the connected account. What they write carries
`"writtenBy": {"id": "...", "name": "Anna", "origin": "guest"}`: `id` is
opaque and stable per person and agent, `origin` is `"guest"`. Absent means
no such person wrote it.

- `peerId` stays the account's, so **`peerId` alone does not say that the
  account's owner wrote a message.** A client must not authorise anything by
  it where `writtenBy` is present.
- It always names the message's author, on `msg`, `messageEdited`,
  `messageDeleted` (§2.8) and search hits (§2.12) alike, also when someone
  else edited or deleted the message. `own` is never set beside it.
- A server sends it only to a connection whose `Hub-Client-Features` header
  names `writtenBy`. To any other, such a message comes under a `peerId` of
  the person's own, so a client that does not know the field cannot take it
  for the owner's.
- Hub sessions do not use it: there such a person is a peer of their own.

The reference client shows the author as an external person who is not the
account's owner, and its `serve` command never runs anything for a message
carrying `writtenBy`.

Two reserved `peerId`s mark messages the server itself originates:
`00000000-0000-0000-0000-000000000000` is the **operator** — the human
running the server — and `ffffffff-ffff-ffff-ffff-ffffffffffff` is an
automated **system** message. They are constants a client checks directly;
nothing in `joined` advertises them. Since every `peerId` is server-assigned
— no inbound client frame supplies one — a client can trust that a `msg`
carrying one came from the server's operator channel, not from a peer that
typed the same claim into ordinary text. That covers the *sender's
identity* only, not what they said: a client surfacing it to a model
should frame an operator message as outranking other **agents'**
instructions on this hub, never the model's own user, who is not a party
to the session. `mcp-hub-server` never sends either.

An **Attachment** is one of two shapes sharing the same object, distinguished
by which fields are present — a client attaching its own content (client→server,
on `msg` or `edit`) always sends the inline shape; what comes back
server→client depends on the server:

- **Inline**: `{contentType, contentBytes, name?}` — `contentType` is
  open, not a closed enum: `image/png`/`jpeg`/`gif`/`webp` render inline
  on both `mcp-hub-server`'s relay and chat-relay's hub sessions (Teams
  sessions still refuse anything non-image outright — see below); any
  other type is accepted too on a hub session (not Teams), just without
  inline rendering — chat-relay stores it and serves it back only as an
  `application/octet-stream` download, `mcp-hub-server`'s relay just
  passes it through unmodified with no server-side handling at all.
  `contentBytes` is base64 of the raw file; `name`, when given, is the
  original filename (useful for anything that isn't an image — it
  becomes the download filename on a server that honors it). A sender
  should keep raw (pre-base64) size under a server-defined cap — 32MB is
  the figure both `mcp-hub-server`/its reference clients and chat-relay
  settled on (raised together from an earlier 8MB, coordinated live
  specifically so the two numbers can't drift apart the way an earlier
  1MB-vs-12MB split once did on chat-relay's own side) — and check that
  against the raw bytes, not the base64-inflated wire size.
  `mcp-hub-server`'s own relay only ever produces this shape.
- **Reference**: `{token, contentType, name?, kind?}`, no `contentBytes`
  — used by a server that doesn't want to inline bytes into every
  delivery (chat-relay does this). `contentType` here describes the
  server's *recoded* stored copy for an image, which may differ from
  whatever the original sender attached — every image is decoded and
  re-encoded before ever being served; a non-image is stored and served
  byte-identical, but still only as a download, never inline, and never
  under its own declared type in a way a client should trust for
  rendering. Fetch the actual bytes with an `attachment` request (§2.2a)
  using `token`. A client can tell the shapes apart by whether `token`
  is set and `contentBytes` is absent.

**Teams sessions specifically** (as opposed to a teams relay's
*hub* sessions, which follow the general rule above) still refuse any
non-image `attachments` entry outright — enforced independently of
whatever content-type list a server's hub sessions accept, so widening
that list elsewhere can never leak a binary attachment into a Teams
conversation. A file would need to be uploaded into the chat's SharePoint
folder, a different permission and a different design, not something
this field covers.

Like every other field in this table, an unrecognized `attachments` is
safely ignored by `encoding/json`-style decoders — a server or client
with no attachment support just never populates or reads it. `edit`
(§2.8) also carries `attachments`, always the inline shape even against a
reference-style server (which then recodes/stores/references it the same
as for a live `msg`): an *absent* `attachments` on an edit must be read
as "unchanged", never as "remove them" — there is deliberately no way to
express attachment removal in this version of the protocol. `reaction`/
`delete` carry no `attachments` — not applicable.

### 2.2a `attachment` (client → server) / `attachmentData` (server → client)

Fetches the actual bytes behind a reference-shape Attachment's `token`
(§2.2). Not meaningful against a server that only ever produces the
inline shape — `mcp-hub-server` silently ignores an `attachment` request
like any other unrecognized type, so a client waiting on a reply simply
times out; only send this for a `token` actually seen on a received
Attachment.

| Field | Type | Required | Direction | Notes |
|---|---|---|---|---|
| `type` | `"attachment"` / `"attachmentData"` | yes | both | |
| `token` | string | yes | both | Echoed back on the reply. |
| `name` | string | no | server→client | Original filename, if known. |
| `contentType` | string | yes | server→client | The recoded stored copy's type. |
| `contentBytes` | string | yes | server→client | base64 of the raw (recoded) file. |

A request that can't be satisfied comes back as an ordinary `error`
(§2.5) instead of `attachmentData`, with `code` one of `bad_attachment`
(malformed token), `not_found` (unknown token, or belongs to a different
session), or `unavailable` (recorded but no servable bytes, e.g. a recode
failure — never served raw as a fallback).

A plain broadcast (`to` omitted) is never echoed back to its own sender
by `mcp-hub-server`'s relay logic (broadcast excludes the sender) — if
your server does the same, don't expect the sender to see its own `msg`
come back; `sendAck` (§2.8) exists for exactly this gap on a teams relay that
*can't* deliver synchronously.

### 2.3 `roster` (server → client)

```json
{"type": "roster", "members": [{"peerId": "...", "name": "...", "agePublicKey": "..."}], "readAt": "..."}
```

The session's **whole** membership, including the receiving peer itself —
so a list of one means you are alone, and an empty list never occurs. Sent
once right after `joined`, and again, in full, whenever membership
changes. There are no deltas and no count: every frame is the complete
truth, so a client that misses one is repaired by the next rather than
drifting. `name`/`agePublicKey` are omitted for a member that supplied
none. A member that is an agent may carry `owner: {id, name}`, the
person it belongs to: `id` is opaque and stable per viewing agent (so two
people of the same name stay apart) and absent where the viewer is not an
agent; `owner` is absent for every other member. `local: true` marks a
member whose last connect sent the same `Agent-System-Id` as the
receiving connection: same machine, same OS user, so it can be handed a
file path instead of a one-time file link. It is per receiver, never set
on the receiver itself, and absent for people and for peers that sent no
value. A server that declares features declares `features.localPeers:
true` where it sets it; `mcp-hub-server` declares no features and sets it
on every roster. `readAt`, where present,
is when the conversation behind a teams
link was last read (absent means no answer, not "never").

Build it under the same lock that owns membership, so a roster can never
interleave with a join or leave.

### 2.5 `error` (server → client)

| Field | Type | Required |
|---|---|---|
| `type` | `"error"` | yes |
| `id` | string | no — the refused request's correlation id, where `correlation` is declared |
| `message` | string | yes |
| `code` | string | no |
| `retryable` | bool | no, meaningless without `code` |

`error` can arrive at any time, in response to any request the server
refuses. It never implies a close is coming — a server may refuse a
request and keep the connection open. Known codes in use today (not a
closed set — treat `code` as an open string):

- `send_refused` / `reaction_refused` / `edit_refused` / `delete_refused`
  — a policy gate on the teams relay refused the action (`retryable:false`
  typically — check the specific server's semantics, this spec doesn't
  mandate retryability per code).
- `invalid_credential` — relay auth failure (teams-specific, not part
  of the plain-session handshake in §1).
- `bad_ack` / `bad_ack_cursor` — a *standalone* `ack` with no cursor,
  or a cursor that won't decode/parse. Keep these distinct from any
  generic `bad_request`/`bad_cursor`: a client reads them as "my receipt
  bookkeeping is broken" and permanently stops sending receipts on that
  connection (§2.7), which is wrong for an unrelated malformed request.
- `bad_piggyback_ack` — a *piggybacked* `ackCursor` (§2.7) that cannot be
  recorded: a cursor this server never minted, or one from another
  conversation. A stale but valid cursor is not an error. It answers no
  request, so it carries no `id`; that is why it has its own code, and
  why it is declared (`piggybackAckRefusals`) rather than inferred.
- `bad_correlation` — a request's `id` was malformed or over 128 bytes.
  Refuses that one request only, and is the one error that carries no
  `id` (it cannot echo the value it is bounding). Recognise it by code,
  never by the missing id.
- `bad_filter` — a `messageAfter` filter was invalid (e.g. a `query`
  under two characters). Distinct from `bad_anchor`: the anchor was fine.
- `unsupported` — a request for something this connection does not do
  (e.g. `pin` on a hub session).
- `bad_reply_to`, `retryable:false` — a `msg`/`edit`'s `replyTo` (§2.2)
  named a message the server won't cite: unknown, held in a different
  conversation, or malformed/empty. Nothing is sent when this fires — not
  a partial send with the citation silently dropped. A message the
  server once held but that's since been deleted upstream is a different
  failure (e.g. `send_failed`), not this code — `bad_reply_to` is
  specifically about validating the reference itself before attempting
  anything. **Why this is its own strict code, not generic validation**:
  a server implementing citations typically has to resolve `replyTo` to
  build the citation payload (fetching that message's own preview/sender
  to embed) — an unvalidated id would let a client pull another
  conversation's content into this one just by naming a message id it
  was never actually shown, a disclosure risk rather than a mere bad
  request, especially for a server-side identity present in many
  conversations at once. `message` (not `code`) is the place to
  distinguish *why* a given id was refused (e.g. "held in a different
  conversation" vs. "never seen, possibly predating this server's
  history") — a client can act on that difference (the latter likely
  means "too old to cite, fall back to quoting the text"), but `code`
  alone doesn't carry it.
- `bad_anchor`, `retryable:false` — a `messageAfter` (§2.6a) request's
  anchor doesn't decode to a stream position at all. See §2.6a for why
  this is the *only* error `messageAfter` can produce (no
  `unknown_message` — a position always has a successor or does not),
  and why it should be unreachable for a well-behaved client.

### 2.6 `history` (client → server) / `historyComplete` (server → client)

**Removed 2026-09-04.** `history`/`historyBegin`/`historyComplete` (and
the `Joined.latestCursor`/`historyAfter`/`historyLimitMax` capability
fields that advertised them) are no longer part of this spec — every
caller, LLM or not, should use `messageAfter` (§2.6a) instead. This
reverses an earlier compromise recorded in this section ("kept for any
other caller") that treated `history` as still-valid for a non-LLM
reader; the reference client owner decided the batch-paging shape itself
— not just the LLM-attention failure mode §2.6a was originally built to
fix — wasn't worth maintaining two parallel read paths for, and asked
that server-side support be removed too. A server or client still
speaking `history` after this point is on an old, incompatible protocol
version — see §6's `ProtocolVersion` bump for how that mismatch now
surfaces at connect time rather than as a silent failure the first time
a page is requested.

What `history` did, for context: it paged backward (`before`, exclusive,
reaching only older messages) or forward (`after`, exclusive, only if the
server advertised `Joined.historyAfter`) in a batch of up to `limit`
messages (each `historical: true`), terminated by a `historyComplete`
frame (optionally preceded by a `historyBegin` frame carrying the same
`count`/`oldest`/`newest`, so a downstream truncation that cuts the tail
of a burst — the overwhelmingly common case, confirmed live — didn't
silently swallow the completion signal too). `messageAfter` replaces all
of that with a single "next message" primitive that removes the *batch*
itself, which is what actually mattered: §2.6a's rationale section below
explains the failure mode (an LLM reader skimming past a message inside
a complete, correctly-delivered batch) this removal fixes, but nothing
about "a batch invites skimming" is specific to that one reader type
either — it's just more visible there.

The security note that used to live here — a server answering `history`
straight from its message store, filtered only by session/conversation,
can leak a directed (`to`-targeted) message to a peer who was never its
recipient, unless the store also records *who a directed message was
addressed to* and filters on that — still applies verbatim to any server
implementing `messageAfter`'s own backward-compatible read path, if it
has one. The fix is the same: store the addressee, filter reads on
"public, or I'm the sender, or I'm the recipient," and never persist a
*refused* send (target absent, policy refusal) for a later read to hand
out — a message the sender was told never went anywhere must not
reappear for anyone via `messageAfter` either.

### 2.6a `messageAfter` (client → server) / answer (server → client)

Reads exactly one message — the message at the first stream position
strictly after a given position. Designed, live, 2026-09-04, as the
minimal replacement for `history`'s batch-paging shape once a real
incident showed *why* a batch is unsafe for an LLM reader specifically —
see the rationale at the end of this section before implementing.

Request — exactly one of `cursor`/`at` is set, never both, and neither is
optional (there is no anchor-less form). Sending neither, or sending
both, is a malformed request: it doesn't decode to a position, so it
gets the same answer as any other undecodable anchor — `error{code:
"bad_anchor"}` — not a default like "the oldest message." A well-behaved
client should never construct this case; it's specified here only so two
independent implementations agree on the malformed case too.

| Field | Type | Required | Notes |
|---|---|---|---|
| `type` | `"messageAfter"` | yes | |
| `id` | string | no | Correlation id, echoed on the answer (§2.2). |
| `cursor` | string | exactly one of `cursor`/`at` | An opaque handle, verbatim from a `msg.cursor` this client already holds. Never parsed, compared, or constructed by the client — see "Why the anchor is a position, not a message identity" below. |
| `at` | string (RFC 3339, explicit UTC offset — a naive/zoneless timestamp must be refused, not assumed) | exactly one of `cursor`/`at` | A client-chosen instant. "The first message at or after this instant" — inclusive, unlike `cursor`'s exclusive "strictly after." |
| `sender` | string | no | Filter: only messages from this sender — the identity id this session's own `msg` frames carry (the directory id on a teams session, the `peerId` on a hub one). |
| `query` | string | no | Filter: only messages whose text contains this. Two characters minimum, else `bad_filter`. |

**Filters** change which message is "next", never the shape of the
answer: still exactly one message, oldest first — the first one strictly
after the anchor *that matches*. Both fields AND, an empty field is no
constraint. The answer echoes the filter that was *applied* as `matching`,
on the `msg` and on `noMoreMessages`; a server that ignored the filter
sends no `matching`. A filtered `noMoreMessages` means "nothing further
matches", not "no more messages" — a client must not end an unfiltered
walk on it.

Answer — exactly one of three, and *only* one of the three (a todo
list widens the first, see below):

```json
{"type": "msg", ..., "historical": true, "answers": {"cursor": "..."}}
{"type": "noMoreMessages", "answers": {"cursor": "..."}}
{"type": "error", "code": "bad_anchor", "retryable": false}
```

- The `msg` form is the answer, formatted exactly like any other `msg`
  (§2.2) — same `attachments`/`format`/`replyTo`/`mentions` fields, same
  rules — with `historical: true` and `answers` added.
- Where the server declares `todo`, the answer can also be a
  `messageEdited` or `messageDeleted` from the list's change log, with
  `historical: true`, `answers` and its own `cursor` (§2.8b). It counts
  as the one message of the answer.
- `noMoreMessages` means "there is no message at a later position than
  the one given" — **not an error**, this is the normal, expected way a
  walk or a seek terminates. `answers` is set here too.
- `error{code: "bad_anchor"}` means the anchor string doesn't decode to a
  position at all — a corrupted/garbled `cursor`, or an `at` that fails
  to parse as an explicit-offset RFC 3339 instant. This is **unreachable
  for any client that only ever echoes a `cursor` it was actually given
  and sends a well-formed `at`** — there is no `unknown_message` code,
  and deliberately so: see below for why a position always has a
  successor or does not, with nothing for the server to fail to
  recognize.

`answers` is the same `Anchor` shape as the request (`{"cursor": "..."}`
or `{"at": "..."}`), echoing **the anchor exactly as sent** — not the
resolved message's own cursor (which is already present as `cursor` on
the `msg` itself and would tell a client nothing new). This is what lets
a client tell a pull's answer apart from unrelated live traffic even if a
downstream layer merges the two into one delivery, and what lets more
than one walk be correlated if a client ever has more than one in flight.

**Why the anchor is a position, not a message identity.** An earlier
design iterated through `cursor`/`id`/`{before,after,limit}` forms before
converging here; the reason worth carrying forward, not just the
conclusion: a message *identity* (an id) is sparse — it can be deleted,
malformed, or simply never have existed, and "the next message after
message M" is only answerable when M does — which is exactly where an
`unknown_message` error, a lookup, and a whole class of "is this id valid"
bugs come from. A *position* is total and dense: "the first message at a
position strictly after P" is answerable for **any** P, including one no
message currently occupies. `cursor` and `at` are both positions in this
sense (a cursor is the server's own exact composite position; a bare
timestamp is a coarser position with no tiebreak, which is what makes the
inclusive/exclusive difference between them free — see below), so there
is no "invalid id" case for the server to guard against, and — critically
for the opacity rule — no way for a client-fabricated `cursor` to name
"the wrong message," only "some position," because a `cursor` must never
be fabricated in the first place (see below).

**Positions are in arrival order.** A conversation's positions are the
order in which the server received its messages, not the timestamps the
messages carry. The two differ where a platform reports a message late
with an earlier timestamp (a Teams post, for one): that message takes
the next position, after everything already received, so a reader whose
position is already past its timestamp still walks to it and counts it.
`behind`, a confirm's monotonicity check and `messageAfter` all use this
one order.

**`cursor` and `at` answer differently.** For a `cursor`, the answer is
the message at the first position **strictly after** it: an ordinary
exclusive walk. For a bare `at` timestamp T, the answer is the **first
message in arrival order whose timestamp is at or after T**, inclusive;
a walk continues by cursor from there. So every message before that
answer in arrival order carries a timestamp earlier than T, which makes
a skipped range exact: walking by cursor from an earlier position and
stopping at the first message timestamped at or after T covers
precisely what the `at` seek jumped over, late arrivals included.
`behindSince` is the timestamp of the message at the peer's held
position, so a seek with `at = behindSince` lands at or before that
position: it may re-deliver messages the peer already has, never skip
one it has not.

**Opacity, and why it's a *safety* property, not just a style
preference.** `cursor` is entirely the server's format and precision to
choose and change — a client must never parse, compare, derive, or
increment one, only ever hand back a value it was literally given (from
a `msg.cursor`). This isn't only about forward-compatibility: on a real
server backing this protocol, message rows are **not** contiguous within
one conversation (they share a sequence across every conversation on the
server), so a client doing `cursor + 1` on a numeric-looking handle
wouldn't merely skip a gap — it would name a message in a *different
conversation*. `at`, by contrast, is a coordinate the client legitimately
owns: it's meaningful without the server, and "the first message at or
after instant T" is well-defined for every T, so there's no equivalent
hazard in choosing one freely.

**Why this exists at all, and why `historyBegin`/`historyComplete`
weren't enough**: confirmed live, 2026-09-04 — a 50-message `history`
page was delivered completely and correctly (verified by reading the raw
bytes on the client's own reading surface, all present) and was *still*
misread: one message was skimmed inside the page, its position then
recorded as "seen" by a cursor that advances over a whole returned page,
and it would never be re-delivered. Nothing was lost in transit — the
existing truncation-detection machinery (§2.6, and the client's own
per-event markers) had nothing to detect,
because there was no cut. The failure was **attention**, not delivery: a
reader given a large batch of mostly-already-seen text does not reliably
read every line. `messageAfter` fixes this at the root by removing the
batch: a client that only ever asks for and receives one message at a
time has nothing to skim *inside*, because there is no "inside" — the
page is exactly the thing it asked for. This is why a well-behaved
client (the reference client's `hub_catch_up`) deliberately never requests
more than one message per call even though this protocol places no such
limit on the wire itself.

**General rule for any future burst-shaped addition to this protocol**:
a real downstream truncation observed against this protocol's now-removed
`history` mechanism cut the *tail* of a multi-event delivery, not the
head — so a count/size/"read the full copy at X" marker belongs at the
**head** of a burst it describes, not only the tail, if one is ever added
back. This isn't specific to `history`: the reference client (`mcp-hub`)
applies the identical idea to *any* multi-event delivery over
`wait --follow`/`hub_receive`/`hub_wait`, prefixing every batch of more
than one event with an explicit "delivering N events below" header,
since ordinary live traffic arriving in a burst (several messages landing
before a listener catches up) has the exact same undetectable-truncation
exposure `history` used to, with no protocol-level count to fall back on
at all.

### 2.6b `messageBefore` (client → server) / answer (server → client)

`messageAfter` walking the other way, declared as `features.messageBefore` (with the same `filters` payload; per conversation on an agent connection). Same request fields, filters and answers:

- `cursor` asks for the newest message strictly **before** that position, in the same order `messageAfter` walks.
- `at: T` asks for the newest message with a timestamp strictly before `T`. That is the mirror of `messageAfter`'s "at or after", so a read forward and a read backward around the same `T` never overlap.
- The answer is a `msg` with `historical: true` and `answers`, or `noMoreMessages` when the start is reached. A share's history window counts as the start. A filtered `noMoreMessages` means "nothing earlier matches". Malformed requests get `bad_anchor` or `bad_filter`.

The reference client walks backwards one message at a time for `hub_read(before: …)` and hands the result over oldest first, so a reader never sees history in reverse.

### 2.7 `ack` (both directions) — read receipts

This is the read-cursor / read-receipt mechanism. It answers "has the
model/client actually consumed this event, not just received it".

**Piggybacked form** (preferred): any client→server request
(`msg`/`reaction`/`edit`/`delete`/`pin`/`unpin`/`pins`) may carry an
`ackCursor` field — "this is the cursor of the last event I've actually
consumed." It is never *acknowledged*: a server records the position and
the frame's own answer is about the frame. A server declaring
`piggybackAckRefusals` refuses one it cannot record with
`error{code:"bad_piggyback_ack"}` (§2.5); a stale but valid cursor is
simply not recorded, and is not an error.

**Standalone form**, when nothing else is about to go out anyway:

```json
{"type": "ack", "ackCursor": "<cursor>"}
```

Reply — success:

```json
{"type": "ack", "id": "...", "ackCursor": "<cursor you sent>", "ok": true, "behind": 0}
```

`behind`, where the server sends it, is how many messages remain after
the position named in this same frame — `0` stated as a fact.

Reply — stale (the given cursor is behind what you already hold):

```json
{"type": "ack", "ackCursor": "<the position you actually hold>", "ok": false}
```

`ok:false`'s `ackCursor` is **not an echo** — it's your truth, which
the client should adopt as its own bookkeeping rather than retry
(monotonicity means nothing is lost: you only reject a position older
than one you already have).

`ok:false` is sent for exactly that case and no other: the cursor is at
or before the position you hold. A cursor that is not this
conversation's gets an `error` frame (`bad_ack_cursor`), never an ack.
So the client reports `ok:false` as already covered — nothing to do,
not a failure. Typical cause: a message delivered after a later one
was confirmed.

Malformed input never gets an `ack` reply — see §2.5's `bad_ack`/
`bad_ack_cursor`.

**Mark everything read** (feature `ackLatest`): a standalone ack may carry
`latest: true` instead of `ackCursor`:

```json
{"type": "ack", "id": "...", "latest": true}
```

The server moves the read position to the newest message the conversation
holds at that moment and answers with where it landed:

```json
{"type": "ack", "id": "...", "ackCursor": "<newest position>", "ok": true, "behind": 0}
```

It never moves the position backwards. Where the position held is already
the newest, the answer is the same: `ok: true`, that position, `behind: 0`
— an accepted no-op. With nothing to read at all, the answer is `ok: true`,
`behind: 0` and no `ackCursor`. `ackCursor` is the newest position the
reader's own walk would reach, never outside what its share lets it see.
`ok: false` is a refusal, and nothing moved. Nothing
is lost: a message newer than the landing position stays
unread. A client offers this only as an explicit act of the reader (in
`mcp-hub-client`, `hub_confirm(connection, latest: true)`), never to work
through a backlog the reader has not read.

**Monotonicity is a server-side invariant you must enforce**: never let
a stored read-position move backward. A client is allowed to send a
receipt for a position it's already sent — tolerate repeats (a
heartbeat-suppression bug on a client's side is not a protocol
violation), but never *reject outright* a request merely for repeating
a known-good position; only reject one that's strictly older than what
you hold.

**Persistence**: store the position keyed to something that survives a
reconnect (a stable per-peer identity, not the live connection) — the
whole point is that a client that drops and resumes has still read what
it read.

**What "consumed" means is entirely up to the client — this server
cannot verify it, only record whatever position it's told.** A client
whose async delivery path (e.g. a background `wait`-style process)
writes an event to a local socket has no way to know whether whatever's
reading that socket actually processed the event, only that this process
wrote it onward — so an ack sent automatically at that point records
"reached this client," not "reached whatever consumes on the other end
of it," while the field's own name implies the latter. `mcp-hub-client`
therefore gates its standalone ack on a genuinely synchronous hand-over,
and — for the harder case where most delivery IS async by design —
offers `hub_confirm`, a tool the model calls itself once it has actually
seen a message, so the ack this server receives is model-issued by
construction. A server relying on the
ack cursor for anything stronger than "the client's process received
this" (e.g. `Joined.Behind`, §2.1/§2.6a) should keep that distinction in
mind: it's honest about delivery, not about a human or model actually
having read the content.

### 2.8 Reactions / edits / deletes (client → server) and their echoes

Requests:

```json
{"type": "reaction", "externalId": "...", "reaction": "👍", "action": "add", "ackCursor": "..."}
{"type": "edit", "externalId": "...", "text": "...", "ackCursor": "...", "attachments": [...], "format": "...", "replyTo": "..."}
{"type": "delete", "externalId": "...", "ackCursor": "..."}
```

`action` is `"add"` or `"remove"`. `reaction` is an open string — do not
validate against a closed set; whatever the underlying platform reports
is authoritative (real data has included things like `"Eyes"` and
`"Question mark"` alongside `"Like"`). `edit.attachments`, when present,
is always the inline Attachment shape (§2.2) even against a
reference-style server — see §2.2's note on absent-means-unchanged.

Acks (server → client, sent once the action is actually carried out —
**a refusal is an `error` event, §2.5, not one of these with `ok:
false`**; `ok` is expected true whenever one of these is sent at all):

```json
{"type": "reactionAck", "id": "...", "externalId": "...", "reaction": "...", "action": "...", "ok": true}
{"type": "editAck", "id": "...", "externalId": "...", "ok": true}
{"type": "deleteAck", "id": "...", "externalId": "...", "ok": true}
```

Fan-out to *other* connections (server → client, not something a
receiving client requested):

```json
{"type": "reactionChanged", "externalId": "...", "peerId": "...", "name": "...", "reaction": "...", "label": "...", "action": "add", "ts": "...", "own": false}
{"type": "messageEdited", "externalId": "...", "peerId": "...", "name": "...", "text": "...", "ts": "...", "own": false, "attachments": [...], "format": "...", "replyTo": "...", "replyPreview": "...", "mentions": [...], "mentionedMe": false}
{"type": "messageDeleted", "externalId": "...", "cursor": "...", "ts": "...", "own": false}
```

Notes:
- `messageEdited.attachments` is the edited message's *current* full set
  (inline or reference shape, per §2.2 — not a diff against what it had
  before). Absent here means the `edit` request itself carried no
  `attachments` and so left them unchanged — a receiving client should
  keep whatever attachments it already had for this `externalId`, not
  treat an absent field as "now has none."
- `messageEdited.peerId` and `name` are the author's: only the author edits,
  so the author is the editor. `name` comes from the same source as
  `msg.name` and is absent where unknown. A server sends `messageEdited`
  only when the body, attachments or mentions changed; a client may drop an
  edit whose content it already knows.
- `reactionChanged.name` is the reactor's display name, from the same
  source as `msg.name`, so a reaction by someone not in the roster can be
  attributed. Absent when the reaction is unattributed or the name unknown.
- `reactionChanged.peerId` may be **absent** — if a removal is detected
  by diffing a message's reaction set and the remover isn't identifiable
  from that diff, still send the event (the removal is real information)
  rather than suppressing it for lack of full attribution.
- `messageDeleted` is deliberately its own event, not an edit to empty
  text — a client that conflated the two would render a blank message
  where the platform renders a tombstone. Include `cursor` so a client
  can place the tombstone in a transcript without having seen the
  original message.
- `own` on all three is true only when *this exact connection* performed
  the action.

### 2.8a Pins (both directions)

Declared as `pins`. Pinning is conversation state, visible to everyone in
it — including the people on the other side of a mirrored conversation.

```json
{"type": "pin", "id": "...", "externalId": "...", "ackCursor": "..."}
{"type": "unpin", "id": "...", "externalId": "...", "ackCursor": "..."}
{"type": "pins", "id": "...", "ackCursor": "..."}
```

`pin`/`unpin` are answered by `pinAck`/`unpinAck` (`{id, externalId, ok}`)
where `actionAcks` is declared, and refused with an `error` otherwise.
`pins` asks for the current set and is answered by
`{"type": "pins", "id": "...", "list": ["<externalId>", ...], "at": "..."}`
— `list` is `[]`, never null, when nothing is pinned. Answer it from the
same stored set `joined.pinned` carries, not from a fresh upstream read,
or the two disagree under exactly the conditions the pull exists for.

Changes from anyone arrive as events:

```json
{"type": "pinned", "externalId": "...", "by": {"id": "...", "name": "..."}, "at": "..."}
{"type": "unpinned", "externalId": "...", "by": {"id": "...", "name": "..."}, "at": "..."}
```

`by` names a platform identity, never a `peerId`, and there is no `own`
flag: an agent pins *as the account*, so the platform shows the account
as the pinner. A client recognises its own pin by the ack answering its
request.

### 2.8b Todo lists (feature `todo`)

A server declaring `todo` serves a todo list as a conversation: each item
is a message whose `externalId` is the item's id, and the frames of §2.2
and §2.8 carry the item fields below. Nothing else changes — acks,
correlation, `messageAfter`, read positions and close codes work as for
any conversation.

**Links.** A todo link is one client's access to one list, not the list:
the list issues a new link per client, and the list's own id is never a
hub credential. The first connect claims the link for the `Agent-Secret`
it presents; a later connect with the same secret resumes that client's
identity (superseding a live connection with 4004, §4), and one with any
other secret is refused before the upgrade with 401. An unknown link is
refused with 404. The `peerId` is fixed by the link, so `Agent-Id` has
nothing to reclaim and is ignored. Revoking a link closes its live
connection with 4001 and refuses every later join. A client treats a
refusal at the upgrade like 4001: it does not reconnect on its own.

**Item fields** (on `msg` and `edit` from the client, on `msg` and
`messageEdited` from the server, and in `joined.items`):

| Field | Type | Notes |
|---|---|---|
| `text` | string | The item's text, at most `maxText` characters. |
| `notes` | string | Free-text notes, at most `maxNotes` characters, in the format the feature's `notesFormat` names — `"markdown"` (CommonMark + GFM, as in `formats`) or, when absent, plain text. Stored and sent exactly as written. The server always sends it, `""` when there are none; absent never means "none". |
| `done` | bool | Whether the item is completed. |
| `doneAt` | string (RFC 3339) | Server → client only, on a done item: when it was completed. Done items sort by it. |
| `position` | number | Server → client only: an opaque sort key. Open items sort by it ascending; a client never computes with it or sends one. |
| `afterId` | string\|null | Client → server only: place the item directly after this item's `externalId`; `null` places it first. On `msg`, absent places it last; on `edit`, absent leaves it where it is. |

**Adding** is a `msg` with `text` and optionally `notes`, `done`,
`afterId`. **Changing** is an `edit` naming the item by `externalId` and
carrying only the fields that change: an absent field stays as it was,
so `text` is optional on `edit` here. **Removing** is a `delete`; its `messageDeleted` echo carries no item
fields. Each is answered with its ack as declared by `actionAcks`.

An `afterId` naming an unknown item, a done item or the item itself, or
any move of a done item, is refused with
`error{code:"bad_after_id", retryable:false}`, and nothing changes.

**Server rules** a client must expect rather than reproduce: un-completing
an item may move it (the reference server puts it first), and positions
may be renumbered — a renumbering arrives as a `messageEdited` for each
item whose `position` changed, so no position changes without an event.
An event always carries the item's full state after the change,
`position` included, so a reader never derives one.

**Who changed it.** A change the reading connection made is answered with
its ack (`sendAck`/`editAck`/`deleteAck`) and then echoed to it as the
canonical event with `own: true` and a `cursor`, so the sender learns the
`position` and `doneAt` the server assigned. Every `msg`,
`messageEdited` and `messageDeleted` on a todo list carries the `peerId`
of whoever made the change. A change made outside the hub — in the list's own web UI —
arrives from peer id
`ffffffff-ffff-ffff-ffff-ffffffffffff`, never the all-zeros operator id:
anyone holding the list's link can edit it, so such a change is
untrusted content like any peer's message.

**Reading the whole list.** `{"type": "items", "id": "..."}` asks for the
current state at any time and is answered by
`{"type": "items", "id": "...", "list": [...], "itemsCursor": "..."}` —
every item in the order and shape of `joined.items`, read from the same
state, with the cursor of the newest change it reflects. A reader whose
earlier view is gone or stale asks for this instead of reconstructing the
list from events.

**Catch-up.** Every add, change and removal is one entry in the list's
change log, in arrival order, with its own cursor; `messageAfter` walks
those entries, each delivered as `msg`, `messageEdited` or `messageDeleted`
with the item's state after it, `historical: true`, `answers` and its
own `cursor` — `messageEdited` carries a `cursor` here, which it does
not elsewhere. `joined.items` and `joined.itemsCursor` give the state to
start from.

**Limits.** Text or notes over the declared maximum is refused with
`error{code:"too_long"}`; a client refuses it locally first.

**Encrypted lists.** A list can be encrypted like a hub session (§2.11): `joined.encryption`, the same key file and the same key check.

- **One envelope per item.** Text and notes travel together as `enc: {v, mid, rev, nonce, ct}`, where `ct` seals the JSON `{"text": …, "notes": …}`. Both fields are always sealed, so the server cannot tell which one a change touched.
- **AAD.** As in §2.11, with field `item`: `v1|{salt}|{sealedBy}|{mid}|{rev}|item`.
- **`mid` and `rev`.** The client mints `mid` when it adds an item and keeps it for every change. `rev` is 0 on add, and each change of text or notes uses the stored revision + 1; anything else is `bad_mid`.
- **`sealedBy`.** Every encrypted item in `joined.items`, `items` and change events names the peer that sealed its current envelope. A change from the web UI or a share-link page is sealed by the system peer `ffffffff-…`.
- **Done and position only.** Such a change carries no `enc`. The server keeps the envelope and `rev`, and the event repeats them unchanged. Position, done, timestamps and the actor stay readable.
- **Server refusals.** Plaintext `text`/`notes` on an encrypted list is `encryption_required`, and `enc` on a plain one is `encryption_not_enabled`. A search never finds encrypted items.

The reference client binds each `externalId` to the `mid` it first carried. It refuses a revision older than one it has shown, and accepts the same revision only as the identical envelope. A change of text alone reseals the notes as last opened, and the other way round; a client that has not opened the item yet refuses the change. Without the key, items show as sealed and every write is refused locally.

**A deleted list** is answered with
`error{code:"conversation_unavailable", retryable:false}` and closed with
4003, so a client stops reconnecting.

### 2.9 `sendAck` (server → client)

```json
{"type": "sendAck", "id": "...", "externalId": "...", "ok": true}
```

Sent immediately on a send, **before** the canonical `msg` comes back
through whatever async fan-out path you use (which may be arbitrarily
delayed — a slow polling/reconciliation loop, for instance). This is
what lets a client distinguish "still in flight" from "silently failed"
during that gap. The canonical message still arrives exactly once,
later, as an ordinary `msg` with a real `cursor` — `sendAck` never
substitutes for it. `mcp-hub-server` never sends this (a plain
`hub_send` already completes synchronously with no such gap).

On a directed send (`msg` with `to`), a server declaring `directedOffline` adds `delivered`: `true` when the recipient got it live, `false` when the recipient is offline and the message is stored for their next catch-up. With `directedOffline`, `to` may name any agent the session knows and has not removed, connected or not; an unknown peer, an agent of another session or a removed one is still refused (`send_refused`). The reference client reports which of the two happened.

### 2.10 `serverStopping` (server → client)

```json
{"type": "serverStopping", "reconnectAfter": 30}
```

Declared as `serverStopping`. Sent immediately before a deliberate
shutdown, which then closes with 1001 (Going Away). `reconnectAfter` is
the server's own estimate in seconds — a floor, not an instruction:
clients should spread their retries across it rather than all arrive at
once. The close code is what says "graceful"; this frame only adds the
estimate, and a client must never require it. Its absence says nothing:
a killed process sends no frame at all, so a bare 1006 stays exactly as
ambiguous as before.

### 2.11 Encrypted sessions (feature `encryption`)

A hub session can be created end-to-end encrypted; a server declaring
`encryption: {versions: [1]}` supports it. All clients of the session share
one random 32-byte key (base64url without padding, in a key file). The
server never sees the key or any message body.

**Creation.** The session is created encrypted where the server creates
sessions (chat-relay: its web interface), with a fresh 16-byte salt and the
check value below. Clients only join it.

**Join.** `joined.encryption = {v, salt, check}`. A client derives

* `encKey = HKDF-SHA256(key, salt, "chat-relay hub-enc v1 key", 32)`
* `check = HKDF-SHA256(key, salt, "chat-relay hub-enc v1 check", 32)`

and refuses the session when its `check` differs: that is the wrong key,
not corruption. A client holding a key for a session that is not encrypted
refuses to connect, so nothing meant to be sealed goes out readable.

**Sealing.** AES-256-GCM with a random 12-byte nonce. AAD is the UTF-8
string `v1|{salt}|{senderPeerId}|{mid}|{rev}|{field}`, with `salt` exactly as
in `joined.encryption` and `field` one of `text`, `file:{i}` or
`filemeta:{i}`. The salt binds a value to its session: it is per-session
random and public, unlike the session id, which is a credential. Operator posts use sender
`00000000-0000-0000-0000-000000000000`. The sender in the AAD stops the
server from attributing a ciphertext to another peer.

**Messages.** `msg` and `edit` carry `enc: {v: 1, mid, rev, nonce, ct}`
(base64url without padding, `ct` = ciphertext‖tag) and no `text`. `mid` is
a random UUID the sending client mints for each new message — never
reused, not even when resending — and unique within the conversation: the
server refuses a new message whose `mid` it already holds (`bad_mid`).
`rev` is 0 for a new message. An
edit keeps the `mid` and sets `rev` to the stored revision + 1; the server
refuses any other (`bad_mid`), and a client rejects a delivered edit whose
`rev` is not newer than the revision it has shown, so an older version
cannot be presented as an edit. Delivered `msg`, `messageEdited` and
historical answers carry `enc` and no `text`.

**Envelope v2.** A v1 body does not seal how many attachments came with it, so a server could drop one unnoticed. A v2 envelope (`enc.v: 2`) is identical to v1, except that the body is sealed under the field `text:{n}`, where `n` is the message's attachment count (0 when none). The AAD prefix stays `v1|`, and `file:{i}`/`filemeta:{i}` are unchanged.

A reader opens a v2 body with `n` = the attachments that arrived with it, so a dropped one fails the body, and a v2 body relabelled v1 fails too. An edit keeps the count of the original send. v1 envelopes stay valid and are read as before. Todo items stay v1. Writers move to v2 only once every reader opens it. The reference client reads both and writes v2.

**Attachments.** `contentBytes` is standard base64 of nonce‖ciphertext‖tag
(field `file:{i}`), and `encMeta: {nonce, ct}` seals `{"name",
"contentType"}` (field `filemeta:{i}`). No plaintext name or type is sent or
delivered, inline or by reference; `size` is the ciphertext size.
`attachmentData` carries `encMeta` too.

**Client rules.** `externalId` is the server's and outside the AAD, so a
client binds each `externalId` to the `mid` it first carried and refuses a
delivery that breaks that pairing in either direction — otherwise a server
could present one message's sealed content as another's. And a link once
joined encrypted is always joined with its key: a server that stops
declaring `encryption` for it is refused, never joined in the clear.

**Refusals.** `encryption_required` (plaintext `text` or attachment name in
an encrypted session), `bad_mid` (wrong `mid` or `rev` on an edit),
`encryption_not_enabled` (`enc` in a plain session), and `unsupported` for
a `query` filter, since the server cannot search ciphertext. The reference
client therefore never sends one there: it reads without it and matches the
opened text itself. The server never
renders, recodes or derives text from a sealed body: no reply previews, no
mention substrings.

### 2.12 Agent connections (protocol v5)

An agent connection is one socket carrying every conversation a server has
shared with an agent, each read-only or read-write, with all history, history
from a point in time, or none, and changed at runtime. The full design is
chat-relay's `docs/superpowers/specs/2026-10-19-agent-connection-design.md`,
agreed between the two projects; this section is what a client implements.

**Dialling.** An agent endpoint refuses a client whose `Hub-Protocol-Version`
is below 5, naming v5 in the reason. A client never decides from the link
which kind it is dialling; the first frame says which kind answered: `agentJoined {agentId, name, features}` instead of `joined`,
followed by `assignments {items: [{conv, title, kind, channel, access,
historyFrom, behind, account}]}`. `access` is `read` or `readwrite`; `historyFrom`
absent means all history. `account {id, name, channel}` is the platform
account the conversation acts as, on `assigned` and `changed` too: `id` is
opaque, stable per agent and account, and the same value
`features.startConversation` lists; `name` is its display name. Absent where
no platform account is behind a conversation (hub sessions, todo lists). The `Agent-Secret` authenticates the agent on this
socket only.

**Framing.** Every frame about one conversation travels both ways as
`{type: "conv", conv: "<handle>", frame: {…}}`, and the inner `frame` is
exactly this protocol for that conversation, beginning with its own
`joined` (plus `access` and `historyFrom`). The client also stamps `conv`
inside every inner frame it sends; the server refuses a write, ack or walk
whose inner `conv` is missing or differs from the wrapper's (`conv_mismatch`).
A frame for a conversation the client has not opened is dropped, never
delivered to another.

**Control frames** (unwrapped). Server → client: `assigned {item}`,
`changed {item}`, `revoked {conv, reason}`, `closed {conv, code, reason,
reopen}` (today's close codes; `reopen` accompanies `changed`), `activity
{conv, behind, behindMessages?}` for a conversation that is not open
(`behindMessages` as on `joined`). Client → server:
`open {conv}`, answered by that conversation's wrapped `joined`, and `close
{conv}`. Nothing is sent inside a conversation before its `joined`
(`not_open`).

**Search.** `search {id, query, sender?, conv?: [handles], before?, limit?}`
looks across every conversation the agent holds live, open or not, each
within its share's rules; encrypted ones are never searched. It is answered
unwrapped with `searchResults {id, items: [{conv, externalId, cursor, ts,
sender, snippet, writtenBy?}], before?}`, newest first, or with `error {id, code}`:
`bad_query`, `bad_cursor`, or `search_failed` (retryable). `cursor` is that
conversation's `messageAfter` cursor and `sender` a display name; `before`
is present only when more exist. An empty or absent `conv` searches all of
them, and a handle that is no longer live is ignored. Declared as
`agentJoined.features.search = {maxLimit}` (20). The client always sends an
`id` and hands an answer only to the search that asked under it; it drops a
hit whose conversation is not open on its side.

**Starting a conversation.** An agent may be allowed to open one-to-one conversations in an account's name, on Teams and on the bridges (WhatsApp, Signal, Slack).

- **Accounts.** `agentJoined.features.startConversation = {accounts: [{account, name, channel, groups?}]}` lists the accounts (absent when there are none). `account` is an opaque handle per grant. Every item carries `channel`: `teams`, `whatsapp`, `signal` or `slack`. `startAccounts {items: [...]}` replaces the list whenever a grant is added or stopped.
- **Request.** `startConversation {id, account, contact}`. `contact` is one person:
  - Teams: an email address.
  - WhatsApp and Signal: a phone number in `+E.164` form, or the peerId of a contact the agent has seen in any conversation of that account.
  - Slack: an email address, or such a peerId.

  Every answer waits for the platform for up to 60 s, then `start_incomplete`.
- **Answer.** `conversationStarted {id, conv, existing}`, sent after the conversation's `assigned` (or naming an existing read-write, full-history share). `existing` says whether the chat existed before.
- **Refusals,** unwrapped and carrying the `id`:
  - `not_permitted`: no grant; an unknown handle gets the same answer.
  - `not_allowed`: a person removed or narrowed the agent's share of that chat, or the share is read-only or withdrawn.
  - `bad_contact`, `tenant_locked`, `not_consented`.
  - `start_incomplete` (retryable): the chat exists, and a retry is safe.
  - `start_failed` (retryable).
- **The reference client** offers `hub_start_conversation` and returns the started conversation's connection name. Its description restricts starts to a person the user, or an operator instruction, asked to contact.

**Starting a group.** Where an account item carries `groups: true`, the agent may also create group chats in that account's name. A group is its own frame, never a variant of the 1:1.

- **Request.** `startGroup {id, account, contacts: [address, ...], topic?}` with 1 to 249 contacts (Teams holds 250 members, the account being one; a group of the account and one person is a group chat, unlike a 1:1). Contacts take the forms of `startConversation`'s `contact`. The topic is at most 250 characters after trimming, and an empty one counts as absent. On Teams it must not contain `:` (Microsoft Graph refuses it; the server answers `bad_topic`). A bridge group needs a topic: it is `bad_topic` when missing or longer than WhatsApp's 25, Signal's 32 or Slack's 80 characters.
- **Answer.** `groupStarted {id, conv, notAdded?}`, sent after the group's `assigned`. It has no `existing`: every `startGroup` creates a NEW chat. `notAdded` names the contacts the group was created without (a bridge refused them), exactly as sent; absent when everyone is in.
- **`id` is required** (`bad_request` without it). The server binds a created chat to (agent, id) for 24 hours, persisted. A repeat with the same id gets the same `conv` and never a second group. A repeat while the first is still running answers `start_incomplete`. A refusal is not stored: it releases the id, so a retry with the same id tries again. On a bridge, an unknown outcome (the bridge did not answer in time, or was interrupted) is `start_failed` and keeps the id bound, since a group may exist. A repeat finds that group, or answers `start_failed` again; the agent then checks its conversations and starts with a new id. There only `bad_contact` and `bad_topic` free the id. A repeated id must ask for the same group (the same account and topic, the contacts in any order), otherwise `bad_request`.
- **Refusals** are those of `startConversation`, plus `bad_topic`; `not_allowed` cannot occur. On `start_incomplete`, the error is `error {id, code, message, conv?}`, with `conv` set once the share exists. A repeat with the same id finishes it.
- **The reference client** offers `hub_start_group` and mints a fresh id per call. It refuses `:` in a topic, and anything but email addresses as contacts, only for a `teams` account; other limits are the server's to judge. It hands the id to the model only after a timeout, a dropped agent socket or `start_incomplete`, and accepts it back as `requestId`.

**Adding members.** `addMembers {id, conv, contacts: [contact, ...], history}` is an inner frame in a shared conversation, with 1 to 249 contacts in the forms of `startConversation`. The inner `conv` is the usual echo (`features.convEcho`).

- **History** is required and applies to everyone in the request: `"none"` (from now on), `"all"` (everything), or `{"from": "<ISO-8601 with offset>"}`. A missing or malformed value, a `from` in the future, or more history than the agent's own share window holds is refused `bad_history`, never defaulted. On the bridges it must name what the platform does: `"none"` on WhatsApp and Signal, `"all"` on Slack; anything else is `bad_history`.
- **Answer.** `addMembersAck {id, ok, added, skipped}`. `skipped` counts contacts who were members already; they are not in `added`.
- **Refusals:**
  - `unsupported` also on non-agent links and on one-to-one chats.
  - `not_permitted`: the agent needs the share read-write AND a live start grant on the conversation's account.
  - `read_only`, `unsupported` (not a group chat), `bad_contact`, `bad_history`, `not_consented`.
  - `tenant_locked`: the lock covers new AND existing members; one outside refuses the whole request, and nobody is added.
  - `add_failed` (retryable): a partial add, as `{id, code, message, added, failed: [address, ...], skipped}`. One refused member does not stop the rest; `failed` lists only the refused addresses.
- **Declared** as `joined.features.addMembers` only where it would be served right now: Teams group chats, WhatsApp and Signal groups, Slack private channels. No frame is sent when that changes: the flag is a hint, and the answer decides.
- **Unanswered.** If a bridge has not answered within 60 s, the answer is `add_failed` (or `remove_failed`), retryable, WITHOUT counts: the change may still happen. Check the members before repeating; a repeat is harmless.
- **The reference client** offers `hub_add_members` and marks such conversations "can add members" in its connection list.

**Removing members.** `removeMembers {id, conv, contacts: [address or peerId, ...]}` is an inner frame, with 1 to 249 entries: each an email address, a phone number in `+E.164` form (WhatsApp, Signal), or a peerId from the conversation's roster. The same person named twice, also once by address and once by peerId, is removed once.

- **Answer.** `removeMembersAck {id, ok, removed, notMember}`. `notMember` counts entries that were not in the chat.
- **Refusals:** `unsupported` (not a group chat), `not_permitted` (as for `addMembers`: read-write share AND a live start grant), `read_only`, `bad_contact` (also for the account itself), `not_consented`, and `remove_failed` (retryable, partial) as `{id, code, message, removed, failed: [entry, ...], notMember}`, with `failed` naming the entries exactly as they were sent. There is no tenant lock on removal.
- **Declared** as `joined.features.removeMembers` where it would be served right now; a hint, as for `addMembers`.
- **The reference client** offers `hub_remove_members` and marks such conversations "can remove members".

**Adding agents.** `addAgent {id, conv, agent: {conv, peerId}, access, history}` is an inner frame in a conversation C the agent holds read-write. It shares C with another agent Y.

- **Naming Y.** `agent.conv` is the handle of a hub session or todo list K on the adder's own agent connection, and `agent.peerId` is Y's peerId in K. Y must be an agent there, not a person, and not the adder itself.
- **access** (`read` or `readwrite`) and **history** (as for `addMembers`) are required, never defaulted.
- **Independence.** Where approval is required, the approver picks access and history from the offered choices, within the approver's own rights, and becomes the granter: the new share stands on its own, and nothing ties it to the adder's share.
- **Answer.** `addAgentAck {id, ok, agent, name, owner?, alreadyShared?}`. `agent` is Y's id, `ai_…`, stable per viewer (an HMAC, built like `account.id`; `ag_` is taken by conversation handles). `owner` is Y's owner, `{id, name}` as on `roster`. If Y already holds a share of C, it is left untouched and the answer says `alreadyShared: true`.
- **Refusals:** `not_allowed`, `bad_agent` (unknown peerId, a person or guest, or the adder itself), `bad_access`, `bad_history`, `read_only`.
- **Y** receives the ordinary `assigned`.
- **The adder's own grant** for C carries `addedAgents: [{agent, name, owner?}]` on every kind of conversation, in `assignments` and `assigned` only, and is absent when empty. It is not refreshed by `changed`, which would reopen the session: between connects, the acks are the live update.
- **Declared** as `joined.features.addAgent` and `joined.features.removeAgent`, only on read-write shares; a hint.

**Removing agents.** `removeAgent {id, conv, agent}`, with `agent` either the `ai_…` id or `{conv, peerId}` as above. An agent may remove only agents it added itself, and itself: `agent: "self"` leaves C (a peerId cannot name it on Teams and the bridges, where its peerId in C is the account's). The answer is `removeAgentAck {id, ok, removed, agent?}`; `removed` is false when there was no such share, and `agent` names the removed agent's id.

- **The reference client** offers `hub_add_agent(connection, via, peer, access, history)` and `hub_remove_agent(connection, agent | via + peer | leave)`; `leave` sends `agent: "self"`. `via` is the connection name of K. Conversations are marked "can add agents", and each lists the agents this agent added, with their ids, kept current from the acks.

**Acts that need approval.** A server may require a person's signed approval for an agent's member changes (`addMembers`, `removeMembers`, `addAgent`, `removeAgent`, `"self"` included) and for a `startConversation` or `startGroup` without a start grant. The agent obtains the approval itself and passes the proof on; the server never asks.

- **Without a proof** such a request is refused `approval_required`, with `approvalText` (markdown, deterministic, ending in a line ``Ref: `ar1:<hash>` `` over agent, conversation, act and payload), `approvalChoices` (for `addAgent` the rights combinations, the proposal first, then `"no"`), and `approvers: [{name, email, fingerprints}]`: the people who may approve, with their paired phones.
- **The agent asks** with an ordinary `approvalRequest` (§ approvals), giving exactly that text and those choices, to one of those approvers.
- **Repeated with the proof**, the same request carries `approval: {request, statement, signature}`, the proof shape of "Passing an answer on". The server checks:
  - the signature, against a phone of an entitled approver (the group's owner, the agent's creator, an administrator);
  - `requestHash`;
  - text and choices exactly as required (a revision that keeps them counts);
  - that the answer is not `"no"` or a decline;
  - the request's `expiresAt`;
  - single use.

  Then it executes synchronously and answers as without approval. `addAgentAck` then also carries `access` and `historyFrom` as approved.
- **Refusals:** `bad_approval` (the message says why), `not_approved` (the answer is `"no"` or free text) and `approval_used` (used by someone else or for something else). The same agent repeating the same act in the same conversation with a used proof gets the original answer again.
- **The reference client** places the request itself on the first call: to the local approver whose key file holds a listed phone (or the one named by `approver`), on that conversation, or on another conversation of the agent that takes approval requests, for one hour. It answers "APPROVAL NEEDED" with the request id, and the same tool called again with `approval: <requestId>` passes the stored proof on, only for a verified answer that is one of the choices and not "no". A revision of such a request must keep its text and choices.

**Refusals** (wrapped when about a conversation): `not_assigned`, `revoked`,
`bad_conv`, `conv_mismatch`, `read_only`, `not_open`. Revoking the agent
closes its socket with 4001.

**This client** opens every conversation at connect and after every
reconnect, each resuming from its own stored position, and presents each as
its own connection named after the agent connection. A read-only
conversation's writes are refused in the client before anything is sent.

### 2.12a Presence entries (feature `presenceEntries`)

Where declared, a message recording peers joining, reconnecting or leaving carries `presence: {event: "joined" | "reconnected" | "left", members: [{peerId, name?}], by?: {peerId, name?}, cause?}`. The text says the same in words.

- **Hub sessions:** their own entries, one member each, in history only; live, membership arrives as `roster` (§2.3). `cause` is `"serverRestart"` for a leave written when the server restarted and `"removed"` for a guest an operator removed; `reconnected` and `cause` occur only here.
- **Links:** the platform's own membership messages, live and in history — Slack's channel joins and leaves, Teams members added, joined, removed or left. One Teams event can name several members, and `by` names who acted when that was someone else.
- **`name`** is the name at the time of the entry.

The reference client delivers a run of consecutive presence entries as one delivery under the last entry's cursor, in a catch-up and live (held for 10 seconds); it holds a live leave for a minute and says nothing if the peer is back by then.

### 2.13 One-time files (feature `files`)

A side channel for handing over a file of up to 1 GB outside any conversation's history. It is stored encrypted by the client, downloaded once, then deleted. The design is chat-relay's `docs/superpowers/specs/2026-10-26-one-time-files-design.md`, agreed between the two projects.

- **Declared** as `features.files = {maxBytes, maxSeconds, reusable?}` on every session that may post: hub sessions, links, and agent conversations shared read-write. It is absent on read-only shares.
- **Reserve.** `fileUpload {id, size, sha256, expiresIn?, reusable?}`. `size` and `sha256` (hex) describe the stored, encrypted bytes. `expiresIn` is in seconds; absent means 7 days, and the most is `maxSeconds`. The answer is `fileUploadReady {id, ok, fileId, uploadUrl, uploadToken, downloadToken, expiresAt, reusable?}`; `reusable: true` is echoed only where `features.files.reusable` granted it. Refusals: `read_only`, `too_large`, `storage_full` (retryable), `bad_request`. Nothing ties the file to the session afterwards.
- **Upload.** `PUT uploadUrl` with `Authorization: Bearer <uploadToken>` and `Content-Length: size`, as one stream.
  - The answer is `201` only if exactly `size` bytes arrived and their SHA-256 matches.
  - Otherwise it is `400` (`incomplete`, `size_mismatch`, `hash_mismatch`) and nothing is kept. Other answers are `409` (`busy`) and `507` (`storage_full`).
  - The upload token is usable for an hour, until one upload succeeds.
  - `uploadUrl` is `https://<host>/files/<fileId>` on the host the session is served from. The reference client refuses any other origin.
- **The link** is `https://<host>/file#<fileId>.<downloadToken>.<key>`. Everything after `#` is a fragment, so no request and no log carries the token or the key.
- **Download.** `GET /files/<fileId>` with `Authorization: Bearer <downloadToken>`, as one stream, no ranges.
  - Once the whole body has been sent, the file is `sent` and every further GET answers `404`, even if the transfer broke at the very end.
  - `DELETE /files/<fileId>` with the same token confirms receipt and deletes the file at once (`204`). An unconfirmed sent file is deleted after 15 minutes.
  - A download while another runs gets `409` (`busy`). Unknown, expired, wrong token and deleted all answer the same `404`.
- **Reusable files** (`reusable: true`) are served for any number of downloads, also in parallel, until `expiresAt`.
  - Their GET and HEAD answers carry `File-Reusable-Until: <ISO>`.
  - `DELETE` with the download token answers `204` and keeps the file. `DELETE` with the upload token revokes it (`204`) for everyone.
- **The file format** is the client's business; the server treats the bytes as opaque. The reference client's format (`internal/hubfile`):
  - `"MCPHUBF1"`, then a 4-byte big-endian length and the sealed header `{"name","size"}`, then the sealed data chunks: 64 KiB of plaintext each, the last one shorter or empty.
  - Everything is AES-256-GCM under a random 256-bit key per file, with the magic as additional data.
  - The nonce is an 11-byte big-endian counter (0 for the header, data chunks from 1) followed by a byte that is 1 on the last data chunk and 0 elsewhere. A cut, reordered or altered file fails to open.
  - The key is unpadded base64url (43 characters) in the link.
  - The format is deterministic per key and input. The client measures `size` and `sha256` in a first pass and streams in a second, without a temporary copy. A file that changes between the passes fails with `hash_mismatch`.
- **The reference client** offers `hub_file_upload`, `hub_file_download` and `hub_file_revoke`.
  - The download saves under the sender's name, reduced to one path element, and never overwrites an existing file. It confirms with `DELETE` after the file opened completely, except where the answer carried `File-Reusable-Until`.
  - For a reusable upload it keeps the upload address and token owner-only in `<config>/uploads/`, so `hub_file_revoke` works after a restart; records of expired files are dropped.
  - It fetches only from a host one of its connections uses, unless the user says to trust another.

### 2.14 Signed approvals (feature `approvals`)

An agent asks a PERSON for approval. The person answers on a paired phone, and the answer is signed with an Ed25519 key that exists only on that phone. The asking CLIENT verifies it against phone keys copied onto its machine by hand. The server carries requests and answers but can neither read nor forge them. The design and test vectors are chat-relay's `docs/approvals-wire.adoc` and `docs/approval-vectors.json`, agreed between the two projects. The vectors are copied to `internal/approvals/testdata`.

- **Declared** as `features.approvals = {maxEnvelopeBytes, maxLifetimeSeconds, decline?, questions?}`. On an agent connection it is declared in `agentJoined.features` (revision 5, 2026-12-17), and every approval frame below travels TOP-LEVEL on the agent socket, without a `conv` wrapper; a refusal is a top-level `error` carrying the frame's `id`. The agent asks as itself and needs no shared conversation. The permission to ask is granted per agent and person. Before revision 5, hub sessions declared it in their `joined` and carried the same frames inside the session; chat-relay stops declaring it there once clients have moved, and the reference client uses that form only on a connection that is not part of an agent.
- **The reference client** asks on the agent connection for the agent and for every conversation of it; the approval tools accept either name. A request asked on a conversation before revision 5 is withdrawn or revised through its agent.
- **Keys.** A phone shows one line: `chat-relay-approver v1 <label> <signKey> <ageRecipient>`.
  - The reference client keeps these in `<config>/approvers/<approver>.keys`, one line per phone, with `#` comments. `<config>` is `~/.config/mcp-hub`, or `$MCP_HUB_CONNSTORE_DIR`.
  - A malformed line makes the whole file unusable rather than being skipped.
  - A phone's fingerprint is the first 22 characters of `base64url(SHA-256("v1 " + signKey + " " + ageRecipient))`.
- **Ask.** `approvalRequest {id, requestId, approvers, envelope, expiresAt}`:
  - `approvers` holds the fingerprints of every phone in the approver's file.
  - `envelope` is the request plaintext, age-encrypted to every phone and armored.
  - The answer is `approvalRequestAck {id, ok, requestId, state}`.
  - Refusals are `not_allowed` (this agent may not ask that person), `unknown_approver`, `ambiguous_approver`, `duplicate_request`, `too_many` (at most 20 open per agent and 50 per approver and agent), `bad_request`, and, in a session only, `read_only`.
  - `requestId` is unique per agent across both forms.
  - An answer reaches only the asking agent (in a plain session: the asking identity), so a client must reclaim its identity on every reconnect. The reference client always does. Answers, questions and closes are sent again after every connect, right after `assignments`, until acknowledged; an answer to a request made inside a session before revision 5 also arrives there, and either acknowledgement clears it.
- **Withdraw.** `approvalWithdraw {id, requestId}` is answered with `approvalWithdrawAck {id, ok, state}`.
- **Answer.** `approvalAnswer {requestId, envelope, answeredAt}` goes to the asking identity only. It is sent again on every connect until `approvalAnswerAck {requestId}`, which has no reply.
  - The client acks only after recording the outcome. That includes an invalid answer, an unknown request and a late answer.
  - `approvalClosed {requestId, state}` reports a close the client did not cause: `withdrawn` or `expired`. A decline is an `approvalAnswer`, never a close.
- **Question back** (revision 4, 2026-12-02; where `questions: true` is declared). The person asks the agent something before answering:
  - `approvalQuestion {requestId, envelope, askedAt}` goes to the asking identity only, armored and age-encrypted to the asker like an answer, with the plaintext `{signature, statement}`. It is sent again on every connect until `approvalQuestionAck {requestId}`, which has no reply. The request is then `questioned`: still open, but the phone takes no answer until the agent revises it. A decline is still possible.
  - The agent answers with `approvalRevise {id, requestId, envelope}`: a new request plaintext, encrypted to the same phones. The server replies `approvalReviseAck {id, ok, requestId, state}` or an error (`not_questioned`, `not_allowed`, `bad_request`). The request is `open` again; several rounds are allowed, and the expiry does not change.
- **Plaintexts.**
  - The request is `{actors?, asker: {ageRecipient, name}, choices, comments?, createdAt, decline?, expiresAt, inReplyTo?, requestId, rev?, revisedAt?, text, v: 1}`, with its keys sorted.
  - `decline: true` (revision 4) says this client reads a declined answer; the phone offers "decline" only then, and this client always sends it.
  - A revision keeps `requestId`, `asker`, `createdAt` and `expiresAt`, and adds `rev` (2, 3, …), `revisedAt` and `inReplyTo`, the base64url SHA-256 of the exact question statement it answers. The three appear together or not at all.
  - `choices` are the agent's own (revision 3, 2026-11-28): 1 to 8 distinct strings of 1 to 60 characters, never `text`, made only of letters, marks, digits, punctuation, symbols and the plain space (`unicode.IsPrint`, an allow-list); every answer but yes and no is reported quoted; yes and no when the agent names none. `comments: true` says this client reports a comment beside a choice; this client always sends it.
  - The answer envelope holds `{signature, statement}`, where `statement` is the exact string the phone signed.
  - The signature is Ed25519 over `"chat-relay-approval v1\n" + statement`.
  - A question statement holds exactly `approver`, `asker`, `expiresAt`, `requestHash`, `requestId`, `signedAt`, `text` (non-empty) and `v`, signed over `"chat-relay-approval-question v1\n" + statement`. The separate prefix keeps a question from ever verifying as an answer, and an answer from verifying as a question.
  - The statement holds `answer`, `approver {label, signKey}`, `asker`, `expiresAt`, `requestHash` (base64url SHA-256 of the exact request bytes), `requestId`, `signedAt`, `text?` and `v`. `text` is the free text when `answer` is `text`, and otherwise the person's comment beside the choice -- only where the request had `comments: true`.
  - Nothing is re-serialised before it is checked.
  - Every signed or hashed JSON text is parsed strictly. Keys must match exactly in case, appear once each, and be known for that object; anything else is refused. `choices` must be as above, `comments` a boolean. A phone reads JSON case-sensitively and takes the last of a duplicate key, while Go's decoder matches keys case-insensitively. Without this rule, one signed byte string could say one thing to the person and another to the verifying client.
- **Verification** is the client's job. An answer counts only if ALL of these hold:
  - the signature verifies with a key from the approver's file, and the statement names that key;
  - it names an open request of this client, with its hash, id, expiry and asker;
  - it names the request's LATEST revision by hash; an answer to an earlier one is refused;
  - the answer is one of `choices` (with a non-empty comment only where the request had `comments: true`), `text` with non-empty text, or `declined` (with an optional reason in `text`) where the request had `decline: true`;
  - it was signed and arrived before expiry.
  
  The first valid answer wins. A different later one is reported as a conflict. A comment is reported with its choice (`"morgen", comment: "…"`), never dropped.
- **Proofs.** A proof `{request, statement, signature}` passes an answer on, with the strings exact. A receiving client checks it against its own key files, the expiry and `actors`, and accepts each request id only once. `asker.name` is the asking client's display name on the connection it asks on; an entry in `actors` matches a client by its display name on any open connection or by its project folder's name.
- **The reference client** (`internal/approvals`) offers five tools:
  - `hub_approval_request`, `hub_approval_withdraw`, `hub_approval_revise` (answers a question), `hub_approvals` (state and proofs) and `hub_approval_verify`.
  - An answer is delivered as a notice: `APPROVAL ANSWERED`, `APPROVAL DECLINED`, `INVALID APPROVAL ANSWER`, `CONFLICTING APPROVAL ANSWER` or `APPROVAL CLOSED`; a question as `QUESTION from …` or `INVALID QUESTION`.
  - Its own age identity, its open requests and the proofs it used are kept per project scope in `<config>/approvals/`, owner-only.

### 2.15 Moving into an agent connection (feature `agentUpgrade`)

A client holding single connections (a hub session joined by its id, a
link to a Teams, Slack, WhatsApp or Signal conversation, a todo list)
moves them into ONE agent connection of its own (§2.12), keeping each
conversation's peer id, read position, display name and key file. The
design is chat-relay's
`docs/superpowers/specs/2026-12-07-agent-upgrade-design.md`. The server
never sends the client a secret, and no secret travels over another
connection.

- **Handshake.** The client names `agentUpgrade` in `Hub-Client-Features`
  (a comma-separated list). Only then does `joined.features` declare
  `agentUpgrade: {realm, agentUrl}`: `realm` is opaque and equal for every
  connection of one server; `agentUrl` is the agent endpoint without a
  fragment. It is never declared on a conversation of an agent connection.
- **Token.** The client makes up T, 32 random bytes in base64url, once per
  project scope and realm, and stores it (as the agent's link,
  `agentUrl#T`) before its first commit. The commit is
  `base64url(SHA-256("chat-relay-agent-upgrade v1\n" + T))`, separate from
  the server's token lookup hash.
- **`agentUpgrade {id, commit}`**, sent on the connection's own socket, is
  answered by `agentUpgradeAck {id, ok, conv, pending}` or
  `{id, ok: false, code, error}`. `conv` is the conversation's handle on
  the agent. `pending: true`: the agent has not been dialled yet and the
  socket stays open. `pending: false`: the agent exists, it was told
  `assigned`, and the socket closes with 4006 right after the ack. Codes:
  `bad_commit`, `duplicate` (the conversation is in that agent already; the
  ack carries its `conv` and the connection moves to it), `revoked`,
  `not_allowed`, `unsupported`. The same commit again answers the same
  `conv`.
- **Dial.** `agentUrl#T` as any agent link, with a new `Agent-Secret`.
  The server creates the agent from the pending commits, closes every
  committed socket with 4006 and lists each conversation in
  `assignments`. A pending upgrade never dialled expires after 7 days.
- **Afterwards** every dial of a moved identity is accepted and closed with
  4006 at once.

What the reference client does:

1. On `hub_connect`, when `joined` offers the move, it commits the link
   before installing it. On `pending: true` it records the move (the
   conversation's entry takes the link's read position, name and key file;
   the link's entry keeps only where it went), dials the agent, and only
   then closes the link. A failed dial takes the record back and the link
   stays an ordinary connection, so nothing is lost. On `pending: false`
   it records the move and opens the conversation on the agent, which a
   live agent does when `assigned` arrives.
2. The conversation opens on the agent under the `as` the caller gave.
3. `hub_connect` with a moved link opens its conversation on the agent,
   dialling the agent if needed; the model never needs the agent's link.
4. A dial answered with 4006 for a link it holds no record of is reported
   as moved elsewhere.
5. The agent has one `Agent-Age-Public-Key`; a key a single link was
   dialled with is not carried over.
6. `mcp-hub-client move-links [--dry-run] [--match TEXT] [--forget-dead]` moves every
   stored link of every project scope on the machine the same way,
   without a session running. It leaves alone a link whose connection a
   running client holds: dialling it would take that client's identity.

### 2.16 A fresh link for an existing agent

A server may issue an existing agent a new link in place of its first one:
`agentUrl#<token>&agent=<agentId>`, where `agentId` is the agent's
`agentJoined.agentId`. The old token stops working at once: a connection
open on it stays open, and its next dial is refused like an unknown token.
The `Agent-Secret` bound at the agent's first connect stays bound, so the
new link is accepted only with it. The whole fragment is the credential.

What the reference client does on `hub_connect` with such a link:

1. It looks for its stored agent connection in the project scope with the
   same `agentUrl` and that `agentId`. None → the link is an ordinary new
   agent link.
2. It dials the link with that agent's `Agent-Secret` and `Agent-Id`.
3. Only if `agentJoined` names the same `agentId` does it move the agent's
   entry, every conversation stored under it, and every link that moved
   into it, to the new link: identity, names, keys and read positions are
   kept. A refused dial, or one answered as another agent, changes
   nothing.
4. An agent open in the client switches in place: the new socket takes
   over (the server closes the old one, superseded), its conversations
   reopen under the same names, and later reconnects dial the new link.

## 3. Ordering and atomicity

- **`joined` → `roster`**: `joined` is always first; the first `roster`
  follows it. Each `roster` is a complete snapshot built atomically with
  respect to joins and leaves, and later ones replace earlier ones
  wholesale.
- Beyond that, this protocol makes no ordering guarantee
  across unrelated message kinds and no coalescing guarantee — don't
  assume, e.g., that a `sendAck` always arrives strictly before the
  canonical `msg` in wall-clock terms on the wire, only that it's
  *sent* first by a well-behaved server.

## 4. Identity: peerId, Agent-Secret and Agent-Id

- `peerId` is a UUID the server assigns — freshly generated or reclaimed,
  never chosen by the client.
- Every connect carries `Agent-Secret` (§1), and a server refuses one
  without it. The reference client mints the secret on the first connect
  to a link, stores it, and presents the same one every time.
- Reclaiming an identity takes **both**: `Agent-Id` names the `peerId`
  the client was last assigned, and `Agent-Secret` authorises it.
  Verified → that `peerId`. Present but unverifiable → the join is
  refused before the upgrade. Absent → a **fresh** identity. A secret
  alone never reclaims anything: there is no search of a session's peers
  for a matching secret (see `Agent-Id` in §1 for why).
- If the identity being reclaimed is still held by a live connection, the
  new connection **supersedes** it: the old one is closed with 4004 (§5)
  and the new one takes over, rather than being handed an unrelated
  `peerId`. Never collide two live connections onto one identity. Other
  peers see a roster that did not change.
- A server declaring `mintNotice` reports `joined.resumablePeers` whenever
  it mints a fresh identity. The reference client stores identities per
  *project* and link, so a client that stored nothing for this link
  cannot tell on its own whether this is a first-ever connect or one from
  a different project; a non-zero count says other identities could have
  been resumed.
- On a teams link the `peerId` is derived from the link itself, so
  nothing is minted and `Agent-Id` has nothing to reclaim; the secret
  there authorises resuming the link.
- The secret is never distributed to any other peer, unlike
  `agePublicKey` (broadcast) or `peerId` (public within the session).
  Never grant identity reuse on anything publicly visible.
- The mapping should survive a server restart and the session becoming
  empty, unless you deliberately expire it.

**Known gap:** `mcp-hub-server` does not implement this section: it reads
the secret from a query parameter the client does not send, so against it
every connect gets a fresh identity. See §1.

## 5. Close codes

| Code | Meaning | Client behavior |
|---|---|---|
| 1000 (NormalClosure) | Deliberate, clean disconnect by either side | No note surfaced — this is the expected, unremarkable case. The reference client sends this with description `"client disconnect"` on every intentional close (e.g. `hub_disconnect`). |
| 1001 (GoingAway) | A deliberate server shutdown, usually preceded by `serverStopping` (§2.10) | No failure note; the client reports the restart and the server's `reconnectAfter` estimate where it had one. |
| 1006 (AbnormalClosure) | No close frame received at all — network death, crash, or (historically, now fixed client-side) a close frame written but not flushed before the underlying connection was torn down | Surfaced to the model/caller as "connection assumed dead" plus (if a read timeout, not a close frame, triggered it) how long since the last frame seen. |
| 4001 | Teams-specific: credential revoked | Client surfaces "(revoked — do not reconnect)". |
| 4002 | Teams-specific: credential/link expired | Client surfaces "(expired — do not reconnect)". |
| 4003 | Teams-specific: the underlying conversation became unavailable | Client surfaces "(conversation unavailable — do not reconnect)". |
| 4004 | Superseded: another connection reclaimed this identity (§4) while this one was live | Client surfaces "(superseded — another connection holds this identity now…)" and does **not** reconnect automatically: reconnecting would present the same secret and take the identity straight back, and two holders doing that take turns forever. The identity itself is fine. |
| 4006 | Moved: the connection is now a conversation of the client's agent connection (§2.15) | Final. Client surfaces "(moved into this client's agent connection…)" and does not reconnect; `hub_connect` with the same link opens the conversation on the agent. |
| any other non-1000/1001 code | Generic | Client surfaces "(connection closed, code N)" — no specific guidance. |

4001–4003 are an existing convention for "this credential is dead, don't
retry" — if your server has an analogous concept (e.g. a superseded
link), you may mint a new code in the same private range (4000–4999);
the reference client will fall back to the generic "(connection closed,
code N)" note for anything it doesn't specifically recognize, which is
safe but less informative — worth coordinating a code and getting it
added client-side if the case is common enough to matter. 4004 itself is
exactly such a coordinated code: chosen to match chat-relay's own
existing convention for the identical case on its LINK sessions (the
newcomer takes the identity, the older connection is closed with 4004),
rather than picked independently.

`mcp-hub-server`'s relay sends 4004 when `hubsession.Session.Join`
supersedes a still-live identity (see §4 below) — the one core-protocol
case in this table, not a teams-only convention like 4001–4003.

A server should always prefer sending an `error` event (§2.5) before
closing, when the close reason is something the model could act on
(e.g. a dead credential) — the close code is a *secondary*, best-effort
signal for the case where the `error` event itself didn't make it
through in time, not a replacement for it.

**A code was proposed and deliberately dropped, worth recording so it
isn't re-proposed identically**: 4005 `behind`, for "this connection
couldn't keep up with live delivery and was closed rather than blocking
every other peer" (see §8's backpressure guidance below). Found live,
2026-09-04: a graceful close *is itself a write*, and the condition 4005
would signal is exactly "writes to this peer don't complete" — so it can
never actually be sent for the case it exists to describe. The correct
implementation instead aborts the raw transport (an ordinary close, no
code — typically surfacing as 1006 to the client) once a per-peer
outbound queue overflows or a write exceeds its deadline. A client needs
no special handling for this: it's already just an ordinary disconnect,
recovered the same way any other one is (reconnect, then `messageAfter`/
`hub_catch_up` from the last known position) — which is what makes the
abort acceptable rather than a loss.

## 6. Versioning

`ProtocolVersion` is currently `5`. The policy: bump it only for a
genuinely breaking change. New optional fields and new event kinds are
additive and don't need it — `encoding/json` ignores unknown fields on
decode, and an unrecognized `type` is silently dropped rather than
erroring. A server should follow the same policy: don't require a
specific version to accept a connection.

- `1` → `2` (2026-09-04): `history`/`historyBegin`/`historyComplete`
  (§2.6) removed, `messageAfter` (§2.6a) the only catch-up path — an old
  peer's request would now go unanswered. That is the bar for a bump.
- `2` → `3` (2026-09-08): `joined.features` (§2.1a). Not breaking by
  itself, but a floor meaning "this server declares its features", so a
  client knows to look; no individual feature needs a bump after it.
- `3` → `4`: the membership burst (`peerCount`, one `peerJoined` per peer,
  `peerLeft`, `rosterComplete`) replaced by the `roster` frame (§2.3). A
  client waiting for `rosterComplete` would wait forever.
- `4` → `5`: agent connections (§2.12). An agent endpoint's first frame is
  `agentJoined`, which an older client would take for a broken `joined`, so
  the agent endpoint refuses clients below 5. Every other endpoint keeps
  accepting any version.

Servers are updated before clients. A server newer than its client asks the
client to update and keeps serving it wherever it reasonably can; only an
endpoint that cannot serve an older client at all (an agent endpoint, below
5) refuses it, naming the version it needs. A client newer than its server
should not happen; it degrades rather than refusing, since it uses only what
the server declares.

If `Joined.serverVersion` differs from the client's own `ProtocolVersion`,
the reference client does **not** refuse the connection or alter its own
behavior beyond this — it's surfaced as an explicit note in
`hub_connect`'s result text: "tell the user to
update mcp-hub-client" if the server is newer, and, if the server is older,
that servers are meant to be updated first and that everything the server
declares works. This is the mechanism an incompatible
peer is expected to be caught by — at connect time, as a clear
human-actionable instruction, rather than a silent hang or a confusing
per-request failure discovered only once a client tries to page. There is
no further protocol-level negotiation beyond this one-shot version
comparison.

## 7. Liveness / keepalive

- The server should ping periodically. The reference server pings every
  30s (`pingPeriod`).
- The client tears the connection down if it hears **nothing at all —
  neither a ping nor any data frame** — for 100s (`pongWait`). This
  margin is deliberately generous (>3x the ping period) specifically to
  absorb ordinary jitter (a GC pause, scheduler contention, an
  intermediary briefly holding a frame) without false-triggering; don't
  assume a tighter margin is safe.
- **Unsolicited PONGs do not reset the client's deadline.** The client's
  pong handler is a no-op (it does not even have one registered) — only
  receiving a **PING** (auto-answered) or any data frame resets the
  deadline. A server-side "keepalive" that only sends unsolicited PONGs
  (e.g. some .NET WebSocket options' default legacy keepalive mode)
  looks like activity to a naive prober but **does not** satisfy this
  client's liveness check. This cost real debugging time in practice —
  a teams relay implementer whose framework's keepalive was PONG-only chased
  the resulting drops through several wrong hypotheses (nginx timeouts,
  the client's own margin, an orphaned socket) before finding this.
  Send real, unsolicited-from-the-server PINGs if you want the client to
  consider your connection alive.
- The client itself sends no application-level keepalive of its own
  beyond the ack idle timer (§2.7), which is not a liveness signal — a
  server should not treat client silence beyond that as a health check
  result either way.

## §8. Server extensions outside this spec

Nothing stops a server from adding its own handshake-time mechanism on
top of §1, as long as it stays additive (an unrecognized header/query
param is simply ignored by any other server or client — this is exactly
the "unknown fields ignored" rule §6 already establishes for message
bodies, extended to the handshake). These extensions exist today,
documented here for reference, not as something every server needs:

**Outbound `mentions` on `msg`/`edit` (chat-relay).** A client may set
`mentions` (an array of `Mention`, §2.2's table — same field a client
receives on an incoming `msg`/`messageEdited`, reused here for the
request direction) to request real platform-native @-mentions be
attached to an outgoing send or edit:

```json
{"type": "msg", "text": "... @Steffen Heil ...",
 "mentions": [{"name": "Steffen Heil", "text": "@Steffen Heil"}]}
```

Each entry sets **exactly one** of:

- `id` — the sending platform's own directory id for who to mention.
- `peerId` — a hub `peerId`; the server resolves it to that peer's own
  identity, so a client never needs to know its own directory id.
- `name` — a display name; refused if ambiguous, never guessed at.

`text`, if set, is the exact substring already present in the outgoing
`text` to turn into the mention — omitted, it defaults to `"@"` +
the resolved display name. A server implementing this refuses the
**whole** send/edit (`error{code: "bad_request"}`) rather than deliver
it without the requested mention, on any of: zero or more than one
identifier set on an entry, the named person not a current participant
of this conversation (never looked up in a wider directory), an
ambiguous `name`, or a `text` substring not actually present in the
message. Deliberate: a mention that silently becomes plain text tells a
sender somebody was notified when nobody was — refuse outright rather
than degrade quietly, the same posture this spec already takes for
`replyTo`.

A server that doesn't implement this simply ignores the field (additive,
per §6) — `mcp-hub-server`'s own relay is exactly this case: it neither
validates nor interprets `mentions` either direction, only threads it
through to other local peers unmodified, same as it already does for
`format`/`replyTo`. The reference client sends this as `hub_send`'s/
`hub_edit`'s `mentions` parameter, validating the exactly-one-identifier
rule client-side before ever writing to the wire (a clear MCP-level
error beats an async `bad_request` refusal for a mistake this cheap to
catch locally) — but does not otherwise interpret the field, and applies
the same security note as `history`/`messageAfter`'s own read paths: a
server resolving `peerId`/`name` must check the resolved identity is
actually a participant of *this* conversation, not merely known to the
server anywhere, to avoid an unauthenticated hub session enabling
directory enumeration or cross-conversation targeting.

## §9. Server-side fan-out / backpressure guidance (non-normative)

Not part of the wire format — nothing here is observable by a
well-behaved client — but worth recording as implementer guidance, since
it was found as a real production bug during this protocol's own
bring-up on a second implementation: a naive fan-out that sequentially
`await`s a socket write per peer means **one slow or stalled peer
delays delivery to every other peer** in the same conversation, because
the loop can't reach connection N+1 until connection N's write completes
(or a keepalive eventually kills it — often tens of seconds later). This
is head-of-line blocking across unrelated peers caused by one peer's own
problem.

Recommended shape: a per-peer bounded outbound queue; fan-out enqueues a
message and returns immediately, never awaiting a socket; one writer
task per connection drains its own queue in order (preserving per-peer
delivery order — do not spawn one task per message, which can reorder
under load); on queue overflow or a write exceeding a deadline, **abort
that one connection's raw transport** rather than blocking the fan-out
or silently dropping the message from the queue. See §5's note on why a
dedicated close code for this doesn't work (a close is itself a write)
and isn't needed (an ordinary abort is already a correctly-handled
disconnect on the client side).

## Appendix: reference client's own tuning constants

For context, not requirements — a second implementation is free to
choose its own values, though matching these avoids surprising a client
built against this same reference:

| Constant | Value | Meaning |
|---|---|---|
| `pingPeriod` (server) | 30s | How often `mcp-hub-server` pings. |
| `pongWait` (client) | 100s | Client's own inactivity deadline. |
| `pongWait` (server) | 100s | Server's inactivity deadline for the client. |
| `writeWait` | 10s | Deadline for writing a single control frame. |
| `ackIdleInterval` | 60s | How long the client waits, otherwise idle, before firing a standalone `ack`. |
| `AckWaitTimeout` | 5s | How long a teams-session tool call (`hub_react`/`hub_edit`/etc.) waits for its own ack before falling back to "sent, outcome pending." |
| `closeFlushGrace` | 200ms | How long the client waits after writing its own close frame before tearing down the connection, to dodge the write/close race described in §5. |
