package wire

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var idPattern = regexp.MustCompile(
	`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`,
)

// IsValidID reports whether s is a well-formed sessionId/peerId (a standard
// UUID string). Both the server and the client must validate any id read off
// the wire before trusting it — a peerId in particular is fully
// server-controlled from the client's point of view, and is used both in
// filesystem paths (the wait socket) and rendered directly to the model, so
// an unvalidated value is a path-traversal and prompt-injection vector.
func IsValidID(s string) bool {
	return idPattern.MatchString(s)
}

type Type string

const (
	TypeJoined           Type = "joined"
	TypeError            Type = "error"
	TypeMsg              Type = "msg"
	TypeRoster           Type = "roster"
	TypeSendAck          Type = "sendAck"
	TypeReactionChanged  Type = "reactionChanged"
	TypeMessageEdited    Type = "messageEdited"
	TypeReaction         Type = "reaction"
	TypeEdit             Type = "edit"
	TypeReactionAck      Type = "reactionAck"
	TypeEditAck          Type = "editAck"
	TypeDelete           Type = "delete"
	TypeDeleteAck        Type = "deleteAck"
	TypeMessageDeleted   Type = "messageDeleted"
	TypeAck              Type = "ack"
	TypeAttachment       Type = "attachment"
	TypeAttachmentData   Type = "attachmentData"
	TypeMessageAfter     Type = "messageAfter"
	TypeMessageBefore    Type = "messageBefore"
	TypePinned           Type = "pinned"
	TypeUnpinned         Type = "unpinned"
	TypePin              Type = "pin"
	TypeUnpin            Type = "unpin"
	TypePinAck           Type = "pinAck"
	TypeUnpinAck         Type = "unpinAck"
	TypePins             Type = "pins"
	TypeNoMoreMessages   Type = "noMoreMessages"
	TypeServerStopping   Type = "serverStopping"
	TypeItems            Type = "items"
	TypeAddMembers       Type = "addMembers"
	TypeAddMembersAck    Type = "addMembersAck"
	TypeRemoveMembers    Type = "removeMembers"
	TypeRemoveMembersAck Type = "removeMembersAck"
	TypeAddAgent         Type = "addAgent"
	TypeAddAgentAck      Type = "addAgentAck"
	TypeRemoveAgent      Type = "removeAgent"
	TypeRemoveAgentAck   Type = "removeAgentAck"
	TypeFileUpload       Type = "fileUpload"
	TypeFileUploadReady  Type = "fileUploadReady"

	TypeApprovalRequest     Type = "approvalRequest"
	TypeApprovalRequestAck  Type = "approvalRequestAck"
	TypeApprovalWithdraw    Type = "approvalWithdraw"
	TypeApprovalWithdrawAck Type = "approvalWithdrawAck"
	TypeApprovalAnswer      Type = "approvalAnswer"
	TypeApprovalAnswerAck   Type = "approvalAnswerAck"
	TypeApprovalClosed      Type = "approvalClosed"
	TypeApprovalQuestion    Type = "approvalQuestion"
	TypeApprovalQuestionAck Type = "approvalQuestionAck"
	TypeApprovalRevise      Type = "approvalRevise"
	TypeApprovalReviseAck   Type = "approvalReviseAck"
)

// ProtocolVersion identifies the wire protocol's schema. Bump it only for a
// genuinely breaking change — additive changes (new optional fields, new
// event kinds) don't need it, since both the server and hubconn already
// tolerate those: unknown JSON fields are silently ignored by
// encoding/json, and decodeEvent's default case silently drops any message
// with an unrecognized "type". A client that doesn't send a version at all
// (e.g. the "?v=" query param is absent) is treated as version 1 — that is
// the deliberate, permanent backward-compatible baseline, not a fallback
// that will later change meaning.
//
// Bumped to 2 on 2026-09-04 when History/HistoryBegin/HistoryComplete were
// removed in favor of MessageAfter: a client that only knows how to
// request `history` can no longer be served (there is nothing left to
// answer it), and a server that only knows how to answer `history` can no
// longer serve a client that only knows `messageAfter` (no forward-paging
// fallback remains either). That's the genuinely-breaking case this
// mismatch exists to catch — a version-mismatch peer gets a clear
// "tell the user to update" note at connect time (see handleConnect's and
// handleTeamsRelayConnect's versionNote) rather than a silent hang or a
// confusing "server doesn't understand this request" failure the first
// time it tries to page.
//
// Bumped to 3 on 2026-09-08 for Joined.Features — not a breaking wire
// change by itself (an older client already ignores an unknown field),
// but the project owner's own call, live with chat-relay's author: a
// client has to know to LOOK for Features before declaring one does any
// good, so the version bump itself is what tells a client "check for
// this mechanism" — 3 is a floor meaning "this server declares its
// features," after which an individual additive feature needs no
// further bump.
//
// 5 is agent connections (agent.go): an agent endpoint refuses a client
// below it, since an older client would read its first frame as a broken
// "joined".
const ProtocolVersion = 5

type envelope struct {
	Type Type `json:"type,case:strict"`
}

// DecodeType reads just the "type" field from a wire message.
func DecodeType(raw []byte) (Type, error) {
	var e envelope
	if err := json.Unmarshal(raw, &e); err != nil {
		return "", err
	}
	return e.Type, nil
}

type Joined struct {
	Type   Type   `json:"type,case:strict"`
	PeerID string `json:"peerId,case:strict"`
	// ServerVersion is this server's ProtocolVersion, so the client can tell
	// if it's behind and surface that to the model.
	ServerVersion int `json:"serverVersion,case:strict"`
	// Name echoes back this peer's own display name after sanitization, so
	// the client can tell if anything was stripped/truncated from what it
	// requested. Empty if none was supplied.
	Name string `json:"name,omitempty,case:strict"`
	// AgePublicKey echoes back this peer's own age public key. Always
	// exactly what was supplied (already format-validated pre-upgrade) or
	// empty if none was supplied.
	AgePublicKey string `json:"agePublicKey,omitempty,case:strict"`

	// The fields below are for a teams session (e.g. one reached via
	// teams_relay_connect) backed by a channel with real history and
	// send-permission policy — mcp-hub-server never sets any of them, since
	// none apply to an ordinary hub session.
	//
	// LatestCursor/HistoryAfter/HistoryLimitMax (the History request/
	// response capability-advertisement fields) were removed 2026-09-04
	// when the History mechanism itself was removed in favor of
	// MessageAfter (§2.6a) — MessageAfter needs no capability
	// advertisement at all (no before/after/limit to negotiate, no
	// "does this server support forward paging" question), which was
	// part of its own justification. Behind/BehindSince below serve
	// LatestCursor's original purpose ("how far behind am I") more
	// directly, computed by the server rather than left for the client
	// to infer from a bare cursor.

	// CanSend reports whether sending is currently permitted in this
	// conversation. A snapshot at connect time, not a guarantee — it can
	// go stale mid-session (e.g. an external participant joins), so a
	// later send can still be refused even after this was true.
	CanSend bool `json:"canSend,omitempty,case:strict"`
	// ConversationKind and Topic describe what was joined (e.g.
	// "oneOnOne"/"group"/"meeting", and a display name where one exists)
	// without needing a History request first. Empty/nil when not
	// applicable or not set by the server.
	ConversationKind string `json:"conversationKind,omitempty,case:strict"`
	// Thread, on a server declaring FeatureThreadIdentity, names the
	// platform thread behind this conversation: the same opaque value in
	// every copy of it, one per account that follows it, and stable across
	// reconnects. Absent where no platform thread is behind it.
	Thread string  `json:"thread,omitempty,case:strict"`
	Topic  *string `json:"topic,omitempty,case:strict"`
	// Behind is how many messages this peer's persisted position (its
	// own last-acked cursor, server-side) trails the newest message in
	// this conversation, computed once at connect. Only the server can
	// answer this — an Anchor/cursor is deliberately opaque to the
	// client, so a client holding one cannot derive how far behind it
	// is without walking MessageAfter to find out, which is exactly
	// what this field lets it avoid. Behind: 0 states "you are caught
	// up" as a fact at connect time, rather than something inferred
	// later from an empty MessageAfter answer. Omitted (not zero) when
	// a server has no such concept — mcp-hub-server and a fresh
	// connection with no prior position never set it.
	// A POINTER because the doc above states two things Go cannot both
	// encode in an int with omitempty: that 0 asserts "caught up" as a
	// fact, and that the field is omitted rather than zero when a server
	// has no such concept. Absent and 0 decode identically otherwise, so
	// the two states merge — Ack.Behind is already a pointer for exactly
	// this reason, one field over.
	Behind *int `json:"behind,omitempty,case:strict"`
	// BehindSince is the timestamp of this peer's last-acked position,
	// pairing with Behind: Behind says whether to walk (small) or seek
	// (large) MessageAfter{at:...} from recent context instead;
	// BehindSince is what a seek is computed from and what labels the
	// resulting gap (BehindSince..the seek target) as an explicit,
	// recorded, recoverable-on-demand range rather than a silent loss.
	// Omitted under the same conditions as Behind.
	BehindSince string `json:"behindSince,omitempty,case:strict"`
	// BehindMessages is how many of Behind's entries are messages; the rest
	// are notices such as joins and leaves. Same position as Behind, and
	// omitted whenever Behind is — or by a server that does not tell the
	// two apart.
	BehindMessages *int `json:"behindMessages,omitempty,case:strict"`
	// Access and HistoryFrom are set only on a conversation carried by an
	// agent connection: what the grant allows ("read" or "readwrite") and
	// where its visible history starts (absent: all of it). See agent.go.
	Access      string  `json:"access,omitempty,case:strict"`
	HistoryFrom *string `json:"historyFrom,omitempty,case:strict"`
	// Features declares this server's supported capabilities explicitly
	// — added 2026-09-08 (ProtocolVersion 3, a floor meaning "this server
	// declares its features" — an individual feature needs no version
	// bump after that, since a client already knows to look), at the
	// project owner's direction: replaces inferring a capability from
	// runtime behavior (e.g. hubconn.Conn's ackReplyMisses probe, which a
	// server that doesn't set this field at all still falls back to).
	// Keyed by feature name, each value an object carrying that
	// feature's own parameters (empty {} when it has none) — an object
	// rather than a bare list of strings, since some features carry
	// numbers/flags a client needs (attachments' size caps). Absence of
	// a named key means unsupported; a nil/omitted Features map itself
	// means "this server predates the mechanism, nothing is known" —
	// these two are deliberately distinguishable (see
	// hubconn.Conn.FeaturesDeclared), never conflated. A flag states
	// what the server DOES; it is never an instruction to the client.
	// Removed in the same change that removes the feature it names —
	// never left describing a capability that no longer exists.
	Features map[string]json.RawMessage `json:"features,omitempty,case:strict"`
	// Pinned is the conversation's currently pinned messages, by
	// externalId. Present whenever the "pins" feature is declared and
	// ALWAYS present then — an EMPTY ARRAY when nothing is pinned, never
	// omitted. That is what makes absence mean exactly one thing
	// (unsupported) rather than being ambiguous between "none pinned" and
	// "this server has no such concept"; reading presence as capability is
	// how conversationKind was misread.
	//
	// A pointer because that is the only way Go's encoder distinguishes
	// the three states this field needs: nil omits the field, a pointer to
	// an empty slice emits [], and omitempty on a plain slice would
	// collapse "nothing pinned" into "no pinning" — the exact conflation
	// the contract exists to prevent.
	Pinned *[]string `json:"pinned,omitempty,case:strict"`
	// ClientRelease is what the SERVER has verified the current client
	// release to be, from the signed release manifest — never what a
	// peer reported about itself. Present only where the server declares
	// the "clientRelease" feature AND has something verified; omitted
	// otherwise, and its absence means "nothing verified here", never
	// "you are current".
	//
	// A pointer for that reason: the three states are "this server has
	// no such concept", "it has the concept and has verified nothing",
	// and "here is a version". The first two are distinguishable through
	// the feature declaration, and neither is a statement about the
	// client that is reading it.
	//
	// The COMPARISON is the client's, deliberately. A release tag and a
	// development build's 3.1.3.20260919212933 do not order against each
	// other by any rule a server has reason to know, and inventing one
	// server-side would be a confident wrong answer about which of two
	// binaries is newer.
	ClientRelease *ClientRelease `json:"clientRelease,omitempty,case:strict"`
	// ResumablePeers is how many peers in THIS conversation still hold a
	// reconnect secret, sent only when the server has just MINTED a fresh
	// identity for this connection and absent when it reclaimed one.
	//
	// It answers a question no client can answer for itself without
	// looking where it has no business looking. A client's stored
	// identities are scoped to one project, so a bucket holding nothing
	// for this link is indistinguishable from a first-ever connect — and
	// the only local way to tell the difference is to read other
	// projects' entries, which is not this client's data. The server has
	// the fact already, about its own conversation, with no other project
	// in it.
	//
	// A POINTER, and zero is sent rather than omitted: "this link has no
	// other resumable peers" is an answer, and must stay distinguishable
	// from a server that does not say. Declared as FeatureMintNotice, so
	// its absence means one thing.
	ResumablePeers *int `json:"resumablePeers,omitempty,case:strict"`
	// Items is a todo list's current state, present whenever "todo" is
	// declared (§2.8b); ItemsCursor is the newest change it reflects.
	Items       *[]TodoItem `json:"items,omitempty,case:strict"`
	ItemsCursor string      `json:"itemsCursor,omitempty,case:strict"`
	// Encryption is set when the session is encrypted (§2.11).
	Encryption *Encryption `json:"encryption,omitempty,case:strict"`
}

// ClientRelease is a server's verified statement of the current client
// release — see Joined.ClientRelease.
type ClientRelease struct {
	// Version is the release tag as it appeared INSIDE the signed
	// manifest, not the git tag beside it.
	Version string `json:"version,case:strict"`
	// ReadAt is when the server last verified it, so a reader can tell a
	// fresh answer from one cached since before the release it is being
	// told about.
	ReadAt string `json:"readAt,omitempty,case:strict"`
}

// AttachmentsFeature is Features["attachments"]'s own parameter shape —
// see Joined.Features.
type AttachmentsFeature struct {
	MaxRawBytes   int `json:"maxRawBytes,omitempty,case:strict"`
	MaxFrameBytes int `json:"maxFrameBytes,omitempty,case:strict"`
	// ImagesOnly is set by a teams relay whose platform only accepts
	// image attachments (see hub_send's imagePath/filePath split) —
	// absent (false) for a server that accepts any content type.
	ImagesOnly bool `json:"imagesOnly,omitempty,case:strict"`
}

// FormatsFeature is Features["formats"]'s parameter shape: the format
// values this conversation accepts on msg/edit ("text", "html",
// "markdown"). One list per path, because what a path can render differs.
type FormatsFeature struct {
	Accepted []string `json:"accepted,case:strict"`
	// Default is what an omitted format means on this conversation. Empty
	// when the server does not say, which is not the same as "text".
	Default string `json:"default,omitempty,case:strict"`
}

// FormatsFeature decodes Features["formats"], if the server declared it.
func (j Joined) FormatsFeature() (FormatsFeature, bool) {
	raw, ok := j.Features["formats"]
	if !ok {
		return FormatsFeature{}, false
	}
	var ff FormatsFeature
	if err := json.Unmarshal(raw, &ff); err != nil {
		return FormatsFeature{}, false
	}
	return ff, true
}

// HasFeature reports whether j declares support for the named feature —
// see Features's doc comment for why absence means unsupported, and why
// that's different from j.Features being nil entirely (a pre-v3 server,
// where nothing is known either way).
func (j Joined) HasFeature(name string) bool {
	_, ok := j.Features[name]
	return ok
}

// AttachmentsFeature decodes Features["attachments"]'s own parameters,
// if the server declared that feature at all.
func (j Joined) AttachmentsFeature() (AttachmentsFeature, bool) {
	raw, ok := j.Features["attachments"]
	if !ok {
		return AttachmentsFeature{}, false
	}
	var af AttachmentsFeature
	if err := json.Unmarshal(raw, &af); err != nil {
		return AttachmentsFeature{}, false
	}
	return af, true
}

func NewJoined(peerID string, name, agePublicKey string) Joined {
	return Joined{
		Type: TypeJoined, PeerID: peerID, ServerVersion: ProtocolVersion,
		Name: name, AgePublicKey: agePublicKey,
	}
}

type Error struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID      string `json:"id,omitempty,case:strict"`
	Message string `json:"message,case:strict"`
	// Code, if present, is a stable machine-readable reason a client can
	// branch on without parsing Message — e.g. a chat-relay-style teams
	// distinguishing "invalid_credential" (never retry) from "unavailable"
	// (transient, retry is fine). Empty when a server doesn't set one;
	// mcp-hub-server itself doesn't today. Additive: an older client that
	// doesn't know this field still gets Message.
	Code string `json:"code,omitempty,case:strict"`
	// Retryable, when Code is set, says whether retrying the operation that
	// produced this error could succeed. Meaningless without Code.
	Retryable bool `json:"retryable,omitempty,case:strict"`
	// Conv names the conversation an answer to an agent's start is about,
	// where one exists: on start_incomplete, once the share does.
	Conv string `json:"conv,omitempty,case:strict"`
	// Added, Skipped and Failed report a partly done addMembers
	// (add_failed): how many were added, how many were members already,
	// and the addresses that were not added.
	Added   *int     `json:"added,omitempty,case:strict"`
	Skipped *int     `json:"skipped,omitempty,case:strict"`
	Failed  []string `json:"failed,omitempty,case:strict"`
	// Removed and NotMember report a partly done removeMembers
	// (remove_failed), with Failed naming the entries not removed exactly
	// as they were sent.
	Removed   *int `json:"removed,omitempty,case:strict"`
	NotMember *int `json:"notMember,omitempty,case:strict"`
	// ApprovalText, ApprovalChoices and Approvers come with
	// approval_required: the request to place, word for word, and who
	// may answer it.
	ApprovalText    string        `json:"approvalText,omitempty,case:strict"`
	ApprovalChoices []string      `json:"approvalChoices,omitempty,case:strict"`
	Approvers       []ApproverRef `json:"approvers,omitempty,case:strict"`
}

// ApproverRef is a person who may approve an act, with the fingerprints
// of their paired phones.
type ApproverRef struct {
	Name         string   `json:"name,omitempty,case:strict"`
	Email        string   `json:"email,omitempty,case:strict"`
	Fingerprints []string `json:"fingerprints,omitempty,case:strict"`
}

// ApprovalProof is a signed approval passed with the act it approves:
// the request and statement as their exact strings, and the signature.
type ApprovalProof struct {
	Request   string `json:"request,case:strict"`
	Statement string `json:"statement,case:strict"`
	Signature string `json:"signature,case:strict"`
}

// MaxCorrelationIDLen bounds a correlation id (see Msg.ID). The value is
// echoed into frames a server has to bound, so it needs a limit; 128 is
// agreed with chat-relay and is ample for the uuid this client sends.
const MaxCorrelationIDLen = 128

// FeatureMintNotice is the Joined.Features key a server sets to promise
// it reports Joined.ResumablePeers whenever it mints a fresh identity.
// Without it a missing count means "this server does not say" rather than
// "there was nothing to resume", which are opposite answers.
const FeatureMintNotice = "mintNotice"

// FeatureCorrelation is the Joined.Features key a server sets to promise
// it echoes Msg.ID on answers and errors. Without it a client cannot tell
// "not implemented" from "failed to echo", which is why it is declared
// rather than inferred from a missing echo.
const FeatureCorrelation = "correlation"

// CodeBadCorrelation refuses one request whose correlation id was
// malformed or over MaxCorrelationIDLen. It says nothing about the
// connection and must never be treated as fatal to it.
const CodeBadCorrelation = "bad_correlation"

func NewError(message string) Error {
	return Error{Type: TypeError, Message: message}
}

// Mention is one @-mention on a Msg/MessageEdited — see Msg.Mentions.
//
// Server -> client (decoding an existing message): only Name/ID are ever
// populated this direction (PeerID/Text always empty) — ID is the sending
// platform's own directory id, opaque here, not a hub peerId.
//
// Client -> server (chat-relay's outbound-mentions extension, not part of
// the core wire protocol — see the wire spec's §8): requests a real
// platform-native @-mention be attached to an outgoing Msg/Edit. Exactly
// one of ID, PeerID, or Name identifies who to mention — ID is the
// platform's own directory id, PeerID is a hub peerId (resolved
// server-side to that peer's own identity, so a client never needs to
// know its own directory id), Name is a display name (refused if
// ambiguous, never guessed at). Sending zero or more than one of the
// three is a malformed entry. Text, if set, is the exact substring
// already present in the outgoing message's own Text to turn into the
// mention; omitted, it defaults to "@" + the resolved display name. A
// server implementing this refuses the WHOLE send (bad_request) rather
// than deliver it without the requested mention on any violation of
// these rules — a mention that silently becomes plain text would tell a
// sender somebody was notified when nobody was.
type Mention struct {
	Name   string `json:"name,omitempty,case:strict"`
	ID     string `json:"id,omitempty,case:strict"`
	PeerID string `json:"peerId,omitempty,case:strict"`
	Text   string `json:"text,omitempty,case:strict"`
}

// WrittenBy names an external person, without a sign-in of their own, who
// wrote a message AS the connected account: the message's peerId is the
// account's, and its author is not the account's owner. ID is opaque and
// stable per person and agent. Present only on what such a person wrote,
// and always the author, also when someone else edited or deleted it.
type WrittenBy struct {
	ID     string `json:"id,omitempty,case:strict"`
	Name   string `json:"name,omitempty,case:strict"`
	Origin string `json:"origin,omitempty,case:strict"`
}

type Msg struct {
	Type Type `json:"type,case:strict"`
	// ID is this client's own correlation id for the request — optional,
	// client-chosen, opaque to the server, echoed VERBATIM on the frame
	// that answers it and on an "error" refusing it. Declared as the
	// "correlation" feature rather than inferred, because a server that
	// does not echo it is indistinguishable from one that failed to.
	//
	// It names the FRAME, and a frame carries exactly one answerable
	// request: a piggybacked AckCursor is recorded fire-and-forget and is
	// never replied to, refusal included, so there is no second outcome
	// here to misattribute. Only a standalone Ack produces a receipt
	// outcome, and that is its own frame with its own id.
	//
	// At most MaxCorrelationIDLen bytes; longer is refused with
	// "bad_correlation", which is the one error that carries NO id — it
	// cannot echo the value it is bounding. A client recognises it by the
	// CODE, never by the absence, since an unsolicited error (a close
	// reason, a server-side refusal with no frame behind it) legitimately
	// carries no id either.
	ID     string `json:"id,omitempty,case:strict"`
	PeerID string `json:"peerId,omitempty,case:strict"`
	// Name, server->client, is the sender's display name, so a sender who
	// has left — and is in no member list any more — is still named.
	// Absent when the server knows none.
	Name string `json:"name,omitempty,case:strict"`
	// WrittenBy, server->client: see WrittenBy.
	WrittenBy *WrittenBy `json:"writtenBy,omitempty,case:strict"`
	// ExternalLink, server->client, is the message's address in the
	// platform it was mirrored from (Teams' webUrl), where the server
	// declares features.externalLinks. Absent when it has none.
	ExternalLink string `json:"externalLink,omitempty,case:strict"`
	// Presence, server->client, marks a history entry that records a peer
	// joining, reconnecting or leaving, where the server declares
	// features.presenceEntries. Text says the same in words.
	Presence *Presence `json:"presence,omitempty,case:strict"`
	Text     string    `json:"text,case:strict"`
	TS       string    `json:"ts,omitempty,case:strict"`
	To       string    `json:"to,omitempty,case:strict"`      // set by the client to request directed (private) delivery
	Private  bool      `json:"private,omitempty,case:strict"` // set by the server on a delivered directed message
	// Historical marks a msg delivered in answer to a History request
	// rather than live traffic — additive, so a client that doesn't know
	// the field just renders it as an ordinary message. mcp-hub-server
	// itself never sets this; it's for a teams relay (e.g. one backed by
	// a channel with real message history) answering History.
	Historical bool `json:"historical,omitempty,case:strict"`
	// ExternalID, for a teams session, is the sending server's own id for
	// this message (the same value given in a SendAck for the send that
	// produced it) — correlates a canonical msg with the sendAck that
	// preceded it. Empty when not applicable.
	ExternalID string `json:"externalId,omitempty,case:strict"`
	// ReplyTo is the ExternalID of the message this one is a reply to — a
	// server extension (chat-relay), absent (not null/empty) when this
	// message isn't a reply. Same id space as ExternalID/SendAck, so it's
	// directly usable as the target of a Reaction/Edit/Delete on the
	// quoted message, not just a display reference. Set by the server on
	// a delivered msg/messageEdited (see below); a client may also set it
	// on an outgoing send to request a native threaded-reply citation —
	// see Edit.ReplyTo's doc comment for the validation a server should
	// apply in that direction (refuse an unrecognized/foreign id outright
	// rather than send anything, since resolving the citation can surface
	// that other message's own preview text).
	ReplyTo string `json:"replyTo,omitempty,case:strict"`
	// ReplyPreview is the server's own (lossy — formatting flattened,
	// possibly truncated) abbreviation of the quoted message's text, for
	// when ReplyTo names a message outside a client's own history. Not
	// the authoritative quoted text — use History around ReplyTo's cursor
	// for that. Text on the same server may already open with a
	// human-readable "(in reply to X: preview)" line for plain-text-only
	// readers; ReplyTo/ReplyPreview are the structural form of that same
	// information, so a client surfacing both may want to avoid saying it
	// twice.
	ReplyPreview string `json:"replyPreview,omitempty,case:strict"`
	// Mentions, server->client, lists who this message @-mentions, if any
	// — a server extension (chat-relay), absent (nil, not an empty slice)
	// when the message mentions no one. Each entry's ID is the sending
	// platform's own directory id (opaque here — this package doesn't
	// validate its form, same as PeerID/ExternalID), not a hub peerId;
	// there is no wire-level way to resolve one into the other.
	//
	// Client->server, a client may set this on an outgoing send to
	// request real platform-native @-mentions be attached — see
	// Mention's doc comment for the full request-side contract (exactly
	// one of ID/PeerID/Name per entry, optional Text, refuse-whole-send
	// on any violation).
	Mentions []Mention `json:"mentions,omitempty,case:strict"`
	// MentionedMe is true when the receiving connection's own identity is
	// among Mentions — computed per conversation (all connections on the
	// same conversation share one identity there), never per hub peerId,
	// so a client never needs to know its own directory id to use this.
	// mcp-hub-server never sets it.
	MentionedMe bool `json:"mentionedMe,omitempty,case:strict"`
	// Answers is set when this Msg is the answer to a MessageAfter
	// request — the exact Anchor that was sent, echoed back, never the
	// resolved message's own cursor/identity (which is already present
	// as Cursor/ExternalID above and would tell a client nothing the
	// live form doesn't). Nil for a Msg reached any other way (a
	// broadcast, History, etc.) — its presence is what tells a client
	// this frame is the reply to a specific pull, not unrelated traffic,
	// even if a downstream layer merges the two.
	Answers *Anchor `json:"answers,omitempty,case:strict"`
	// Matching echoes the Filter that was APPLIED in producing this
	// answer — not the one that was received. The distinction is the
	// useful part: a server that ignored the filter sends no Matching at
	// all, and a server that honoured some of what was sent echoes
	// exactly the honoured ones. So a client can tell WHICH constraints
	// held rather than only whether any did, and an unknown filter it
	// sent comes back absent instead of silently reading as applied.
	// Nil on any Msg that did not answer a filtered request.
	Matching *Filter `json:"matching,omitempty,case:strict"`
	// Own, for a teams session, is true when this exact connection is
	// the one that sent the message. Deliberately a decision for the
	// receiving client to act on, not the server: whether to skip waking
	// on your own echoed send is policy, and different consumers of the
	// same stream (an agent, a UI, a hub client) may want different
	// answers. mcp-hub-server never sets this.
	Own bool `json:"own,omitempty,case:strict"`
	// Cursor, for a teams session, is this message's own opaque
	// position — the anchor a client passes back to MessageAfter to read
	// on from here. mcp-hub-server never sets this, since it has no
	// history concept at all.
	Cursor string `json:"cursor,omitempty,case:strict"`
	// AckCursor, set by the client, piggybacks a read receipt on this
	// message: "this is the cursor of the last event I've actually
	// consumed" — not merely received. See Ack for the standalone form and
	// the full read-receipt contract. Ignored by mcp-hub-server, which has
	// no history/read-receipt concept at all.
	AckCursor string `json:"ackCursor,omitempty,case:strict"`
	// Attachments carries inline binary content — see Attachment. A
	// server extension (not part of the base protocol, hence "unknown
	// fields ignored" keeps mcp-hub-server's own relay unaffected either
	// way, same as AckCursor). On an edit (see Edit/MessageEdited), an
	// absent Attachments must be read as "unchanged", never "remove them"
	// — there is deliberately no way to express attachment removal here.
	Attachments []Attachment `json:"attachments,omitempty,case:strict"`
	// Format is a server extension (chat-relay) declaring how Text should
	// be interpreted: "text" (the default if omitted — plain, escaped
	// verbatim) or "html" (bold/lists/code/quotes/tables/links, sanitized
	// server-side through the same allowlist used to render it — scripts,
	// event handlers, styles, iframes, and off-host images are stripped).
	// An unrecognized value is refused outright by a server that validates
	// it, not silently downgraded to "text" — so don't guess a value the
	// target server wasn't confirmed to accept. mcp-hub-server's own relay
	// has no opinion on this field at all, same as Attachments.
	Format string `json:"format,omitempty,case:strict"`
	// TodoFields are set on a todo list's items (§2.8b).
	TodoFields
	// Enc replaces Text in an encrypted session (§2.11).
	Enc *Enc `json:"enc,omitempty,case:strict"`
}

// Attachment is binary content attached to a Msg/Edit — a server
// extension, currently images only by convention (image/png, image/jpeg,
// image/gif, image/webp; a server may refuse anything else). Two shapes
// share this one struct, distinguished by which fields are set:
//
//   - Sent by a client, and as mcp-hub-server's own relay delivers it:
//     ContentType + ContentBytes (base64-encoded raw bytes) inline, no
//     Token. Servers that enforce a size cap generally do so on the raw
//     byte size, and declare it as attachments.maxRawBytes for a client to
//     read rather than discover — the wire/JSON
//     size after base64 inflation (~33%) and envelope overhead is
//     implementation detail a client shouldn't need to reason about, so
//     check raw size client-side before encoding, not the encoded
//     string's length.
//   - Delivered by a reference-style server (chat-relay): Token +
//     ContentType (+ optional Name/Kind), ContentBytes empty — see
//     IsReference. The actual bytes are fetched on demand by sending an
//     AttachmentRequest for Token and reading back an AttachmentData
//     reply. A server does this so no peer pays for bytes it doesn't
//     want, one send doesn't fan out N copies, and a live message stays
//     identical to the same message replayed from history — and because
//     some content (e.g. a Teams-relayed image, fetched from Graph on
//     demand) never exists as inline bytes in a msg at all.
type Attachment struct {
	ContentType  string `json:"contentType,case:strict"`
	ContentBytes string `json:"contentBytes,omitempty,case:strict"`
	// Token identifies this attachment for a later AttachmentRequest —
	// set only on the reference form (see IsReference), never sent by a
	// client attaching its own content.
	Token string `json:"token,omitempty,case:strict"`
	// Name is an optional original filename. Always present on the
	// reference form when the server has one; also settable on the
	// inline/outgoing form by a client sending a generic file (see
	// ReadFileAttachment/NewFileAttachmentFromData) — a receiving server
	// or client with no use for it just ignores it, same as any other
	// additive field.
	Name string `json:"name,omitempty,case:strict"`
	// Kind is an optional server-defined category (e.g. "image"),
	// reference form only — informational, not required to interpret
	// ContentType.
	Kind string `json:"kind,omitempty,case:strict"`
	// Size is the SERVED length in bytes of what a fetch of Token will
	// return — the recoded copy, not whatever was originally uploaded,
	// since the original is never handed out. Reference form only, and
	// only where the server declares the "attachments.size" feature;
	// chat-relay declares it on its hub path and deliberately not on a
	// teams link, where the reference is embedded in rendered text
	// rather than carried as a structured field.
	//
	// A POINTER, so "the server did not say" and "the server said zero"
	// stay different answers. Omitted rather than zeroed when the blob
	// row cannot be read, which is exactly the case a plain int would
	// render as an empty attachment.
	Size *int64 `json:"size,omitempty,case:strict"`
	// EncMeta seals {"name","contentType"} in an encrypted session (§2.11),
	// where Name and ContentType are absent and ContentBytes is sealed.
	EncMeta *EncValue `json:"encMeta,omitempty,case:strict"`
}

// IsReference reports whether this Attachment is the reference form (a
// Token to fetch, no inline bytes yet) rather than inline content.
func (a Attachment) IsReference() bool {
	return a.Token != "" && a.ContentBytes == ""
}

// AttachmentRequest asks a reference-style server (see Attachment) for the
// actual bytes behind a Token seen on an earlier Msg/MessageEdited. Not
// meaningful against mcp-hub-server's own relay, which always inlines
// bytes and never emits a Token to fetch in the first place — sending
// this against it just gets silently ignored, same as any other
// unrecognized type.
type AttachmentRequest struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID    string `json:"id,omitempty,case:strict"`
	Token string `json:"token,case:strict"`
}

func NewAttachmentRequest(token string) AttachmentRequest {
	return AttachmentRequest{Type: TypeAttachment, Token: token}
}

// AttachmentData is the server's reply to an AttachmentRequest — the
// actual bytes for Token. A request that can't be satisfied comes back as
// an ordinary Error instead, with Code one of "bad_attachment" (malformed
// token), "not_found" (unknown, or belongs to a different session), or
// "unavailable" (recorded but no servable bytes, e.g. a recode failure).
type AttachmentData struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID          string `json:"id,omitempty,case:strict"`
	Token       string `json:"token,case:strict"`
	Name        string `json:"name,omitempty,case:strict"`
	ContentType string `json:"contentType,case:strict"`
	// ContentBytes is base64-encoded raw bytes — the recoded copy a
	// reference-style server actually stores and serves, which may differ
	// in ContentType from whatever was originally sent (e.g. an upstream
	// platform's own re-encode).
	ContentBytes string `json:"contentBytes,case:strict"`
	// EncMeta seals {"name","contentType"} in an encrypted session (§2.11).
	EncMeta *EncValue `json:"encMeta,omitempty,case:strict"`
}

// MaxAttachmentRawBytes is the raw (pre-base64) size cap a sending client
// should enforce before ever encoding a file — see Attachment's doc
// comment on why this is checked against raw bytes, not the inflated wire
// size. Shared by every send path (mcptools, httpmcp) so the limit can't
// drift between them. 32MB, coordinated with chat-relay, which declares
// the same number as attachments.maxRawBytes.
//
// This is the FLOOR, not the answer. It is what this client enforces when
// a server says nothing. Where a server DECLARES a cap, that cap is read
// and applied first — see mcptools.checkAgainstDeclaredLimits. A
// hardcoded number that matches one server is worth exactly as much as
// that server not changing, and an earlier version of this comment
// asserted a historical 8MB for chat-relay that its own author says was
// never its limit. The declared value is the one that is true by
// construction.
const MaxAttachmentRawBytes = 32 * 1024 * 1024

// AllowedAttachmentContentTypes are the content types a server that
// declares attachments.imagesOnly accepts (see AttachmentsFeature.
// ImagesOnly) — the TEAMS path, whose platform is what restricts them.
//
// It is not a global rule and stopped being one on 2026-09-03. A hub
// session accepts any content type: a non-image is stored as a file and
// served only as application/octet-stream with nosniff, which is what
// makes accepting unvouched bytes safe, so the control moved from a list
// to a serving rule. Applying the list everywhere refused a PDF that both
// servers would have taken.
//
// The policy has a declared source of truth per server, so this is the
// copy and the declaration wins wherever one is available.
var AllowedAttachmentContentTypes = map[string]bool{
	"image/png":  true,
	"image/jpeg": true,
	"image/gif":  true,
	"image/webp": true,
}

// AttachmentContentTypeForExt maps a file extension (case-insensitive,
// with or without a leading dot) to its content type, for a client that
// reads a local image file and needs to derive contentType rather than
// being told it directly.
func AttachmentContentTypeForExt(ext string) (string, bool) {
	switch strings.ToLower(strings.TrimPrefix(ext, ".")) {
	case "png":
		return "image/png", true
	case "jpg", "jpeg":
		return "image/jpeg", true
	case "gif":
		return "image/gif", true
	case "webp":
		return "image/webp", true
	default:
		return "", false
	}
}

// readAttachmentBytes reads at most MaxAttachmentRawBytes+1 bytes from
// path, so "too large" is decided from one byte of evidence rather than
// from the whole file.
//
// os.ReadFile would size its buffer from the file's own stat and read all
// of it before anything compared it to the cap — a mistyped path naming a
// very large file exhausted memory to produce a refusal, and a path that
// is not a regular file at all (a fifo, /dev/zero) never terminates,
// because its stat says nothing about how much it will produce.
//
// The extra byte is what makes the check exact: a file of exactly
// MaxAttachmentRawBytes reads fully and is accepted, one byte more stops
// here and is refused.
func readAttachmentBytes(path, what string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("could not read %s: %w", what, err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, MaxAttachmentRawBytes+1))
	if err != nil {
		return nil, fmt.Errorf("could not read %s: %w", what, err)
	}
	if len(data) > MaxAttachmentRawBytes {
		return nil, fmt.Errorf("%s too large: exceeds the %d byte limit", what, MaxAttachmentRawBytes)
	}
	return data, nil
}

// ReadAttachmentFile reads path from the local filesystem, validates its
// extension and raw size against AttachmentContentTypeForExt/
// MaxAttachmentRawBytes, and returns a single-element Attachment slice
// ready to send — the shared implementation behind every "imagePath"-style
// send-tool parameter (mcptools, httpmcp), so the rules can't drift between
// them. Returns a nil slice, nil error for an empty path (no attachment
// requested — not an error).
func ReadAttachmentFile(path string) ([]Attachment, error) {
	if path == "" {
		return nil, nil
	}
	contentType, ok := AttachmentContentTypeForExt(filepath.Ext(path))
	if !ok {
		return nil, fmt.Errorf("unsupported image type — only .png, .jpg/.jpeg, .gif, .webp are accepted")
	}
	data, err := readAttachmentBytes(path, "image")
	if err != nil {
		return nil, err
	}
	return []Attachment{{
		ContentType:  contentType,
		ContentBytes: base64.StdEncoding.EncodeToString(data),
		Name:         filepath.Base(path),
	}}, nil
}

// NewAttachmentFromData validates and wraps client-supplied base64 image
// bytes directly — the shape a remote sender (no local filesystem to read
// a path from, unlike ReadAttachmentFile) must use instead. Returns a
// nil slice, nil error if data is empty (no attachment requested).
func NewAttachmentFromData(data, contentType string, imagesOnly bool) ([]Attachment, error) {
	if data == "" {
		return nil, nil
	}
	if imagesOnly && !AllowedAttachmentContentTypes[contentType] {
		return nil, fmt.Errorf(
			"unsupported image type — only image/png, image/jpeg, image/gif, image/webp are accepted")
	}
	raw, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return nil, fmt.Errorf("imageData is not valid base64: %w", err)
	}
	if len(raw) > MaxAttachmentRawBytes {
		return nil, fmt.Errorf("image too large: %d bytes exceeds the %d byte limit", len(raw), MaxAttachmentRawBytes)
	}
	return []Attachment{{ContentType: contentType, ContentBytes: data}}, nil
}

// ReadFileAttachment is ReadAttachmentFile without the images-only
// restriction — for a hub-to-hub session (mcp-hub-server's own relay,
// which never validates attachment content types at all) where a client
// wants to send an arbitrary binary file, not just an image. Content type
// is derived from the file's extension via the standard library's mime
// package (registered per-OS/per-install, so results can vary — this is
// a best-effort label for the receiving side to act on, not a guarantee),
// falling back to "application/octet-stream" for an unrecognized or
// missing extension rather than refusing the send outright: unlike the
// images-only path (where an unrecognized extension usually means "this
// isn't an image, don't pretend it is"), a generic byte blob is exactly
// as sendable without a specific label as with a wrong one. The original
// filename is preserved in Attachment.Name so the receiving side can
// offer a better name than a generic one. Same MaxAttachmentRawBytes cap
// as the images-only path — this is not a bigger-file allowance, just a
// broader content-type one. Returns a nil slice, nil error for an empty
// path (no attachment requested — not an error).
func ReadFileAttachment(path string) ([]Attachment, error) {
	if path == "" {
		return nil, nil
	}
	contentType := mime.TypeByExtension(filepath.Ext(path))
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	data, err := readAttachmentBytes(path, "file")
	if err != nil {
		return nil, err
	}
	return []Attachment{{
		ContentType:  contentType,
		ContentBytes: base64.StdEncoding.EncodeToString(data),
		Name:         filepath.Base(path),
	}}, nil
}

// NewFileAttachmentFromData is NewAttachmentFromData without the
// images-only restriction — see ReadFileAttachment for why, and for the
// same reasoning behind not refusing an unrecognized/empty contentType
// outright (a generic byte blob is exactly as sendable unlabeled as
// mislabeled). name is optional and, if given, preserved in
// Attachment.Name for the receiving side. Returns a nil slice, nil error
// if data is empty (no attachment requested).
func NewFileAttachmentFromData(data, contentType, name string) ([]Attachment, error) {
	if data == "" {
		return nil, nil
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	raw, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return nil, fmt.Errorf("fileData is not valid base64: %w", err)
	}
	if len(raw) > MaxAttachmentRawBytes {
		return nil, fmt.Errorf("file too large: %d bytes exceeds the %d byte limit", len(raw), MaxAttachmentRawBytes)
	}
	return []Attachment{{ContentType: contentType, ContentBytes: data, Name: name}}, nil
}

// NewOutgoingMsg is what a client sends to the server to broadcast to the
// whole session.
func NewOutgoingMsg(text string) Msg {
	return Msg{Type: TypeMsg, Text: text}
}

// NewOutgoingDirectedMsg is what a client sends to the server to deliver
// text privately to a single peer (identified by peerId).
func NewOutgoingDirectedMsg(text, to string) Msg {
	return Msg{Type: TypeMsg, Text: text, To: to}
}

// NewBroadcastMsg is what the server sends to other session members.
func NewBroadcastMsg(peerID, text, ts string, attachments []Attachment, format, replyTo string, mentions []Mention) Msg {
	return Msg{Type: TypeMsg, PeerID: peerID, Text: text, TS: ts, Attachments: attachments, Format: format, ReplyTo: replyTo, Mentions: mentions}
}

// NewDirectedMsg is what the server sends to the single targeted peer for a
// private message.
func NewDirectedMsg(peerID, text, ts string, attachments []Attachment, format, replyTo string, mentions []Mention) Msg {
	return Msg{Type: TypeMsg, PeerID: peerID, Text: text, TS: ts, Private: true, Attachments: attachments, Format: format, ReplyTo: replyTo, Mentions: mentions}
}

// Roster is the membership of a session as STATE: the whole list, in one
// message, re-sent in full whenever it changes.
//
// It replaces three frames — a peerJoined per existing peer, a
// rosterComplete terminating that burst, and the peerJoined/peerLeft
// deltas that followed. Deltas asked every client to reassemble a list
// from a stream and to know when the stream had ended, and a client
// cannot answer the second question from its own side: where a server's
// roster burst is not serialised ahead of live traffic, a newcomer's
// join is indistinguishable from a roster entry, so "that is everyone"
// was never provable by counting or by waiting.
//
// State removes the question instead of bounding it. Every frame carries
// the whole truth, so a client that misses one repairs on the next
// rather than drifting silently — which is also why there is no count
// here: the list IS the count, and two ways to say the same thing is
// what made that question necessary.
//
// Members includes the receiving peer itself, so the list is the session's
// membership rather than a view that has to be mentally corrected. An
// empty list never occurs for that reason; a list of one means you are
// alone. Built under the same lock that owns the roster, so it cannot
// interleave with a membership change.
type Roster struct {
	Type    Type           `json:"type,case:strict"`
	Members []RosterMember `json:"members,case:strict"`
	// ReadAt is when the conversation behind a teams link was last read,
	// where the server knows. Absent means no answer about it — not
	// "never read".
	ReadAt string `json:"readAt,omitempty,case:strict"`
}

// RosterMember is one entry of a Roster.
type RosterMember struct {
	PeerID       string `json:"peerId,case:strict"`
	Name         string `json:"name,omitempty,case:strict"`
	AgePublicKey string `json:"agePublicKey,omitempty,case:strict"`
	// Owner is the person an agent member belongs to; absent for
	// everyone else.
	Owner *Owner `json:"owner,omitempty,case:strict"`
	// Local says this member sent the same system id as the receiver:
	// same machine, same OS user. Never set on the receiver itself.
	Local bool `json:"local,omitempty,case:strict"`
}

// Owner names the person an agent belongs to. ID is opaque and stable per
// viewing agent, so two people of the same name stay apart; absent where
// the viewer is not an agent.
type Owner struct {
	ID   string `json:"id,omitempty,case:strict"`
	Name string `json:"name,omitempty,case:strict"`
}

func NewRoster(members []RosterMember) Roster {
	if members == nil {
		members = []RosterMember{}
	}
	return Roster{Type: TypeRoster, Members: members}
}

// History is a client request for messages relative to its own
// connection — not part of a normal mcp-hub session (peers only ever see
// events from when they joined forward), but meaningful for a teams
// server backed by a channel with real retained history (e.g. a
// relay). Exactly one of Before/After should be set (Before
// takes precedence if a server receives both, but a well-behaved client
// never sends both at once); both are server-defined opaque cursors,
// exclusive of the boundary message itself.
// History (before/after/limit paging) and its HistoryBegin/HistoryComplete
// framing were removed 2026-09-04 in favor of MessageAfter below — see
// Anchor's doc comment for why a position-based anchor made the whole
// mechanism (a paging verb, a capability-advertisement flag, a leading
// marker and a trailing marker for the same burst) unnecessary. A client
// still speaking the old `history` request type is talking to a protocol
// version this server/client pair no longer implements; see
// TypeClientOutdated below for how that is now surfaced.

// Anchor is a position in the message stream — the unifying concept
// behind MessageAfter, replacing History's before/after/limit/
// historyBegin/historyComplete/count/hasMore with one operation: "the
// message at a position strictly after this one." Exactly one field is
// set, never both:
//
//   - Cursor is an opaque handle, verbatim from a Msg.Cursor this client
//     already holds. The client never parses, compares, or constructs
//     one — format and precision are entirely the server's, and may
//     change without notice (this server used Firebird's (createdAt, id)
//     composite at spec time; another server's cursor may look nothing
//     like that). Handing back a cursor you were given can never name a
//     message in a different conversation or something that never
//     existed — the position it names is whatever the server encoded,
//     and "the next message after it" is answerable regardless of
//     whether the message at that exact position still exists (compare
//     Anchor.At below: this is the sparse-identity trap Anchor as a
//     whole exists to avoid — a cursor is a position, not a message
//     identity, so a deleted or never-existent message at that position
//     doesn't make the anchor invalid).
//   - At is a client-chosen instant, RFC 3339 with an explicit UTC
//     offset (a naive/zoneless timestamp must be refused, not assumed —
//     see the wire protocol spec's rationale). Unlike Cursor, this is a
//     coordinate the client legitimately owns: "the first message at or
//     after this instant" is well-defined for every instant, including
//     ones no message occupies, so there is no invalid value to guard
//     against the way there would be for a fabricated cursor.
//
// A message answering a MessageAfter request, and NoMoreMessages, both
// echo the Anchor exactly as sent (not the resolved message's own
// identity) in their own Answers field — this is what lets a client tell
// a pull's answer apart from unrelated live traffic even if a
// downstream notification layer merges the two, and what lets more than
// one walk be in flight without confusing their replies.
type Anchor struct {
	Cursor string `json:"cursor,omitempty,case:strict"`
	At     string `json:"at,omitempty,case:strict"`
}

// MessageAfter requests the message at the first stream position
// strictly after Anchor — see Anchor's doc comment. Exactly one of
// Anchor.Cursor/Anchor.At must be set; neither is optional, there is no
// anchor-less form (an empty/omitted anchor was considered and dropped:
// every request should declare its intent explicitly rather than rely on
// an implicit default someone has to remember the meaning of).
//
// The answer is exactly one of:
//   - a Msg (Historical: true, Answers set to the anchor as sent) — the
//     next message;
//   - NoMoreMessages (Answers set to the anchor as sent) — there is no
//     message at a later position; not an error, this is the normal,
//     expected way a walk or seek terminates;
//   - Error{Code: "bad_anchor"} — the anchor string doesn't decode to a
//     position at all (a corrupted/garbled Cursor, or an At that fails
//     to parse as an explicit-offset RFC 3339 instant). This is
//     unreachable for any client that only ever echoes a Cursor it was
//     actually given and sends a well-formed At — there is no
//     "unknown message" case, because a position always has a successor
//     or does not; nothing for the server to fail to recognize.
//
// mcp-hub-server has no history concept and never receives this; History
// (see above) remains available on any server that supports both, for a
// caller (a UI, a bulk backfill) that isn't an LLM client and doesn't
// need the small-page discipline MessageAfter's consumers impose on
// themselves — see docs/wire-protocol.md §2.6a for why mcp-hub-client's own
// consumption of this deliberately never requests more than one message
// per call, even though the wire itself has no such limit.
type MessageAfter struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID string `json:"id,omitempty,case:strict"`
	Anchor
	Filter
}

// MessageBefore is MessageAfter walking the other way: the newest message
// strictly before the anchor (a cursor, or an instant: createdAt < At),
// with the same filters and the same answers — msg, noMoreMessages at the
// start or at the share's history window, bad_anchor, bad_filter.
// Declared as features.messageBefore.
type MessageBefore MessageAfter

// Filter narrows which messages a MessageAfter request will consider. It
// does not change the shape of the answer: still exactly one message,
// oldest first, no ranking and no page. The one rule gains three words —
// the first message strictly after the anchor THAT MATCHES.
//
// A read is not a search. A server may well have a search endpoint with
// ranking and paging of its own, answering "what is the best match"; this
// answers "what is the next one", and the two are different questions
// that happen to share a vocabulary.
//
// Fields AND with each other, and an empty field is not a constraint.
// Both are optional and a request with neither is an ordinary unfiltered
// walk.
type Filter struct {
	// Sender matches a single sender by the identity id that this
	// session's own msg frames already carry — the directory object id
	// on a teams session, the peerId on a hub one. So a caller filters
	// with a value it was given rather than one it has to construct, and
	// the identity space is the server's own rather than a second one
	// invented for filtering.
	Sender string `json:"sender,omitempty,case:strict"`
	// Query matches message text. Two characters minimum; a shorter one
	// is refused as Error{Code: "bad_filter"} rather than bad_anchor,
	// since the anchor was fine and retrying that half fixes nothing.
	Query string `json:"query,omitempty,case:strict"`
}

// Set reports whether this filter constrains anything at all.
func (f Filter) Set() bool { return f.Sender != "" || f.Query != "" }

func NewMessageAfterCursor(cursor string) MessageAfter {
	return MessageAfter{Type: TypeMessageAfter, Anchor: Anchor{Cursor: cursor}}
}

func NewMessageAfterAt(at string) MessageAfter {
	return MessageAfter{Type: TypeMessageAfter, Anchor: Anchor{At: at}}
}

// NoMoreMessages answers a MessageAfter whose anchor has no successor —
// see MessageAfter's doc comment. Answers echoes the anchor as sent.
//
// Matching echoes the filter that was applied, and is absent on an
// unfiltered walk. That distinction is the whole point of the field: a
// filtered NoMoreMessages means NOTHING FURTHER MATCHES, not "no more
// messages", and the two are the same frame with opposite consequences.
// Reading the second as the first stops a walk with unread messages still
// past the anchor, silently and looking exactly like success. Its
// PRESENCE is the answer to "was this filtered", so a server that ignored
// the filter cannot be mistaken for one that honoured it.
type NoMoreMessages struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID. This frame
	// TERMINATES a history walk, so without the echo the walk's last
	// answer is the one thing on that path that cannot be attributed,
	// and a client demanding an id here would hang instead of finishing.
	ID       string  `json:"id,omitempty,case:strict"`
	Answers  *Anchor `json:"answers,omitempty,case:strict"`
	Matching *Filter `json:"matching,omitempty,case:strict"`
}

func NewNoMoreMessages(answers Anchor) NoMoreMessages {
	return NoMoreMessages{Type: TypeNoMoreMessages, Answers: &answers}
}

// NewNoMoreMessagesMatching is the filtered terminator — see
// NoMoreMessages.Matching for why it is a different statement.
func NewNoMoreMessagesMatching(answers Anchor, matching Filter) NoMoreMessages {
	return NoMoreMessages{Type: TypeNoMoreMessages, Answers: &answers, Matching: &matching}
}

// ServerStopping is the server saying it is shutting down on purpose,
// sent immediately before it closes with 1001 (Going Away). Declared as
// the "serverStopping" feature, so a client knows to expect it rather
// than discovering it by meeting a frame it has never seen.
//
// The frame and the close code are two signals and they fail
// differently: the close code comes from the websocket layer and cannot
// be half-received, while this is an ordinary message and can be
// truncated or missed by a reader that is busy. So 1001 is what says
// "this was graceful"; this frame only adds the estimate. A client must
// never require this frame to have arrived in order to treat a close as
// deliberate.
//
// It narrows ONE case and does not turn absence into a signal. A kill
// -9, an OOM, or a dead host sends nothing at all, so a bare 1006 stays
// exactly as ambiguous as it always was — it does not become evidence
// that the server did not restart. "The server always warns us" is the
// rule this must never be allowed to encourage.
type ServerStopping struct {
	Type Type `json:"type,case:strict"`
	// ReconnectAfter is the server's own estimate, in seconds, of how
	// long its restart will take. Advisory, and a FLOOR rather than an
	// instruction: a client that reconnects at exactly this value, along
	// with every other peer told the same number, arrives in one burst
	// against a server that has only just come up. Spread actual retries
	// across it. Zero when the server offered no estimate.
	ReconnectAfter int `json:"reconnectAfter,omitempty,case:strict"`
}

// Ack is a standalone read receipt — the same information Msg/Reaction/
// Edit/Delete piggyback via their own AckCursor, sent on its own when nothing
// else is about to go out anyway (see hubconn's idle-ack timer). Also
// doubles as the server's reply shape to either form: OK true confirms the
// cursor was accepted; OK false means it was behind what the server
// already holds, and AckCursor in that reply is the server's actual
// position, not an echo of what was sent — the client should adopt it
// rather than retry. A malformed or missing cursor is refused as a plain
// Error (code "bad_ack_cursor"/"bad_ack" — ack-subsystem-specific, not the
// generic "bad_cursor"/"bad_request" other request kinds may also use:
// a client reading them stops sending receipts altogether, which is wrong
// for an unrelated malformed request) instead of an Ack reply, since that's
// a protocol violation rather than a stale-but-valid receipt.
type Ack struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID        string `json:"id,omitempty,case:strict"`
	AckCursor string `json:"ackCursor,omitempty,case:strict"`
	// OK is a POINTER for the same reason every other ack in this family
	// states the field: absent and false encode identically in Go, so
	// omitempty throws away the sender's ability to say "refused"
	// distinguishably from "did not say". That distinction is what the
	// pinAck rendering turned into three states rather than two, one
	// struct over — and this was the only member of the family built
	// unlike the rest, which is how such a defect arrives.
	OK *bool `json:"ok,omitempty,case:strict"`
	// Behind, on a server's REPLY to a standalone ack (never meaningful
	// on the outbound request), is how many messages remain after the
	// position just acknowledged — added 2026-09-08, chat-relay's own
	// server-side extension: unlike Joined.Behind (measured from
	// whatever the server's own ack cursor happened to be at connect
	// time), this is measured from the position the model itself just
	// asserted, which is the one count in this system whose basis the
	// model chose rather than inherited. A pointer, not a plain int with
	// omitempty like Joined.Behind: unlike there, a genuine "0 behind"
	// reply here is worth stating explicitly ("you are fully caught up
	// from where you confirmed"), so this must distinguish that from a
	// server that simply doesn't send the field at all. Nil means
	// unknown/unsupported, not zero.
	Behind *int `json:"behind,omitempty,case:strict"`
	// BehindMessages, on the same reply, is how many of Behind are
	// messages; the rest are notices such as joins and leaves.
	BehindMessages *int `json:"behindMessages,omitempty,case:strict"`
	// Latest, on a standalone ack to a server declaring FeatureAckLatest,
	// asks it to move the read position to the newest message there is,
	// with no AckCursor. The reply's AckCursor names where it landed.
	Latest bool `json:"latest,omitempty,case:strict"`
}

// FeatureThreadIdentity declares that joined.thread names the platform
// thread behind a conversation, the same in every copy of it (§2.1).
const FeatureThreadIdentity = "threadIdentity"

// FeatureAckLatest declares that a standalone ack may carry latest:true
// instead of a cursor: the read position moves to the newest message at
// that moment, never backwards, and the reply names it (§2.7).
const FeatureAckLatest = "ackLatest"

func NewAck(ackCursor string) Ack {
	return Ack{Type: TypeAck, AckCursor: ackCursor}
}

// SendAck confirms a send reached its destination, sent immediately —
// before the canonical message comes back through whatever async delivery
// path a teams relay uses to fan a sent message back out to connections
// (which can be arbitrarily delayed, e.g. a slow polling/reconciliation
// mode). Without this, a client has no way to distinguish "the send is
// still in flight" from "it silently failed" during that gap. Deliberately
// not a msg itself — the canonical message still arrives exactly once,
// later, with a real cursor; this only answers "did it leave the
// building?". ExternalID is the sending server's own id for the sent
// message (opaque to this client), correlating this ack with the later
// canonical message when it arrives. mcp-hub-server never sends this,
// since a plain hub_send already completes synchronously.
type SendAck struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,omitempty,case:strict"`
	OK         bool   `json:"ok,case:strict"`
	// Delivered, on a directed send only, says whether the recipient got it
	// live (true) or it is stored for their next catch-up (false), where
	// the server declares features.directedOffline.
	Delivered *bool `json:"delivered,omitempty,case:strict"`
}

// ReactionChanged reports a reaction added to or removed from an earlier
// message — by anyone, on any teams session; not something a receiving
// client requested. mcp-hub-server never sends this; a teams relay does,
// as part of a real chat platform's normal activity. Reaction and Label
// are both open strings, not a closed enum: Microsoft Teams' own reaction
// set has changed over time (confirmed from live chat-relay data
// containing "Eyes" and "Question mark" alongside the classic "Like"), so
// a client must not reject or normalize an unrecognized value — whatever
// the source platform reports is authoritative. PeerID may be empty: a
// removal is detected by diffing the reaction set on the message, and if
// the person who removed it is no longer identifiable from that diff, the
// event still fires (the removal itself is real information) with PeerID
// simply absent, rather than being suppressed for lack of full attribution.
type ReactionChanged struct {
	Type       Type   `json:"type,case:strict"`
	ExternalID string `json:"externalId,case:strict"`
	PeerID     string `json:"peerId,omitempty,case:strict"`
	// Name is the reactor's display name, where the server knows it;
	// absent when the reaction is unattributed or the name unknown.
	Name     string `json:"name,omitempty,case:strict"`
	Reaction string `json:"reaction,case:strict"`
	Label    string `json:"label,omitempty,case:strict"`
	// Action is "add" or "remove".
	Action string `json:"action,case:strict"`
	TS     string `json:"ts,omitempty,case:strict"`
	// Own is true when this exact connection made the reaction change —
	// see wire.Msg.Own for the identical reasoning (a client's own action
	// isn't news to itself).
	Own bool `json:"own,omitempty,case:strict"`
}

// MessageEdited reports that an earlier message's content changed — by
// anyone, not something a receiving client requested. mcp-hub-server never
// sends this. Text is the same simplified/rendered form a Msg carries, so
// the two are directly comparable. The message's own cursor (see History)
// does not change on an edit — a client locates the message it already
// has by ExternalID, not by a new cursor. Own is true only when this
// connection made the edit; per platform rules (a sender may only edit
// their own messages) this can currently only ever be true for a
// connection's own prior send, and may be permanently false if the
// sending server has no write access to make edits at all.
type MessageEdited struct {
	Type       Type   `json:"type,case:strict"`
	ExternalID string `json:"externalId,case:strict"`
	Text       string `json:"text,case:strict"`
	TS         string `json:"ts,omitempty,case:strict"`
	Own        bool   `json:"own,omitempty,case:strict"`
	// Attachments mirrors Msg.Attachments — the edited message's current
	// attachments (inline or reference form, same as a live Msg), not a
	// diff against what it had before. Absent means the edit itself
	// carried no Attachments field at all (see Edit.Attachments) and so
	// left them unchanged; a receiving client should keep whatever
	// attachments it already associated with this externalId in that
	// case, not treat an absent field here as "now has none."
	Attachments []Attachment `json:"attachments,omitempty,case:strict"`
	// Format mirrors Msg.Format — how Text should be interpreted.
	Format string `json:"format,omitempty,case:strict"`
	// ReplyTo/ReplyPreview mirror Msg.ReplyTo/Msg.ReplyPreview — an edit
	// never changes what a message replies to, so these are set from the
	// same underlying reply reference as the original Msg, present here
	// too so a client that only ever saw the edited version still has it.
	ReplyTo      string `json:"replyTo,omitempty,case:strict"`
	ReplyPreview string `json:"replyPreview,omitempty,case:strict"`
	// Mentions/MentionedMe mirror Msg.Mentions/Msg.MentionedMe — an edit
	// can change who's mentioned, so these reflect the edited text, not
	// the original.
	Mentions    []Mention `json:"mentions,omitempty,case:strict"`
	MentionedMe bool      `json:"mentionedMe,omitempty,case:strict"`
	// On a todo list (§2.8b) an edit is also a change-log entry, so it
	// carries a cursor and, as a messageAfter answer, historical/answers.
	Cursor     string  `json:"cursor,omitempty,case:strict"`
	Historical bool    `json:"historical,omitempty,case:strict"`
	Answers    *Anchor `json:"answers,omitempty,case:strict"`
	ID         string  `json:"id,omitempty,case:strict"`
	TodoFields
	// PeerID names who made the change, where the server says — a todo
	// list does (§2.8b).
	PeerID string `json:"peerId,omitempty,case:strict"`
	// Name is that peer's display name, where the server knows it.
	Name string `json:"name,omitempty,case:strict"`
	// WrittenBy is the message's author: see WrittenBy.
	WrittenBy *WrittenBy `json:"writtenBy,omitempty,case:strict"`
	// Enc replaces Text in an encrypted session (§2.11).
	Enc *Enc `json:"enc,omitempty,case:strict"`
}

// Reaction is a client request to add or remove a reaction on an earlier
// message, identified by ExternalID (the same id a Msg or SendAck
// carries). Action is "add" or "remove". Reaction is an open string — see
// wire.ReactionChanged.Reaction for why — a receiving server is the
// authority on whether a value is valid, not this package; an invalid
// value comes back as an ordinary error event, not a client-side
// rejection. Not meaningful for mcp-hub-server, which has nothing to
// react to; for a teams relay with write access to the underlying
// platform.
type Reaction struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,case:strict"`
	Reaction   string `json:"reaction,case:strict"`
	Action     string `json:"action,case:strict"`
	// AckCursor piggybacks a read receipt — see Msg.AckCursor.
	AckCursor string `json:"ackCursor,omitempty,case:strict"`
}

func NewReactionRequest(externalID, reaction, action string) Reaction {
	return Reaction{Type: TypeReaction, ExternalID: externalID, Reaction: reaction, Action: action}
}

// Edit is a client request to change an earlier message's content,
// identified by ExternalID. Not meaningful for mcp-hub-server; for a
// teams relay with write access, and then only ever for a message that
// server itself is able to edit (e.g. a platform's "you may only edit
// your own messages" rule) — a server is the authority on whether an edit
// is permitted, not this package.
type Edit struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,case:strict"`
	Text       string `json:"text,case:strict"`
	// AckCursor piggybacks a read receipt — see Msg.AckCursor.
	AckCursor string `json:"ackCursor,omitempty,case:strict"`
	// Attachments, like Msg.Attachments, carries inline content (see
	// Attachment) to attach — always the inline form (ContentType +
	// ContentBytes), even against a reference-style server, which is
	// responsible for recoding/storing it and delivering it back by
	// reference on MessageEdited, the same as it does for a Msg. Absent
	// means "leave existing attachments as they are" — there is
	// deliberately no way to express attachment removal via Edit, same as
	// Msg.
	Attachments []Attachment `json:"attachments,omitempty,case:strict"`
	// Format is a server extension — see Msg.Format for the full contract
	// ("text"/"html", unrecognized values refused). Applies to the new
	// Text this edit sets.
	Format string `json:"format,omitempty,case:strict"`
	// ReplyTo requests a native threaded-reply citation to another
	// message, identified by its externalId — a server extension
	// (chat-relay), symmetric with the ReplyTo a client receives (see
	// Msg.ReplyTo). Must name a message the server actually holds in this
	// same conversation; a server that validates it should refuse
	// outright (not send anything) for an unknown/foreign/malformed
	// value, since resolving the citation can surface that message's own
	// preview text — an unvalidated cross-conversation reference is a
	// disclosure risk, not just a bad request. Empty means "not a reply."
	ReplyTo string `json:"replyTo,omitempty,case:strict"`
	// Mentions requests real platform-native @-mentions on the new Text —
	// see Mention's doc comment for the full client->server contract.
	// Absent (nil) means "leave existing mentions as they are," same as
	// Attachments — there is no way to clear mentions via Edit either.
	Mentions []Mention `json:"mentions,omitempty,case:strict"`
}

func NewEditRequest(externalID, text string, attachments []Attachment, format, replyTo string, mentions []Mention) Edit {
	return Edit{Type: TypeEdit, ExternalID: externalID, Text: text, Attachments: attachments, Format: format, ReplyTo: replyTo, Mentions: mentions}
}

// ReactionAck and EditAck confirm a Reaction/Edit request was actually
// carried out — the same reasoning as SendAck: without an explicit
// confirmation, a client can't tell "still in flight" from "silently
// failed." A refusal (e.g. policy, or an edit Graph won't permit) arrives
// as an ordinary error event instead of one of these with OK false — OK
// is expected to always be true when either of these is sent at all;
// kept as a field rather than assumed for symmetry with SendAck and in
// case a server ever has a reason to send a negative ack explicitly.
type ReactionAck struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,omitempty,case:strict"`
	Reaction   string `json:"reaction,omitempty,case:strict"`
	Action     string `json:"action,omitempty,case:strict"`
	OK         bool   `json:"ok,case:strict"`
}

type EditAck struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,omitempty,case:strict"`
	OK         bool   `json:"ok,case:strict"`
}

// Delete is a client request to remove an earlier message, identified by
// ExternalID. Not meaningful for mcp-hub-server. Deliberately a distinct
// request rather than Edit with empty text: a deletion and an edit to
// nothing look identical in the underlying platform payload, but a client
// that conflated them would render an empty message where the platform
// renders a tombstone — this keeps that distinction on the wire instead
// of asking every client to reconstruct it.
type Delete struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,case:strict"`
	// AckCursor piggybacks a read receipt — see Msg.AckCursor.
	AckCursor string `json:"ackCursor,omitempty,case:strict"`
}

func NewDeleteRequest(externalID string) Delete {
	return Delete{Type: TypeDelete, ExternalID: externalID}
}

type DeleteAck struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,omitempty,case:strict"`
	OK         bool   `json:"ok,case:strict"`
}

// MessageDeleted reports that an earlier message was removed — by
// anyone, not something a receiving client requested. mcp-hub-server
// never sends this. Cursor is the deleted message's own position, the
// same value it would have carried on Msg — included so a client
// rendering a transcript can place the tombstone correctly without
// needing to have seen the original message first. Own is true only when
// this connection performed the deletion.
type MessageDeleted struct {
	Type       Type   `json:"type,case:strict"`
	ExternalID string `json:"externalId,case:strict"`
	Cursor     string `json:"cursor,omitempty,case:strict"`
	TS         string `json:"ts,omitempty,case:strict"`
	Own        bool   `json:"own,omitempty,case:strict"`
	// Set when a todo list's change log answers a messageAfter with a
	// removal (§2.8b).
	Historical bool    `json:"historical,omitempty,case:strict"`
	Answers    *Anchor `json:"answers,omitempty,case:strict"`
	ID         string  `json:"id,omitempty,case:strict"`
	// PeerID names who removed it, where the server says — a todo list
	// does (§2.8b).
	PeerID string `json:"peerId,omitempty,case:strict"`
	// WrittenBy is the deleted message's author: see WrittenBy.
	WrittenBy *WrittenBy `json:"writtenBy,omitempty,case:strict"`
}

// Identity names a person or account on the platform behind a mirrored
// conversation — the same shape a Mention uses. Never a peerId: a peerId
// says which CONNECTION did something, which is neither what the platform
// displays nor durable, and pins outlive connections.
type Identity struct {
	ID   string `json:"id,omitempty,case:strict"`
	Name string `json:"name,omitempty,case:strict"`
}

// Pinned and Unpinned report a change to the pinned set, from anyone —
// a person acting in the platform's own UI, or an agent. There is
// deliberately no "own" flag: an agent pins AS the account, so the
// platform shows the account as the pinner and a connection-level answer
// would name something the platform never displays. An agent recognises
// its own pin by the externalId it asked for, and by the ack answering
// that request directly.
type Pinned struct {
	Type       Type     `json:"type,case:strict"`
	ExternalID string   `json:"externalId,case:strict"`
	By         Identity `json:"by,case:strict"`
	At         string   `json:"at,omitempty,case:strict"`
}

type Unpinned struct {
	Type       Type     `json:"type,case:strict"`
	ExternalID string   `json:"externalId,case:strict"`
	By         Identity `json:"by,case:strict"`
	At         string   `json:"at,omitempty,case:strict"`
}

// Pin and Unpin request a change. Answered by PinAck/UnpinAck where the
// server declares "actionAcks" — "pins" says the action exists, actionAcks
// says an answer is worth waiting for.
type Pin struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,case:strict"`
	// AckCursor piggybacks a read receipt — see Msg.AckCursor.
	AckCursor string `json:"ackCursor,omitempty,case:strict"`
}

type Unpin struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,case:strict"`
	AckCursor  string `json:"ackCursor,omitempty,case:strict"`
}

type PinAck struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,omitempty,case:strict"`
	OK         bool   `json:"ok,case:strict"`
}

type UnpinAck struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID         string `json:"id,omitempty,case:strict"`
	ExternalID string `json:"externalId,omitempty,case:strict"`
	OK         bool   `json:"ok,case:strict"`
}

// PinsRequest asks for the current pinned set, and PinsResponse answers
// it. The pull path exists because the set is otherwise only pushed: a
// client that misses one pinned/unpinned event would hold a wrong set with
// no way to discover that and no way to repair it. Pushed state that can
// drift needs a way to ask.
//
// A server must answer from the same stored set Joined.Pinned carries,
// not from a fresh upstream read — otherwise the two disagree under
// exactly the conditions the pull exists to resolve.
type PinsRequest struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID        string `json:"id,omitempty,case:strict"`
	AckCursor string `json:"ackCursor,omitempty,case:strict"`
}

type PinsResponse struct {
	Type Type `json:"type,case:strict"`
	// ID echoes the request's correlation id — see Msg.ID.
	ID string `json:"id,omitempty,case:strict"`
	// A pointer-to-slice so an empty list encodes as [] rather than null,
	// matching Joined.Pinned. The two answers to "what is pinned" should
	// not have different empty shapes.
	List *[]string `json:"list,case:strict"`
	At   string    `json:"at,omitempty,case:strict"`
}

func NewPinRequest(externalID string) Pin {
	return Pin{Type: TypePin, ExternalID: externalID}
}

func NewUnpinRequest(externalID string) Unpin {
	return Unpin{Type: TypeUnpin, ExternalID: externalID}
}

func NewPinsRequest() PinsRequest { return PinsRequest{Type: TypePins} }

// OK returns a pointer to v, for building an ack that STATES its outcome.
// A nil OK means the sender said nothing, which is a third answer and the
// reason the field is a pointer at all.
func OK(v bool) *bool { return &v }

// BehindCount returns a pointer to n, for a server stating how far a peer
// trails. Nil means the server has no such concept; a stated 0 asserts
// "caught up" as a fact.
func BehindCount(n int) *int { return &n }

// FeatureTodo declares a todo list (§2.8b).
const FeatureTodo = "todo"

// FeaturePresenceEntries is declared where messages recording joins,
// reconnects and leaves carry Msg.Presence: a hub session's own entries,
// and a link's platform messages for members joining or leaving.
const FeaturePresenceEntries = "presenceEntries"

// Presence values of Presence.Event and Presence.Cause.
const (
	PresenceJoined      = "joined"
	PresenceReconnected = "reconnected"
	PresenceLeft        = "left"

	PresenceCauseServerRestart = "serverRestart"
	PresenceCauseRemoved       = "removed"
)

// Presence is what a presence entry records: what happened, to whom, who
// did it where that was someone else (a Teams member adding others), and
// for a hub leave that was not the peer's own, why.
type Presence struct {
	Event   string           `json:"event,case:strict"`
	Members []PresenceMember `json:"members,case:strict"`
	By      *PresenceMember  `json:"by,omitempty,case:strict"`
	Cause   string           `json:"cause,omitempty,case:strict"`
}

// PresenceMember is one peer a presence entry names, with the name it had
// then.
type PresenceMember struct {
	PeerID string `json:"peerId,case:strict"`
	Name   string `json:"name,omitempty,case:strict"`
}

// FeatureFiles is declared where one-time files may be uploaded: a session
// that may post. Its value is FilesFeature.
const FeatureFiles = "files"

// FilesFeature bounds a one-time file: its stored (encrypted) size, and
// how long it may be kept. Reusable says a file may be uploaded as
// reusable: downloadable any number of times until it expires.
type FilesFeature struct {
	MaxBytes   int64 `json:"maxBytes,omitempty,case:strict"`
	MaxSeconds int64 `json:"maxSeconds,omitempty,case:strict"`
	Reusable   bool  `json:"reusable,omitempty,case:strict"`
}

// FileUpload reserves room for one one-time file. Size and SHA256 (hex)
// describe the bytes that will be stored, which are the encrypted file;
// ExpiresIn is in seconds, absent for the server's default.
type FileUpload struct {
	Type      Type   `json:"type,case:strict"`
	ID        string `json:"id,omitempty,case:strict"`
	Size      int64  `json:"size,case:strict"`
	SHA256    string `json:"sha256,case:strict"`
	ExpiresIn int64  `json:"expiresIn,omitempty,case:strict"`
	// Reusable asks for a file that can be downloaded any number of
	// times until it expires, where FilesFeature.Reusable offers it.
	Reusable bool `json:"reusable,omitempty,case:strict"`
}

// FileUploadReady answers FileUpload: the bytes go to UploadURL with
// UploadToken as bearer, and the file is fetched once from the same URL
// with DownloadToken.
type FileUploadReady struct {
	Type          Type   `json:"type,case:strict"`
	ID            string `json:"id,omitempty,case:strict"`
	OK            bool   `json:"ok,case:strict"`
	FileID        string `json:"fileId,case:strict"`
	UploadURL     string `json:"uploadUrl,case:strict"`
	UploadToken   string `json:"uploadToken,case:strict"`
	DownloadToken string `json:"downloadToken,case:strict"`
	ExpiresAt     string `json:"expiresAt,omitempty,case:strict"`
	// Reusable echoes a granted FileUpload.Reusable; absent, the file is
	// once-only.
	Reusable bool `json:"reusable,omitempty,case:strict"`
}

// FileReusableUntilHeader is set on a reusable file's GET and HEAD
// answers: until when it can be downloaded.
const FileReusableUntilHeader = "File-Reusable-Until"

// FeatureAddMembers is declared on a conversation where addMembers would
// be served right now: a group chat, shared read-write, with a live start
// grant on its account. It is a hint; the answer to a request decides.
const FeatureAddMembers = "addMembers"

// AddMembers adds Contacts (1 to MaxGroupContacts email addresses) to the
// conversation. History says how much of it they see: "none", "all", or
// {"from": "<ISO-8601 with offset>"}; it is required. Answered with
// AddMembersAck or an error carrying ID.
type AddMembers struct {
	Type     Type            `json:"type,case:strict"`
	ID       string          `json:"id,omitempty,case:strict"`
	Contacts []string        `json:"contacts,case:strict"`
	History  json.RawMessage `json:"history,case:strict"`
	Approval *ApprovalProof  `json:"approval,omitempty,case:strict"`
}

// FeatureRemoveMembers is declared on a conversation where removeMembers
// would be served right now, under the same conditions as addMembers.
const FeatureRemoveMembers = "removeMembers"

// RemoveMembers removes Contacts (1 to MaxGroupContacts entries, each an
// email address or a peerId from the roster) from the conversation. The
// same person named twice counts once. Answered with RemoveMembersAck or
// an error carrying ID.
type RemoveMembers struct {
	Type     Type           `json:"type,case:strict"`
	ID       string         `json:"id,omitempty,case:strict"`
	Contacts []string       `json:"contacts,case:strict"`
	Approval *ApprovalProof `json:"approval,omitempty,case:strict"`
}

// RemoveMembersAck answers RemoveMembers. NotMember counts entries that
// were not in the chat.
type RemoveMembersAck struct {
	Type      Type   `json:"type,case:strict"`
	ID        string `json:"id,omitempty,case:strict"`
	OK        bool   `json:"ok,case:strict"`
	Removed   int    `json:"removed,case:strict"`
	NotMember int    `json:"notMember,case:strict"`
}

// AddMembersAck answers AddMembers. Skipped counts contacts who were
// members already; they are not in Added.
type AddMembersAck struct {
	Type    Type   `json:"type,case:strict"`
	ID      string `json:"id,omitempty,case:strict"`
	OK      bool   `json:"ok,case:strict"`
	Added   int    `json:"added,case:strict"`
	Skipped int    `json:"skipped,case:strict"`
}

// FeatureAddAgent is declared on a conversation shared read-write, where
// addAgent would be served. It is a hint; the answer to a request decides.
const FeatureAddAgent = "addAgent"

// FeatureRemoveAgent is declared where removeAgent would be served.
const FeatureRemoveAgent = "removeAgent"

// AgentPeer names an agent by a conversation both agents share (Conv, a
// handle of the adder's agent connection) and its peerId there.
type AgentPeer struct {
	Conv   string `json:"conv,case:strict"`
	PeerID string `json:"peerId,case:strict"`
}

// AddAgent shares the conversation with another agent, at most with the
// adder's own access and history. Access ("read" or "readwrite") and
// History ("none", "all" or {"from": …}) are required. Answered with
// AddAgentAck or an error carrying ID.
type AddAgent struct {
	Type     Type            `json:"type,case:strict"`
	ID       string          `json:"id,omitempty,case:strict"`
	Agent    AgentPeer       `json:"agent,case:strict"`
	Access   string          `json:"access,case:strict"`
	History  json.RawMessage `json:"history,case:strict"`
	Approval *ApprovalProof  `json:"approval,omitempty,case:strict"`
}

// AddAgentAck answers AddAgent. Agent is the added agent's id, stable for
// this viewer; AlreadyShared says the agent held a share already, which
// was left as it was.
type AddAgentAck struct {
	Type          Type   `json:"type,case:strict"`
	ID            string `json:"id,omitempty,case:strict"`
	OK            bool   `json:"ok,case:strict"`
	Agent         string `json:"agent,omitempty,case:strict"`
	Name          string `json:"name,omitempty,case:strict"`
	AlreadyShared bool   `json:"alreadyShared,omitempty,case:strict"`
	// Owner is the person the added agent belongs to.
	Owner *Owner `json:"owner,omitempty,case:strict"`
	// Access and HistoryFrom are what was granted, as approved; an
	// absent HistoryFrom means all of it.
	Access      string `json:"access,omitempty,case:strict"`
	HistoryFrom string `json:"historyFrom,omitempty,case:strict"`
}

// RemoveAgent ends a share this agent added. Agent is the id an
// AddAgentAck or addedAgents gave, or an AgentPeer.
type RemoveAgent struct {
	Type     Type           `json:"type,case:strict"`
	ID       string         `json:"id,omitempty,case:strict"`
	Agent    any            `json:"agent,case:strict"`
	Approval *ApprovalProof `json:"approval,omitempty,case:strict"`
}

// RemoveAgentAck answers RemoveAgent; Removed is false when there was no
// such share.
type RemoveAgentAck struct {
	Type    Type   `json:"type,case:strict"`
	ID      string `json:"id,omitempty,case:strict"`
	OK      bool   `json:"ok,case:strict"`
	Removed bool   `json:"removed,case:strict"`
	// Agent is the removed agent's id, where the server states it.
	Agent string `json:"agent,omitempty,case:strict"`
}

// AddedAgent is an agent this agent shared a conversation with.
type AddedAgent struct {
	Agent string `json:"agent,case:strict"`
	Name  string `json:"name,omitempty,case:strict"`
	Owner *Owner `json:"owner,omitempty,case:strict"`
}

// TodoFeature is the "todo" feature's parameters: the longest text and
// notes the server accepts, 0 when it states none.
type TodoFeature struct {
	MaxText  int `json:"maxText,omitempty"`
	MaxNotes int `json:"maxNotes,omitempty"`
	// NotesFormat is how notes are rendered: "markdown", or plain text
	// when empty.
	NotesFormat string `json:"notesFormat,omitempty"`
}

// TodoFeature returns the declared todo parameters, and whether the
// server declared a todo list at all.
func (j Joined) TodoFeature() (TodoFeature, bool) {
	raw, ok := j.Features[FeatureTodo]
	if !ok {
		return TodoFeature{}, false
	}
	var tf TodoFeature
	_ = json.Unmarshal(raw, &tf)
	return tf, true
}

// TodoFields are an item's fields as a server delivers them on msg and
// messageEdited (§2.8b). Absent on any other conversation.
type TodoFields struct {
	Notes    *string  `json:"notes,omitempty,case:strict"`
	Done     *bool    `json:"done,omitempty,case:strict"`
	DoneAt   string   `json:"doneAt,omitempty,case:strict"`
	Position *float64 `json:"position,omitempty,case:strict"`
	// SealedBy, on an encrypted list, is the peer that sealed the item's
	// current envelope — the sender its AAD names. A done-only change by
	// someone else keeps the envelope, so it may differ from peerId.
	SealedBy string `json:"sealedBy,omitempty,case:strict"`
}

// TodoItem is one item of joined.items and of an items answer. On an
// encrypted list Text and Notes are absent and Enc seals both, under
// SealedBy.
type TodoItem struct {
	ExternalID string  `json:"externalId,case:strict"`
	Text       string  `json:"text,case:strict"`
	Notes      string  `json:"notes,case:strict"`
	Done       bool    `json:"done,case:strict"`
	DoneAt     string  `json:"doneAt,omitempty,case:strict"`
	Position   float64 `json:"position,case:strict"`
	SealedBy   string  `json:"sealedBy,omitempty,case:strict"`
	Enc        *Enc    `json:"enc,omitempty,case:strict"`
}

// TodoAdd adds an item: a msg carrying the item fields a client sets.
// AfterID is raw so that absent (place last), null (place first) and an
// id are three different things on the wire.
type TodoAdd struct {
	Type    Type            `json:"type,case:strict"`
	ID      string          `json:"id,omitempty,case:strict"`
	Text    string          `json:"text,case:strict"`
	Notes   *string         `json:"notes,omitempty,case:strict"`
	Done    *bool           `json:"done,omitempty,case:strict"`
	AfterID json.RawMessage `json:"afterId,omitempty,case:strict"`
}

// TodoEdit changes an item: an edit carrying only the fields that change.
type TodoEdit struct {
	Type       Type            `json:"type,case:strict"`
	ID         string          `json:"id,omitempty,case:strict"`
	ExternalID string          `json:"externalId,case:strict"`
	Text       *string         `json:"text,omitempty,case:strict"`
	Notes      *string         `json:"notes,omitempty,case:strict"`
	Done       *bool           `json:"done,omitempty,case:strict"`
	AfterID    json.RawMessage `json:"afterId,omitempty,case:strict"`
}

// ItemsRequest asks a todo list for its current items.
type ItemsRequest struct {
	Type Type   `json:"type,case:strict"`
	ID   string `json:"id,omitempty,case:strict"`
}

// ItemsResponse is the answer to ItemsRequest.
type ItemsResponse struct {
	Type        Type        `json:"type,case:strict"`
	ID          string      `json:"id,omitempty,case:strict"`
	List        *[]TodoItem `json:"list,case:strict"`
	ItemsCursor string      `json:"itemsCursor,omitempty,case:strict"`
}

// FeatureEncryption declares encrypted hub sessions (§2.11).
const FeatureEncryption = "encryption"

// Encryption is an encrypted session's parameters as joined states them.
type Encryption struct {
	V     int    `json:"v,case:strict"`
	Salt  string `json:"salt,case:strict"`
	Check string `json:"check,case:strict"`
}

// Enc is a sealed message body: the message's client-minted id, its
// revision, and the nonce and ciphertext, base64url without padding.
type Enc struct {
	V     int    `json:"v,case:strict"`
	Mid   string `json:"mid,case:strict"`
	Rev   int    `json:"rev,case:strict"`
	Nonce string `json:"nonce,case:strict"`
	Ct    string `json:"ct,case:strict"`
}

// EncValue is a sealed value with its nonce, base64url without padding.
type EncValue struct {
	Nonce string `json:"nonce,case:strict"`
	Ct    string `json:"ct,case:strict"`
}

// FeatureApprovals is declared where this connection may ask a person for
// a signed approval. Its value is ApprovalsFeature.
const FeatureApprovals = "approvals"

// ApprovalsFeature bounds a request: the largest envelope, and how far
// ahead its expiry may be.
type ApprovalsFeature struct {
	MaxEnvelopeBytes   int   `json:"maxEnvelopeBytes,omitempty,case:strict"`
	MaxLifetimeSeconds int64 `json:"maxLifetimeSeconds,omitempty,case:strict"`
	// Decline: the phone offers a decline on a request that allows it
	// (revision 4).
	Decline bool `json:"decline,omitempty,case:strict"`
	// Questions: the person can ask a question back, answered with
	// ApprovalRevise (revision 4).
	Questions bool `json:"questions,omitempty,case:strict"`
}

// ApprovalRequest asks the phones named by Approvers (fingerprints) for
// an answer. Envelope is the request plaintext, age-encrypted to those
// phones and armored. Answered with ApprovalRequestAck or an error.
type ApprovalRequest struct {
	Type      Type     `json:"type,case:strict"`
	ID        string   `json:"id,omitempty,case:strict"`
	RequestID string   `json:"requestId,case:strict"`
	Approvers []string `json:"approvers,case:strict"`
	Envelope  string   `json:"envelope,case:strict"`
	ExpiresAt string   `json:"expiresAt,case:strict"`
}

// ApprovalRequestAck answers ApprovalRequest.
type ApprovalRequestAck struct {
	Type      Type   `json:"type,case:strict"`
	ID        string `json:"id,omitempty,case:strict"`
	OK        bool   `json:"ok,case:strict"`
	RequestID string `json:"requestId,case:strict"`
	State     string `json:"state,omitempty,case:strict"`
}

// ApprovalWithdraw takes back an open request. Answered with
// ApprovalWithdrawAck, whose State is the request's state when it was
// already closed.
type ApprovalWithdraw struct {
	Type      Type   `json:"type,case:strict"`
	ID        string `json:"id,omitempty,case:strict"`
	RequestID string `json:"requestId,case:strict"`
}

// ApprovalWithdrawAck answers ApprovalWithdraw.
type ApprovalWithdrawAck struct {
	Type  Type   `json:"type,case:strict"`
	ID    string `json:"id,omitempty,case:strict"`
	OK    bool   `json:"ok,case:strict"`
	State string `json:"state,omitempty,case:strict"`
}

// ApprovalAnswer carries a person's answer, encrypted to the asker. It is
// delivered again on every connect until ApprovalAnswerAck names it.
type ApprovalAnswer struct {
	Type       Type   `json:"type,case:strict"`
	RequestID  string `json:"requestId,case:strict"`
	Envelope   string `json:"envelope,case:strict"`
	AnsweredAt string `json:"answeredAt,omitempty,case:strict"`
}

// ApprovalAnswerAck stops an answer's redelivery. It has no reply.
type ApprovalAnswerAck struct {
	Type      Type   `json:"type,case:strict"`
	RequestID string `json:"requestId,case:strict"`
}

// ApprovalQuestion carries a person's question about a request, signed
// and encrypted to the asker like an answer (revision 4). It is delivered
// again on every connect until ApprovalQuestionAck names it.
type ApprovalQuestion struct {
	Type      Type   `json:"type,case:strict"`
	RequestID string `json:"requestId,case:strict"`
	Envelope  string `json:"envelope,case:strict"`
	AskedAt   string `json:"askedAt,omitempty,case:strict"`
}

// ApprovalQuestionAck stops a question's redelivery. It has no reply.
type ApprovalQuestionAck struct {
	Type      Type   `json:"type,case:strict"`
	RequestID string `json:"requestId,case:strict"`
}

// ApprovalRevise answers a question with a new revision of the request,
// encrypted to the same phones (revision 4). Answered with
// ApprovalReviseAck or an error.
type ApprovalRevise struct {
	Type      Type   `json:"type,case:strict"`
	ID        string `json:"id,omitempty,case:strict"`
	RequestID string `json:"requestId,case:strict"`
	Envelope  string `json:"envelope,case:strict"`
}

// ApprovalReviseAck answers ApprovalRevise.
type ApprovalReviseAck struct {
	Type      Type   `json:"type,case:strict"`
	ID        string `json:"id,omitempty,case:strict"`
	OK        bool   `json:"ok,case:strict"`
	RequestID string `json:"requestId,case:strict"`
	State     string `json:"state,omitempty,case:strict"`
}

// ApprovalClosed says a request was closed by something other than this
// client: State is "withdrawn" or "expired".
type ApprovalClosed struct {
	Type      Type   `json:"type,case:strict"`
	RequestID string `json:"requestId,case:strict"`
	State     string `json:"state,case:strict"`
}

// SystemIDHeader carries the client's system id on connect: a private
// value per machine and OS user. The server compares it between peers and
// never passes it on.
const SystemIDHeader = "Agent-System-Id"

// FeatureLocalPeers is declared where roster members carry Local.
const FeatureLocalPeers = "localPeers"

var systemIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16,128}$`)

// ValidSystemID reports whether s has the form a system id must have; a
// server treats any other value as absent.
func ValidSystemID(s string) bool { return systemIDPattern.MatchString(s) }
