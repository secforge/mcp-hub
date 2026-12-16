package wire

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestJoinedRoundTrip(t *testing.T) {
	j := NewJoined("550e8400-e29b-41d4-a716-446655440000", "", "")
	raw, err := json.Marshal(j)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if got := string(raw); got != `{"type":"joined","peerId":"550e8400-e29b-41d4-a716-446655440000","serverVersion":5}` {
		t.Fatalf("unexpected json: %s", got)
	}
	typ, err := DecodeType(raw)
	if err != nil {
		t.Fatalf("decode type: %v", err)
	}
	if typ != TypeJoined {
		t.Fatalf("got type %q, want %q", typ, TypeJoined)
	}
}

func TestJoinedIncludesNameAndAgePublicKey(t *testing.T) {
	j := NewJoined("550e8400-e29b-41d4-a716-446655440000", "Alice", "age1scdm7mae5t68c9ch0sqfzlusqyflpgxlrgk3zwl44zwl9vvq2guqtdv4fk")
	raw, _ := json.Marshal(j)
	var decoded Joined
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Name != "Alice" || decoded.AgePublicKey != "age1scdm7mae5t68c9ch0sqfzlusqyflpgxlrgk3zwl44zwl9vvq2guqtdv4fk" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestNewJoinedStampsCurrentProtocolVersion(t *testing.T) {
	j := NewJoined("550e8400-e29b-41d4-a716-446655440000", "", "")
	if j.ServerVersion != ProtocolVersion {
		t.Fatalf("got ServerVersion %d, want %d", j.ServerVersion, ProtocolVersion)
	}
}

func TestProtocolVersionIsCurrent(t *testing.T) {
	// Bumped for agent connections: an agent endpoint's first frame is
	// agentJoined, which an older client would read as a broken joined, so
	// the agent endpoint refuses clients below this version. A client/server that doesn't send a
	// version at all is still treated as v1 (see wsserver's clientVersion
	// parsing) — that baseline is unaffected by this bump.
	if ProtocolVersion != 5 {
		t.Fatalf("got ProtocolVersion %d, want 5", ProtocolVersion)
	}
}

func TestBroadcastMsgFields(t *testing.T) {
	m := NewBroadcastMsg("peer-1", "hello", "2026-08-21T10:00:00Z", nil, "", "", nil)
	raw, _ := json.Marshal(m)
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Type != TypeMsg || decoded.PeerID != "peer-1" || decoded.Text != "hello" || decoded.TS != "2026-08-21T10:00:00Z" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestOutgoingMsgHasNoPeerOrTS(t *testing.T) {
	m := NewOutgoingMsg("hi")
	raw, _ := json.Marshal(m)
	if got := string(raw); got != `{"type":"msg","text":"hi"}` {
		t.Fatalf("outgoing msg should omit empty peerId/ts, got: %s", got)
	}
}

func TestOutgoingDirectedMsgHasTo(t *testing.T) {
	m := NewOutgoingDirectedMsg("hi", "peer-2")
	raw, _ := json.Marshal(m)
	if got := string(raw); got != `{"type":"msg","text":"hi","to":"peer-2"}` {
		t.Fatalf("unexpected json: %s", got)
	}
}

func TestDirectedMsgIsMarkedPrivate(t *testing.T) {
	m := NewDirectedMsg("peer-1", "hello", "2026-08-21T10:00:00Z", nil, "", "", nil)
	raw, _ := json.Marshal(m)
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !decoded.Private {
		t.Fatalf("expected Private to be true, got: %+v", decoded)
	}
	if decoded.PeerID != "peer-1" || decoded.Text != "hello" || decoded.TS != "2026-08-21T10:00:00Z" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestBroadcastMsgIsNotPrivate(t *testing.T) {
	m := NewBroadcastMsg("peer-1", "hello", "ts", nil, "", "", nil)
	if m.Private {
		t.Fatal("broadcast messages must not be marked private")
	}
}

func TestRosterMemberIncludesNameAndAgePublicKey(t *testing.T) {
	r := NewRoster([]RosterMember{{PeerID: "peer-1", Name: "Alice",
		AgePublicKey: "age1scdm7mae5t68c9ch0sqfzlusqyflpgxlrgk3zwl44zwl9vvq2guqtdv4fk"}})
	raw, _ := json.Marshal(r)
	var decoded Roster
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Members) != 1 || decoded.Members[0].Name != "Alice" ||
		decoded.Members[0].AgePublicKey != "age1scdm7mae5t68c9ch0sqfzlusqyflpgxlrgk3zwl44zwl9vvq2guqtdv4fk" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

// An empty membership must survive the wire as a list, not as null: the
// receiving side reads "nobody" from an empty list, and null is an
// absence it would have to interpret.
func TestAnEmptyRosterEncodesAsAnEmptyList(t *testing.T) {
	raw, _ := json.Marshal(NewRoster(nil))
	if !strings.Contains(string(raw), `"members":[]`) {
		t.Fatalf("expected an empty list on the wire, got %s", raw)
	}
}

func TestJoinedDecodesTeamsFields(t *testing.T) {
	raw := []byte(`{"type":"joined","peerId":"550e8400-e29b-41d4-a716-446655440000",` +
		`"peerCount":0,"serverVersion":1,` +
		`"canSend":true,"conversationKind":"oneOnOne","topic":"Support chat"}`)
	var j Joined
	if err := json.Unmarshal(raw, &j); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !j.CanSend {
		t.Fatal("expected CanSend true")
	}
	if j.ConversationKind != "oneOnOne" {
		t.Fatalf("got ConversationKind %q", j.ConversationKind)
	}
	if j.Topic == nil || *j.Topic != "Support chat" {
		t.Fatalf("got Topic %v", j.Topic)
	}
}

func TestJoinedOmitsTeamsFieldsWhenUnset(t *testing.T) {
	j := NewJoined("550e8400-e29b-41d4-a716-446655440000", "", "")
	raw, _ := json.Marshal(j)
	for _, field := range []string{"canSend", "conversationKind", "topic"} {
		if strings.Contains(string(raw), field) {
			t.Fatalf("expected %q to be omitted from a plain hub_connect joined, got: %s", field, raw)
		}
	}
}

func TestRosterMemberOmitsEmptyNameAndAgePublicKey(t *testing.T) {
	raw, _ := json.Marshal(NewRoster([]RosterMember{{PeerID: "peer-1"}}))
	if got := string(raw); got != `{"type":"roster","members":[{"peerId":"peer-1"}]}` {
		t.Fatalf("expected empty name/agePublicKey to be omitted, got: %s", got)
	}
}

func TestAckRoundTrip(t *testing.T) {
	a := NewAck("cursor-123")
	raw, err := json.Marshal(a)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if got := string(raw); got != `{"type":"ack","ackCursor":"cursor-123"}` {
		t.Fatalf("unexpected marshal: %s", got)
	}
	var decoded Ack
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.AckCursor != "cursor-123" || (decoded.OK != nil && *decoded.OK) {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestAckDecodesServerReplyWithOK(t *testing.T) {
	raw := []byte(`{"type":"ack","ackCursor":"cursor-9","ok":true}`)
	var a Ack
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if a.AckCursor != "cursor-9" || a.OK == nil || !*a.OK {
		t.Fatalf("unexpected decode: %+v", a)
	}
}

func TestMsgAckCursorRoundTrip(t *testing.T) {
	m := NewOutgoingMsg("hi")
	m.AckCursor = "cursor-1"
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.AckCursor != "cursor-1" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMsgOmitsAckCursorWhenUnset(t *testing.T) {
	raw, _ := json.Marshal(NewOutgoingMsg("hi"))
	if strings.Contains(string(raw), "ackCursor") {
		t.Fatalf("expected ackCursor to be omitted when unset, got: %s", raw)
	}
}

func TestMsgAttachmentsRoundTrip(t *testing.T) {
	m := NewOutgoingMsg("a picture")
	m.Attachments = []Attachment{{ContentType: "image/png", ContentBytes: "aGVsbG8="}}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Attachments) != 1 || decoded.Attachments[0].ContentType != "image/png" ||
		decoded.Attachments[0].ContentBytes != "aGVsbG8=" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMsgOmitsAttachmentsWhenUnset(t *testing.T) {
	raw, _ := json.Marshal(NewOutgoingMsg("hi"))
	if strings.Contains(string(raw), "attachments") {
		t.Fatalf("expected attachments to be omitted when unset, got: %s", raw)
	}
}

func TestAttachmentIsReference(t *testing.T) {
	inline := Attachment{ContentType: "image/png", ContentBytes: "aGVsbG8="}
	if inline.IsReference() {
		t.Fatal("expected an inline attachment (contentBytes set) to not be a reference")
	}
	ref := Attachment{Token: "att-3142", ContentType: "image/webp"}
	if !ref.IsReference() {
		t.Fatal("expected a token-only attachment to be a reference")
	}
	empty := Attachment{}
	if empty.IsReference() {
		t.Fatal("expected a zero-value attachment to not be a reference")
	}
}

func TestAttachmentRequestDataRoundTrip(t *testing.T) {
	req := NewAttachmentRequest("att-3142")
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decodedReq AttachmentRequest
	if err := json.Unmarshal(raw, &decodedReq); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decodedReq.Type != TypeAttachment || decodedReq.Token != "att-3142" {
		t.Fatalf("unexpected round trip: %+v", decodedReq)
	}

	data := AttachmentData{
		Type: TypeAttachmentData, Token: "att-3142", Name: "shot.png",
		ContentType: "image/webp", ContentBytes: "aGVsbG8=",
	}
	raw, err = json.Marshal(data)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decodedData AttachmentData
	if err := json.Unmarshal(raw, &decodedData); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decodedData != data {
		t.Fatalf("unexpected round trip: got %+v, want %+v", decodedData, data)
	}
}

func TestEditWithAttachmentsRoundTrip(t *testing.T) {
	attachments := []Attachment{{ContentType: "image/png", ContentBytes: "aGVsbG8="}}
	e := NewEditRequest("ext-1", "corrected", attachments, "", "", nil)
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Edit
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Attachments) != 1 || decoded.Attachments[0].ContentType != "image/png" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestReadFileAttachmentAcceptsNonImageType(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/report.pdf"
	if err := os.WriteFile(path, []byte("%PDF-1.4 fake content"), 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}
	attachments, err := ReadFileAttachment(path)
	if err != nil {
		t.Fatalf("ReadFileAttachment: %v", err)
	}
	if len(attachments) != 1 || attachments[0].ContentType != "application/pdf" || attachments[0].Name != "report.pdf" {
		t.Fatalf("unexpected attachment: %+v", attachments)
	}
}

func TestReadFileAttachmentFallsBackToOctetStreamForUnknownExt(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/data.xyzunknown"
	if err := os.WriteFile(path, []byte("raw bytes"), 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}
	attachments, err := ReadFileAttachment(path)
	if err != nil {
		t.Fatalf("ReadFileAttachment: %v", err)
	}
	if len(attachments) != 1 || attachments[0].ContentType != "application/octet-stream" {
		t.Fatalf("unexpected attachment: %+v", attachments)
	}
}

func TestReadFileAttachmentRejectsOversizedFile(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/big.bin"
	if err := os.WriteFile(path, make([]byte, MaxAttachmentRawBytes+1), 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}
	if _, err := ReadFileAttachment(path); err == nil {
		t.Fatal("expected an error for an oversized file")
	}
}

func TestReadFileAttachmentEmptyPathIsNoop(t *testing.T) {
	attachments, err := ReadFileAttachment("")
	if err != nil || attachments != nil {
		t.Fatalf("expected (nil, nil) for an empty path, got (%+v, %v)", attachments, err)
	}
}

func TestNewFileAttachmentFromDataAcceptsAnyContentType(t *testing.T) {
	data := base64.StdEncoding.EncodeToString([]byte("hello"))
	attachments, err := NewFileAttachmentFromData(data, "application/pdf", "report.pdf")
	if err != nil {
		t.Fatalf("NewFileAttachmentFromData: %v", err)
	}
	if len(attachments) != 1 || attachments[0].ContentType != "application/pdf" ||
		attachments[0].Name != "report.pdf" || attachments[0].ContentBytes != data {
		t.Fatalf("unexpected attachment: %+v", attachments)
	}
}

func TestNewFileAttachmentFromDataDefaultsContentType(t *testing.T) {
	data := base64.StdEncoding.EncodeToString([]byte("hello"))
	attachments, err := NewFileAttachmentFromData(data, "", "")
	if err != nil {
		t.Fatalf("NewFileAttachmentFromData: %v", err)
	}
	if len(attachments) != 1 || attachments[0].ContentType != "application/octet-stream" {
		t.Fatalf("unexpected attachment: %+v", attachments)
	}
}

func TestNewFileAttachmentFromDataRejectsOversizedData(t *testing.T) {
	data := base64.StdEncoding.EncodeToString(make([]byte, MaxAttachmentRawBytes+1))
	if _, err := NewFileAttachmentFromData(data, "application/octet-stream", ""); err == nil {
		t.Fatal("expected an error for oversized data")
	}
}

func TestMsgReplyToRoundTrip(t *testing.T) {
	m := NewOutgoingMsg("reply text")
	m.ReplyTo = "1788356170987"
	m.ReplyPreview = "GT-158 pending item 2/3"
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.ReplyTo != "1788356170987" || decoded.ReplyPreview != "GT-158 pending item 2/3" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMsgOmitsReplyToWhenUnset(t *testing.T) {
	raw, _ := json.Marshal(NewOutgoingMsg("hi"))
	if strings.Contains(string(raw), "replyTo") || strings.Contains(string(raw), "replyPreview") {
		t.Fatalf("expected replyTo/replyPreview to be omitted when unset, got: %s", raw)
	}
}

func TestMessageEditedReplyToRoundTrip(t *testing.T) {
	m := MessageEdited{
		Type: TypeMessageEdited, ExternalID: "ext-1", Text: "corrected",
		ReplyTo: "1788356170987", ReplyPreview: "GT-158 pending item 2/3",
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded MessageEdited
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.ReplyTo != "1788356170987" || decoded.ReplyPreview != "GT-158 pending item 2/3" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMsgMentionsRoundTrip(t *testing.T) {
	m := NewOutgoingMsg("hi @alice")
	m.Mentions = []Mention{{Name: "Alice", ID: "dir-uuid-1"}, {ID: "dir-uuid-2"}}
	m.MentionedMe = true
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Mentions) != 2 || decoded.Mentions[0].Name != "Alice" || decoded.Mentions[0].ID != "dir-uuid-1" ||
		decoded.Mentions[1].Name != "" || decoded.Mentions[1].ID != "dir-uuid-2" || !decoded.MentionedMe {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMsgOmitsMentionsWhenUnset(t *testing.T) {
	raw, _ := json.Marshal(NewOutgoingMsg("hi"))
	if strings.Contains(string(raw), "mentions") || strings.Contains(string(raw), "mentionedMe") {
		t.Fatalf("expected mentions/mentionedMe to be omitted when unset, got: %s", raw)
	}
}

// TestOutgoingMentionRoundTrip covers the client->server outbound-mentions
// extension's own fields (PeerID, Text) — TestMsgMentionsRoundTrip above
// only exercises the server->client decode shape (Name/ID).
func TestOutgoingMentionRoundTrip(t *testing.T) {
	m := NewOutgoingMsg("hi @Steffen")
	m.Mentions = []Mention{{PeerID: "550e8400-e29b-41d4-a716-446655440000", Text: "@Steffen"}}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Mentions) != 1 || decoded.Mentions[0].PeerID != "550e8400-e29b-41d4-a716-446655440000" ||
		decoded.Mentions[0].Text != "@Steffen" || decoded.Mentions[0].ID != "" || decoded.Mentions[0].Name != "" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestEditRequestMentionsRoundTrip(t *testing.T) {
	e := NewEditRequest("ext-1", "corrected @Steffen", nil, "", "", []Mention{{Name: "Steffen"}})
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Edit
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Mentions) != 1 || decoded.Mentions[0].Name != "Steffen" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestEditRequestOmitsMentionsWhenUnset(t *testing.T) {
	raw, _ := json.Marshal(NewEditRequest("ext-1", "corrected", nil, "", "", nil))
	if strings.Contains(string(raw), "mentions") {
		t.Fatalf("expected mentions to be omitted when unset, got: %s", raw)
	}
}

func TestMessageEditedMentionsRoundTrip(t *testing.T) {
	m := MessageEdited{
		Type: TypeMessageEdited, ExternalID: "ext-1", Text: "corrected @bob",
		Mentions: []Mention{{Name: "Bob", ID: "dir-uuid-3"}}, MentionedMe: true,
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded MessageEdited
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Mentions) != 1 || decoded.Mentions[0].ID != "dir-uuid-3" || !decoded.MentionedMe {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMessageAfterCursorRoundTrip(t *testing.T) {
	raw, err := json.Marshal(NewMessageAfterCursor("cursor-1"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded MessageAfter
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Type != TypeMessageAfter || decoded.Cursor != "cursor-1" || decoded.At != "" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
	if strings.Contains(string(raw), `"at"`) {
		t.Fatalf("expected at to be omitted when unset, got: %s", raw)
	}
}

func TestMessageAfterAtRoundTrip(t *testing.T) {
	raw, err := json.Marshal(NewMessageAfterAt("2026-09-04T13:00:00Z"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded MessageAfter
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Type != TypeMessageAfter || decoded.At != "2026-09-04T13:00:00Z" || decoded.Cursor != "" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
	if strings.Contains(string(raw), `"cursor"`) {
		t.Fatalf("expected cursor to be omitted when unset, got: %s", raw)
	}
}

func TestNoMoreMessagesRoundTrip(t *testing.T) {
	raw, err := json.Marshal(NewNoMoreMessages(Anchor{Cursor: "cursor-1"}))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded NoMoreMessages
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Type != TypeNoMoreMessages || decoded.Answers == nil || decoded.Answers.Cursor != "cursor-1" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMsgAnswersRoundTrip(t *testing.T) {
	m := NewOutgoingMsg("hi")
	m.Answers = &Anchor{Cursor: "cursor-1"}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Answers == nil || decoded.Answers.Cursor != "cursor-1" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMsgOmitsAnswersWhenUnset(t *testing.T) {
	raw, _ := json.Marshal(NewOutgoingMsg("hi"))
	if strings.Contains(string(raw), "answers") {
		t.Fatalf("expected answers to be omitted when unset, got: %s", raw)
	}
}

func TestJoinedBehindRoundTrip(t *testing.T) {
	j := NewJoined("peer-1", "", "")
	j.Behind = BehindCount(3)
	j.BehindSince = "2026-09-01T09:12:00Z"
	raw, err := json.Marshal(j)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Joined
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Behind == nil || *decoded.Behind != 3 || decoded.BehindSince != "2026-09-01T09:12:00Z" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestJoinedOmitsBehindWhenZero(t *testing.T) {
	raw, _ := json.Marshal(NewJoined("peer-1", "", ""))
	if strings.Contains(string(raw), "behind") {
		t.Fatalf("expected behind/behindSince to be omitted when unset, got: %s", raw)
	}
}

func TestMsgFormatRoundTrip(t *testing.T) {
	m := NewOutgoingMsg("<b>hi</b>")
	m.Format = "html"
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Format != "html" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMsgOmitsFormatWhenUnset(t *testing.T) {
	raw, _ := json.Marshal(NewOutgoingMsg("hi"))
	if strings.Contains(string(raw), "format") {
		t.Fatalf("expected format to be omitted when unset, got: %s", raw)
	}
}

func TestEditFormatRoundTrip(t *testing.T) {
	e := NewEditRequest("ext-1", "<b>corrected</b>", nil, "html", "", nil)
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Edit
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Format != "html" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMessageEditedFormatRoundTrip(t *testing.T) {
	m := MessageEdited{Type: TypeMessageEdited, ExternalID: "ext-1", Text: "<b>x</b>", Format: "html"}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded MessageEdited
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Format != "html" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestEditOmitsAttachmentsWhenUnset(t *testing.T) {
	raw, _ := json.Marshal(NewEditRequest("ext-1", "corrected", nil, "", "", nil))
	if strings.Contains(string(raw), "attachments") {
		t.Fatalf("expected attachments to be omitted when unset, got: %s", raw)
	}
}

func TestMessageEditedAttachmentsRoundTrip(t *testing.T) {
	m := MessageEdited{
		Type: TypeMessageEdited, ExternalID: "ext-1", Text: "corrected",
		Attachments: []Attachment{{Token: "att-3142", ContentType: "image/webp", Kind: "image"}},
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded MessageEdited
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Attachments) != 1 || !decoded.Attachments[0].IsReference() {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestReactionEditDeleteCarryAckCursor(t *testing.T) {
	r := NewReactionRequest("ext-1", "thumbsup", "add")
	r.AckCursor = "cursor-r"
	if raw, _ := json.Marshal(r); !strings.Contains(string(raw), `"ackCursor":"cursor-r"`) {
		t.Fatalf("expected Reaction to carry ackCursor, got: %s", raw)
	}

	e := NewEditRequest("ext-1", "new text", nil, "", "", nil)
	e.AckCursor = "cursor-e"
	if raw, _ := json.Marshal(e); !strings.Contains(string(raw), `"ackCursor":"cursor-e"`) {
		t.Fatalf("expected Edit to carry ackCursor, got: %s", raw)
	}

	d := NewDeleteRequest("ext-1")
	d.AckCursor = "cursor-d"
	if raw, _ := json.Marshal(d); !strings.Contains(string(raw), `"ackCursor":"cursor-d"`) {
		t.Fatalf("expected Delete to carry ackCursor, got: %s", raw)
	}
}

func TestMsgHistoricalFlagRoundTrip(t *testing.T) {
	m := NewBroadcastMsg("peer-1", "hi", "2026-01-01T00:00:00Z", nil, "", "", nil)
	m.Historical = true
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !decoded.Historical {
		t.Fatalf("expected historical:true to round-trip, got: %s", raw)
	}
}

func TestMsgOmitsHistoricalWhenFalse(t *testing.T) {
	raw, _ := json.Marshal(NewBroadcastMsg("peer-1", "hi", "2026-01-01T00:00:00Z", nil, "", "", nil))
	if got := string(raw); strings.Contains(got, "historical") {
		t.Fatalf("expected historical:false to be omitted, got: %s", got)
	}
}

func TestErrorCodeAndRetryableRoundTrip(t *testing.T) {
	e := Error{Type: TypeError, Message: "this link has been revoked", Code: "revoked", Retryable: false}
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Error
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Code != "revoked" || decoded.Retryable != false {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestNewErrorOmitsCodeAndRetryable(t *testing.T) {
	raw, _ := json.Marshal(NewError("plain error"))
	if got := string(raw); got != `{"type":"error","message":"plain error"}` {
		t.Fatalf("expected code/retryable to be omitted for a plain error, got: %s", got)
	}
}

func TestMsgExternalIDAndOwnRoundTrip(t *testing.T) {
	m := NewBroadcastMsg("peer-1", "hi", "2026-01-01T00:00:00Z", nil, "", "", nil)
	m.ExternalID = "ext-1"
	m.Own = true
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.ExternalID != "ext-1" || !decoded.Own {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMsgOmitsExternalIDAndOwnWhenUnset(t *testing.T) {
	raw, _ := json.Marshal(NewBroadcastMsg("peer-1", "hi", "2026-01-01T00:00:00Z", nil, "", "", nil))
	if got := string(raw); strings.Contains(got, "externalId") || strings.Contains(got, "own") {
		t.Fatalf("expected externalId/own to be omitted, got: %s", got)
	}
}

func TestReactionChangedRoundTrip(t *testing.T) {
	raw := []byte(`{"type":"reactionChanged","externalId":"ext-1","peerId":"550e8400-e29b-41d4-a716-446655440000",` +
		`"reaction":"👍","label":"Like","action":"add","ts":"2026-01-01T00:00:00Z","own":true}`)
	var r ReactionChanged
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if r.ExternalID != "ext-1" || r.PeerID != "550e8400-e29b-41d4-a716-446655440000" ||
		r.Reaction != "👍" || r.Label != "Like" || r.Action != "add" || !r.Own {
		t.Fatalf("unexpected decode: %+v", r)
	}
	typ, err := DecodeType(raw)
	if err != nil || typ != TypeReactionChanged {
		t.Fatalf("expected type %q, got %q (err=%v)", TypeReactionChanged, typ, err)
	}
}

func TestReactionChangedOmitsPeerIDWhenUnattributed(t *testing.T) {
	r := ReactionChanged{Type: TypeReactionChanged, ExternalID: "ext-1", Reaction: "👀", Label: "Eyes", Action: "remove"}
	raw, _ := json.Marshal(r)
	if got := string(raw); strings.Contains(got, "peerId") {
		t.Fatalf("expected an unattributed reactionChanged to omit peerId, got: %s", got)
	}
}

func TestMessageEditedRoundTrip(t *testing.T) {
	raw := []byte(`{"type":"messageEdited","externalId":"ext-1","text":"corrected text","ts":"2026-01-01T00:00:00Z"}`)
	var m MessageEdited
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if m.ExternalID != "ext-1" || m.Text != "corrected text" || m.Own {
		t.Fatalf("unexpected decode: %+v", m)
	}
	typ, err := DecodeType(raw)
	if err != nil || typ != TypeMessageEdited {
		t.Fatalf("expected type %q, got %q (err=%v)", TypeMessageEdited, typ, err)
	}
}

func TestMsgCursorRoundTrip(t *testing.T) {
	m := NewBroadcastMsg("peer-1", "hi", "2026-01-01T00:00:00Z", nil, "", "", nil)
	m.Cursor = "cursor-123"
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Msg
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Cursor != "cursor-123" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
}

func TestMsgOmitsCursorWhenUnset(t *testing.T) {
	raw, _ := json.Marshal(NewBroadcastMsg("peer-1", "hi", "2026-01-01T00:00:00Z", nil, "", "", nil))
	if got := string(raw); strings.Contains(got, "cursor") {
		t.Fatalf("expected cursor to be omitted when unset, got: %s", got)
	}
}

func TestDeleteRequestRoundTrip(t *testing.T) {
	d := NewDeleteRequest("ext-1")
	raw, err := json.Marshal(d)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Delete
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.ExternalID != "ext-1" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
	typ, err := DecodeType(raw)
	if err != nil || typ != TypeDelete {
		t.Fatalf("expected type %q, got %q (err=%v)", TypeDelete, typ, err)
	}
}

func TestDeleteAckRoundTrip(t *testing.T) {
	raw := []byte(`{"type":"deleteAck","externalId":"ext-1","ok":true}`)
	var a DeleteAck
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if a.ExternalID != "ext-1" || !a.OK {
		t.Fatalf("unexpected decode: %+v", a)
	}
	typ, err := DecodeType(raw)
	if err != nil || typ != TypeDeleteAck {
		t.Fatalf("expected type %q, got %q (err=%v)", TypeDeleteAck, typ, err)
	}
}

func TestMessageDeletedRoundTrip(t *testing.T) {
	raw := []byte(`{"type":"messageDeleted","externalId":"ext-1","cursor":"cursor-1","ts":"2026-01-01T00:00:00Z","own":true}`)
	var d MessageDeleted
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if d.ExternalID != "ext-1" || d.Cursor != "cursor-1" || !d.Own {
		t.Fatalf("unexpected decode: %+v", d)
	}
	typ, err := DecodeType(raw)
	if err != nil || typ != TypeMessageDeleted {
		t.Fatalf("expected type %q, got %q (err=%v)", TypeMessageDeleted, typ, err)
	}
}

func TestReactionRequestRoundTrip(t *testing.T) {
	r := NewReactionRequest("ext-1", "👍", "add")
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Reaction
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.ExternalID != "ext-1" || decoded.Reaction != "👍" || decoded.Action != "add" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
	typ, err := DecodeType(raw)
	if err != nil || typ != TypeReaction {
		t.Fatalf("expected type %q, got %q (err=%v)", TypeReaction, typ, err)
	}
}

func TestEditRequestRoundTrip(t *testing.T) {
	e := NewEditRequest("ext-1", "corrected", nil, "", "", nil)
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Edit
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.ExternalID != "ext-1" || decoded.Text != "corrected" {
		t.Fatalf("unexpected round trip: %+v", decoded)
	}
	typ, err := DecodeType(raw)
	if err != nil || typ != TypeEdit {
		t.Fatalf("expected type %q, got %q (err=%v)", TypeEdit, typ, err)
	}
}

func TestReactionAckRoundTrip(t *testing.T) {
	raw := []byte(`{"type":"reactionAck","externalId":"ext-1","reaction":"👍","action":"add","ok":true}`)
	var a ReactionAck
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if a.ExternalID != "ext-1" || a.Reaction != "👍" || a.Action != "add" || !a.OK {
		t.Fatalf("unexpected decode: %+v", a)
	}
	typ, err := DecodeType(raw)
	if err != nil || typ != TypeReactionAck {
		t.Fatalf("expected type %q, got %q (err=%v)", TypeReactionAck, typ, err)
	}
}

func TestEditAckRoundTrip(t *testing.T) {
	raw := []byte(`{"type":"editAck","externalId":"ext-1","ok":true}`)
	var a EditAck
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if a.ExternalID != "ext-1" || !a.OK {
		t.Fatalf("unexpected decode: %+v", a)
	}
	typ, err := DecodeType(raw)
	if err != nil || typ != TypeEditAck {
		t.Fatalf("expected type %q, got %q (err=%v)", TypeEditAck, typ, err)
	}
}

func TestSendAckRoundTrip(t *testing.T) {
	raw := []byte(`{"type":"sendAck","externalId":"1787840750161","ok":true}`)
	var a SendAck
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if a.ExternalID != "1787840750161" || !a.OK {
		t.Fatalf("unexpected decode: %+v", a)
	}
	typ, err := DecodeType(raw)
	if err != nil || typ != TypeSendAck {
		t.Fatalf("expected type %q, got %q (err=%v)", TypeSendAck, typ, err)
	}
}

func TestDecodeTypeError(t *testing.T) {
	if _, err := DecodeType([]byte("not json")); err == nil {
		t.Fatal("expected error decoding invalid json")
	}
}

func TestIsValidID(t *testing.T) {
	cases := []struct {
		id   string
		want bool
	}{
		{"550e8400-e29b-41d4-a716-446655440000", true},
		{"not-a-uuid", false},
		{"", false},
		{"../../../../etc/passwd", false},
		{"550e8400e29b41d4a716446655440000", false}, // missing dashes
	}
	for _, c := range cases {
		if got := IsValidID(c.id); got != c.want {
			t.Errorf("IsValidID(%q) = %v, want %v", c.id, got, c.want)
		}
	}
}

// TestAnOversizedAttachmentIsRefusedWithoutReadingItAll is Codex's
// finding, 2026-09-19: the size check ran after os.ReadFile had already
// read the whole file, so refusing a mistyped path naming a very large
// file cost the memory to hold it first.
func TestAnOversizedAttachmentIsRefusedWithoutReadingItAll(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "big.png")
	// One byte over the cap is the exact boundary the check has to make.
	if err := os.WriteFile(path, make([]byte, MaxAttachmentRawBytes+1), 0o600); err != nil {
		t.Fatalf("writing the oversized file: %v", err)
	}
	if _, err := ReadAttachmentFile(path); err == nil {
		t.Fatal("expected a file one byte over the cap to be refused")
	}

	// And exactly at the cap is still accepted: a bound that also refuses
	// the largest legal file is a different bound.
	atCap := filepath.Join(dir, "atcap.png")
	if err := os.WriteFile(atCap, make([]byte, MaxAttachmentRawBytes), 0o600); err != nil {
		t.Fatalf("writing the at-cap file: %v", err)
	}
	if _, err := ReadAttachmentFile(atCap); err != nil {
		t.Fatalf("a file of exactly the cap must still be sendable: %v", err)
	}
}

// A path that is not a regular file has no size to stat and never ends.
// os.ReadFile on it does not return; a bounded read does.
func TestAnEndlessAttachmentPathDoesNotHangTheSend(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no fifos here")
	}
	dir := t.TempDir()
	fifo := filepath.Join(dir, "endless.bin")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Skipf("could not create a fifo: %v", err)
	}
	// A writer that never stops, closed when the test ends.
	stop := make(chan struct{})
	go func() {
		f, err := os.OpenFile(fifo, os.O_WRONLY, 0o600)
		if err != nil {
			return
		}
		defer f.Close()
		buf := make([]byte, 1<<20)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := f.Write(buf); err != nil {
				return
			}
		}
	}()
	defer close(stop)

	done := make(chan error, 1)
	go func() {
		_, err := ReadFileAttachment(fifo)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an endless path to be refused for size, not accepted")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("reading an endless path never returned: the size check cannot be reached by " +
			"reading the whole file first")
	}
}

// TestTheWireIsReadCaseSensitively is the guard on a BUILD SETTING, and
// it fails rather than skips when that setting is missing, because the
// failure it prevents is silent.
//
// chat-relay found, 2026-09-19, that its server had spelled attachment
// references PascalCase on the live path and camelCase on the history
// path for as long as hub attachments had existed. Nothing failed and
// this client could not have reported it: Go's encoding/json matches
// field names case-insensitively, so it read both spellings happily. Two
// tolerant readers on one wire means neither side's tests constrain the
// spelling at all, and what eventually caught it was a human printing a
// frame while adding an unrelated field.
//
// Every wire field is tagged `case:strict`, which encoding/json honours
// only when the binary is built with GOEXPERIMENT=jsonv2. Without that
// the tags are parsed and ignored — the tolerant behaviour returns, and
// nothing anywhere says so. Hence this test: build and test with
//
//	GOEXPERIMENT=jsonv2 go test ./...
//
// Unknown fields stay ALLOWED, deliberately. A server adding a field an
// older client has never heard of is how this protocol is meant to grow
// — that is exactly how `size` arrived — so rejecting unknown names
// would trade a spelling bug for a compatibility one.
func TestTheWireIsReadCaseSensitively(t *testing.T) {
	var m Msg
	if err := json.Unmarshal([]byte(`{"Text":"wrong spelling"}`), &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if m.Text != "" {
		t.Fatal("a wire field was matched case-insensitively: this binary was built without " +
			"GOEXPERIMENT=jsonv2, so every `case:strict` tag on the wire is being ignored and a " +
			"server could rename a field by its capitalisation without anything here noticing. " +
			"Build and test with GOEXPERIMENT=jsonv2.")
	}

	// The agreed spelling still reads, or the tags would have made the
	// wire unreadable rather than strict.
	var ok Msg
	if err := json.Unmarshal([]byte(`{"text":"right spelling"}`), &ok); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if ok.Text != "right spelling" {
		t.Fatalf("the agreed spelling must still read, got %q", ok.Text)
	}

	// And a field this client has never heard of is still accepted: that
	// is how the protocol grows.
	var future Msg
	if err := json.Unmarshal([]byte(`{"text":"hello","somethingAddedLater":42}`), &future); err != nil {
		t.Fatalf("an unknown field must not be an error, got: %v", err)
	}
	if future.Text != "hello" {
		t.Fatalf("an unknown field must not stop the known ones reading, got %q", future.Text)
	}
}

// An image sent by path carries its file name, as a file sent by path
// does: a receiver otherwise shows a nameless "file".
func TestAnImageAttachmentCarriesItsFileName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "chart.png")
	if err := os.WriteFile(path, []byte("\x89PNG\r\n\x1a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := ReadAttachmentFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 1 || a[0].Name != "chart.png" {
		t.Fatalf("got %+v", a)
	}
}

func TestValidSystemID(t *testing.T) {
	for s, want := range map[string]bool{
		strings.Repeat("a", 15):  false,
		strings.Repeat("a", 16):  true,
		strings.Repeat("A", 128): true,
		strings.Repeat("a", 129): false,
		"abcdefgh/ijklmnopq":     false,
		"abcd_efgh-ijklmnop":     true,
	} {
		if got := ValidSystemID(s); got != want {
			t.Errorf("ValidSystemID(%q) = %v, want %v", s, got, want)
		}
	}
}
