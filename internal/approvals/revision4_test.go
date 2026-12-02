package approvals

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

// Revision 4 (chat-relay docs/approvals-wire.adoc, 2026-12-02): the person
// can always decline, and can ask the agent a question before answering.

// signedFor signs a statement for a request built by edit, with prefix.
func signedFor(t *testing.T, edit func(*Request), prefix string, body func(Key, []byte) any) (string, string, []byte, []Key) {
	t.Helper()
	v := loadVectors(t)
	key, err := ParseKeyLine(v.KeyLine)
	if err != nil {
		t.Fatal(err)
	}
	seed, _ := hex.DecodeString(v.Seed)
	rq := Request{Asker: Asker{AgeRecipient: key.AgeRecipient, Name: "finance"},
		Choices: []string{"yes", "no"}, CreatedAt: "2026-11-23T07:00:00Z",
		ExpiresAt: "2026-11-23T08:00:00Z", RequestID: "req-00000004", Text: "Pay?", V: 1}
	edit(&rq)
	request, err := rq.Encode()
	if err != nil {
		t.Fatal(err)
	}
	statement, err := json.Marshal(body(key, request))
	if err != nil {
		t.Fatal(err)
	}
	sig := b64.EncodeToString(ed25519.Sign(ed25519.NewKeyFromSeed(seed), append([]byte(prefix), statement...)))
	return string(statement), sig, request, []Key{key}
}

func answerBody(answer, text string) func(Key, []byte) any {
	return func(k Key, request []byte) any {
		return Statement{Answer: answer, Approver: Approver{Label: k.Label, SignKey: k.SignKey},
			Asker: Asker{AgeRecipient: k.AgeRecipient, Name: "finance"}, ExpiresAt: "2026-11-23T08:00:00Z",
			RequestHash: Hash(request), RequestID: "req-00000004", SignedAt: "2026-11-23T07:02:00Z", Text: text, V: 1}
	}
}

func questionBody(text string) func(Key, []byte) any {
	return func(k Key, request []byte) any {
		return Question{Approver: Approver{Label: k.Label, SignKey: k.SignKey},
			Asker: Asker{AgeRecipient: k.AgeRecipient, Name: "finance"}, ExpiresAt: "2026-11-23T08:00:00Z",
			RequestHash: Hash(request), RequestID: "req-00000004", SignedAt: "2026-11-23T07:02:00Z", Text: text, V: 1}
	}
}

func TestADeclineIsTakenOnlyWhereTheRequestAllowsIt(t *testing.T) {
	allow := func(r *Request) { r.Decline = true }
	st, _, reason := Check(signedFor(t, allow, SigningPrefix, answerBody(Declined, "not now")))
	if reason != "" || AnswerText(st) != `DECLINED, reason: "not now"` {
		t.Fatalf("got %q, %s", reason, AnswerText(st))
	}
	if st, _, reason := Check(signedFor(t, allow, SigningPrefix, answerBody(Declined, ""))); reason != "" || AnswerText(st) != "DECLINED" {
		t.Fatalf("without a reason: %q, %s", reason, AnswerText(st))
	}
	if _, _, reason := Check(signedFor(t, func(*Request) {}, SigningPrefix, answerBody(Declined, ""))); reason != NotOffered {
		t.Fatalf("without decline in the request: %q", reason)
	}
	if ValidateChoices([]string{"yes", Declined}) == nil {
		t.Fatal(`"declined" accepted as a choice`)
	}
}

func TestAQuestionVerifiesOnlyUnderItsOwnPrefix(t *testing.T) {
	none := func(*Request) {}
	q, _, reason := CheckQuestion(signedFor(t, none, QuestionPrefix, questionBody("Which one?")))
	if reason != "" || q.Text != "Which one?" {
		t.Fatalf("question: %q %+v", reason, q)
	}
	if _, _, reason := CheckQuestion(signedFor(t, none, SigningPrefix, questionBody("Which one?"))); reason != BadSignature {
		t.Fatalf("a question signed as an answer: %q", reason)
	}
	if _, _, reason := Check(signedFor(t, none, QuestionPrefix, answerBody("yes", ""))); reason != BadSignature {
		t.Fatalf("an answer signed as a question: %q", reason)
	}
	if _, _, reason := CheckQuestion(signedFor(t, none, QuestionPrefix, questionBody(""))); reason != Malformed {
		t.Fatalf("an empty question: %q", reason)
	}
}

func TestARevisionCarriesItsFieldsTogether(t *testing.T) {
	ok := func(r *Request) { r.Rev, r.InReplyTo, r.RevisedAt = 2, "abc", "2026-11-23T07:05:00Z" }
	if _, _, reason := Check(signedFor(t, ok, SigningPrefix, answerBody("yes", ""))); reason != "" {
		t.Fatalf("revision 2: %q", reason)
	}
	for name, bad := range map[string]func(*Request){
		"rev 1":             func(r *Request) { r.Rev, r.InReplyTo, r.RevisedAt = 1, "abc", "2026-11-23T07:05:00Z" },
		"no inReplyTo":      func(r *Request) { r.Rev, r.RevisedAt = 2, "2026-11-23T07:05:00Z" },
		"no revisedAt":      func(r *Request) { r.Rev, r.InReplyTo = 2, "abc" },
		"inReplyTo, no rev": func(r *Request) { r.InReplyTo = "abc" },
	} {
		if _, _, reason := Check(signedFor(t, bad, SigningPrefix, answerBody("yes", ""))); reason != MalformedRequest {
			t.Errorf("%s: %q", name, reason)
		}
	}
}

// revision4Vectors are chat-relay's revision 4 vectors, from the
// "revision4" key of the same file.
type revision4Vectors struct {
	Revision4 struct {
		Declinable struct {
			Exact string `json:"exact"`
			Hash  string `json:"hash"`
		} `json:"declinable"`
		Decline struct {
			Statement string `json:"statement"`
			Signature string `json:"signature"`
		} `json:"decline"`
		Question struct {
			Statement     string `json:"statement"`
			Signature     string `json:"signature"`
			StatementHash string `json:"statementHash"`
			SignedBytes   string `json:"signedBytesBase64url"`
		} `json:"question"`
		Revised struct {
			Exact string `json:"exact"`
			Hash  string `json:"hash"`
		} `json:"revised"`
		AnswerToRevised struct {
			Statement string `json:"statement"`
			Signature string `json:"signature"`
		} `json:"answerToRevised"`
		Negatives []struct {
			Case      string `json:"case"`
			Request   string `json:"request"`
			Statement string `json:"statement"`
			Signature string `json:"signature"`
			Reason    string `json:"reason"`
		} `json:"negatives"`
	} `json:"revision4"`
}

func TestRevision4MatchesTheVectors(t *testing.T) {
	base := loadVectors(t)
	raw, err := os.ReadFile("testdata/approval-vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var all revision4Vectors
	if err := json.Unmarshal(raw, &all); err != nil {
		t.Fatal(err)
	}
	v := all.Revision4
	key, err := ParseKeyLine(base.KeyLine)
	if err != nil {
		t.Fatal(err)
	}
	keys := []Key{key}
	if Hash([]byte(v.Declinable.Exact)) != v.Declinable.Hash || Hash([]byte(v.Revised.Exact)) != v.Revised.Hash {
		t.Fatal("request hashes differ")
	}
	st, _, reason := Check(v.Decline.Statement, v.Decline.Signature, []byte(v.Declinable.Exact), keys)
	if reason != "" || st.Answer != Declined || AnswerText(st) != `DECLINED, reason: "Outdated, the invoice was paid."` {
		t.Fatalf("decline: %q %s", reason, AnswerText(st))
	}
	q, _, reason := CheckQuestion(v.Question.Statement, v.Question.Signature, []byte(v.Declinable.Exact), keys)
	if reason != "" || q.Text != "Which account is it paid from?" {
		t.Fatalf("question: %q %+v", reason, q)
	}
	if QuestionHash(v.Question.Statement) != v.Question.StatementHash {
		t.Fatal("question hash differs")
	}
	if signed, _ := b64.DecodeString(v.Question.SignedBytes); string(signed) != QuestionPrefix+v.Question.Statement {
		t.Fatal("signed question bytes differ")
	}
	rv, err := ParseRequest([]byte(v.Revised.Exact))
	if err != nil || rv.InReplyTo != v.Question.StatementHash || rv.Rev != 2 {
		t.Fatalf("revision: %v %+v", err, rv)
	}
	if enc, _ := rv.Encode(); string(enc) != v.Revised.Exact {
		t.Fatalf("revision re-encoded differs:\n%s\n%s", enc, v.Revised.Exact)
	}
	if _, _, reason := Check(v.AnswerToRevised.Statement, v.AnswerToRevised.Signature, []byte(v.Revised.Exact), keys); reason != "" {
		t.Fatalf("answer to the revision: %q", reason)
	}
	requests := map[string]string{"base": base.Request.Exact, "declinable": v.Declinable.Exact, "revised": v.Revised.Exact}
	reasons := map[string]Reason{"bad_signature": BadSignature, "wrong_request_hash": WrongRequestHash,
		"answer_not_offered": NotOffered, "wrong_request": WrongRequest, "signed_after_expiry": SignedAfter}
	for _, n := range v.Negatives {
		request, ok := requests[n.Request]
		want, known := reasons[n.Reason]
		if !ok || !known {
			t.Fatalf("%s: unknown request %q or reason %q", n.Case, n.Request, n.Reason)
		}
		if _, _, reason := Check(n.Statement, n.Signature, []byte(request), keys); reason != want {
			t.Errorf("%s: got %q, want %q", n.Case, reason, want)
		}
	}
}
