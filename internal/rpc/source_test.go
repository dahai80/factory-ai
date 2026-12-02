package rpc

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/sidecar"
)

// fakeMailbox scripts the mailbox client behind source.browse/source.ingest:
// canned listing rows, a canned fetched message, and optional failures.
type fakeMailbox struct {
	messages    []sidecar.ListEmailMessage
	listErr     error
	lead        sidecar.EmailLead
	fetchErr    error
	listParams  sidecar.ListEmailParams
	fetchParams sidecar.FetchEmailParams
	listCalls   int
	fetchCalls  int
}

func (f *fakeMailbox) ListEmail(_ context.Context, p sidecar.ListEmailParams) ([]sidecar.ListEmailMessage, error) {
	f.listCalls++
	f.listParams = p
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.messages, nil
}

func (f *fakeMailbox) FetchEmail(_ context.Context, p sidecar.FetchEmailParams) (sidecar.EmailLead, error) {
	f.fetchCalls++
	f.fetchParams = p
	if f.fetchErr != nil {
		return sidecar.EmailLead{}, f.fetchErr
	}
	return f.lead, nil
}

// seedEmailSource registers the email source config the browse/ingest
// handlers resolve (the fixture ships only the manual source).
func seedEmailSource(t *testing.T, f *fixture) {
	t.Helper()
	f.cfg.Sources["email"] = config.SourceConfig{
		Kind:       "email",
		Credential: "factory-ai-email-imap",
		Host:       "imap.example.com",
		Username:   "leads@example.com",
		Folder:     "INBOX",
	}
}

func TestSourceBrowseEmailAnnotatesIngested(t *testing.T) {
	f := newFixture(t)
	seedEmailSource(t, f)
	row, _, err := f.svc.leads.Create("email", "<m-1@x>", "Ingested", []byte("raw"), nil)
	if err != nil {
		t.Fatalf("seed ingested lead: %v", err)
	}
	fake := &fakeMailbox{messages: []sidecar.ListEmailMessage{
		{UID: 1, MessageID: "<m-1@x>", Subject: "Ingested", FromAddr: "a@x", Date: "d1", Excerpt: "e1"},
		{UID: 2, MessageID: "<m-2@x>", Subject: "Fresh", FromAddr: "b@x", Date: "d2", Excerpt: "e2"},
	}}
	f.svc.SetMailbox(fake)

	res, err := f.svc.sourceBrowse(mustJSON(t, map[string]any{"source": "email"}))
	if err != nil {
		t.Fatalf("source.browse: %v", err)
	}
	m := res.(map[string]any)
	if m["source"] != "email" || m["kind"] != "email" {
		t.Errorf("browse identity = %v/%v, want email/email", m["source"], m["kind"])
	}
	items := m["items"].([]map[string]any)
	if len(items) != 2 {
		t.Fatalf("items = %d, want 2", len(items))
	}
	if items[0]["ingested"] != true || items[0]["lead_id"] != row.ID {
		t.Errorf("item0 = %v, want ingested=true lead_id=%s", items[0], row.ID)
	}
	if items[1]["ingested"] != false || items[1]["lead_id"] != "" {
		t.Errorf("item1 = %v, want ingested=false empty lead_id", items[1])
	}
	if items[1]["uid"] != int64(2) || items[1]["subject"] != "Fresh" || items[1]["excerpt"] != "e2" {
		t.Errorf("item1 fields = %v", items[1])
	}

	// The sidecar call carries the source config; no limit given and no
	// poll_limit configured resolves to the default 20.
	if fake.listParams.Host != "imap.example.com" || fake.listParams.Username != "leads@example.com" ||
		fake.listParams.Folder != "INBOX" || fake.listParams.Credential != "factory-ai-email-imap" {
		t.Errorf("list params = %+v", fake.listParams)
	}
	if fake.listParams.Limit != 20 {
		t.Errorf("default limit = %d, want 20", fake.listParams.Limit)
	}

	// Server-side clamp: an explicit limit above the cap comes back as 50.
	if _, err := f.svc.sourceBrowse(mustJSON(t, map[string]any{"source": "email", "limit": 100})); err != nil {
		t.Fatalf("clamped browse: %v", err)
	}
	if fake.listParams.Limit != 50 {
		t.Errorf("clamped limit = %d, want 50", fake.listParams.Limit)
	}
}

func TestSourceBrowseUnknownSourceIs32602(t *testing.T) {
	f := newFixture(t)
	for _, source := range []string{"", "nope"} {
		params := map[string]any{}
		if source != "" {
			params["source"] = source
		}
		_, err := f.svc.sourceBrowse(mustJSON(t, params))
		var re *rpcError
		if !errors.As(err, &re) || re.code != codeInvalidParam {
			t.Fatalf("source %q: want -32602, got %v", source, err)
		}
	}
}

func TestSourceBrowseNonEmailQueueRows(t *testing.T) {
	f := newFixture(t)
	// The fixture declares sources/manual.yaml (kind manual): browse serves
	// the leads table rows, newest first.
	first, _, err := f.svc.leads.Create("manual", "ref-a", "Lead A", []byte("a"), nil)
	if err != nil {
		t.Fatalf("seed lead a: %v", err)
	}
	second, _, err := f.svc.leads.Create("manual", "ref-b", "Lead B", []byte("b"), nil)
	if err != nil {
		t.Fatalf("seed lead b: %v", err)
	}

	res, err := f.svc.sourceBrowse(mustJSON(t, map[string]any{"source": "manual", "limit": 1}))
	if err != nil {
		t.Fatalf("source.browse: %v", err)
	}
	m := res.(map[string]any)
	if m["kind"] != "manual" {
		t.Errorf("kind = %v, want manual", m["kind"])
	}
	if m["note"] != "queue rows" {
		t.Errorf("note = %v, want queue rows", m["note"])
	}
	items := m["items"].([]map[string]any)
	if len(items) != 1 {
		t.Fatalf("items = %d, want 1 (limit honored)", len(items))
	}
	if items[0]["lead_id"] != second.ID || items[0]["title"] != "Lead B" || items[0]["status"] != "intake" {
		t.Errorf("item0 = %v, want newest lead %s", items[0], second.ID)
	}
	if items[0]["received_at"] == "" {
		t.Errorf("received_at empty for lead %s", second.ID)
	}
	_ = first
}

func TestSourceBrowseSidecarFailureFailsClosed(t *testing.T) {
	f := newFixture(t)
	seedEmailSource(t, f)
	f.svc.SetMailbox(&fakeMailbox{listErr: errors.New("sidecar down")})
	_, err := f.svc.sourceBrowse(mustJSON(t, map[string]any{"source": "email"}))
	if err == nil {
		t.Fatal("sidecar failure must surface, never degrade to an empty list")
	}
	var re *rpcError
	if errors.As(err, &re) {
		t.Fatalf("sidecar failure must map onto -32000 (plain error), got typed %v", re)
	}
}

func TestSourceBrowseFailsClosedWithoutMailbox(t *testing.T) {
	f := newFixture(t)
	seedEmailSource(t, f)
	_, err := f.svc.sourceBrowse(mustJSON(t, map[string]any{"source": "email"}))
	var re *rpcError
	if !errors.As(err, &re) || re.code != codeServer {
		t.Fatalf("no mailbox client: want -32000, got %v", err)
	}
}

func TestSourceIngestHappyPath(t *testing.T) {
	f := newFixture(t)
	seedEmailSource(t, f)
	f.svc.SetMailbox(&fakeMailbox{lead: sidecar.EmailLead{
		Subject: "Quote request", FromAddr: "cust@example.com", Body: "please quote",
		MessageID: "<m-9@x>",
		Attachments: []sidecar.EmailAttachment{{
			Name:       "spec.txt",
			ContentB64: base64.StdEncoding.EncodeToString([]byte("spec body")),
		}},
	}})

	res, err := f.svc.sourceIngest(mustJSON(t, map[string]any{"source": "email", "uid": 9}))
	if err != nil {
		t.Fatalf("source.ingest: %v", err)
	}
	m := res.(map[string]any)
	leadID := m["lead_id"].(string)
	if !strings.HasPrefix(leadID, "lead-") {
		t.Fatalf("lead_id = %q, want a lead- id", leadID)
	}
	if m["created"] != true {
		t.Errorf("created = %v, want true", m["created"])
	}
	if fake := f.svc.mail.(*fakeMailbox); fake.fetchParams.UID != 9 ||
		fake.fetchParams.Host != "imap.example.com" || fake.fetchParams.Credential != "factory-ai-email-imap" {
		t.Errorf("fetch params = %+v", fake.fetchParams)
	}

	// The lead row took the poller mapping: source=email, external_ref=Message-ID.
	var source, externalRef string
	if err := f.st.DB().QueryRow(
		"SELECT source, external_ref FROM leads WHERE id = ?", leadID,
	).Scan(&source, &externalRef); err != nil {
		t.Fatalf("read lead row: %v", err)
	}
	if source != "email" || externalRef != "<m-9@x>" {
		t.Errorf("lead identity = %s/%s, want email/<m-9@x>", source, externalRef)
	}
	if got := eventTypes(t, f.evlog, "lead", leadID); !contains(got, "lead.created") {
		t.Errorf("events = %v, want lead.created", got)
	}
}

func TestSourceIngestDuplicateIdempotent(t *testing.T) {
	f := newFixture(t)
	seedEmailSource(t, f)
	f.svc.SetMailbox(&fakeMailbox{lead: sidecar.EmailLead{
		Subject: "Quote request", MessageID: "<m-9@x>", Body: "please quote",
	}})
	params := mustJSON(t, map[string]any{"source": "email", "uid": 9})
	first, err := f.svc.sourceIngest(params)
	if err != nil {
		t.Fatalf("first ingest: %v", err)
	}
	second, err := f.svc.sourceIngest(params)
	if err != nil {
		t.Fatalf("duplicate ingest: %v", err)
	}
	if first.(map[string]any)["lead_id"] != second.(map[string]any)["lead_id"] {
		t.Errorf("duplicate ingest returned %v, want the same lead", second)
	}
	if second.(map[string]any)["created"] != false {
		t.Errorf("duplicate created = %v, want false", second.(map[string]any)["created"])
	}
	leadID := first.(map[string]any)["lead_id"].(string)
	if got := eventTypes(t, f.evlog, "lead", leadID); len(got) != 1 {
		t.Errorf("events after duplicate = %d, want 1 (no second event)", len(got))
	}
}

func TestSourceIngestNoMessageIDRefused(t *testing.T) {
	f := newFixture(t)
	seedEmailSource(t, f)
	f.svc.SetMailbox(&fakeMailbox{lead: sidecar.EmailLead{Subject: "no id", Body: "b"}})
	_, err := f.svc.sourceIngest(mustJSON(t, map[string]any{"source": "email", "uid": 3}))
	var re *rpcError
	if !errors.As(err, &re) || re.code != codeInvalidParam {
		t.Fatalf("missing Message-ID: want -32602, got %v", err)
	}
	if !strings.Contains(re.msg, "no Message-ID") {
		t.Errorf("error message = %q, want it to name the missing Message-ID", re.msg)
	}
	var n int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM leads WHERE source = 'email'").Scan(&n); err != nil {
		t.Fatalf("count leads: %v", err)
	}
	if n != 0 {
		t.Errorf("refused ingest wrote %d lead rows, want 0", n)
	}
}

func TestSourceIngestRejectsNonEmailAndBadParams(t *testing.T) {
	f := newFixture(t)
	cases := []struct {
		name   string
		params map[string]any
	}{
		{"non-email source", map[string]any{"source": "manual", "uid": 1}},
		{"unknown source", map[string]any{"source": "nope", "uid": 1}},
		{"empty source", map[string]any{"uid": 1}},
		{"zero uid", map[string]any{"source": "email"}},
	}
	seedEmailSource(t, f)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.svc.sourceIngest(mustJSON(t, tc.params))
			var re *rpcError
			if !errors.As(err, &re) || re.code != codeInvalidParam {
				t.Fatalf("want -32602, got %v", err)
			}
		})
	}
}

// TestSourceFeedbackHappyPath pins the M4b markup record: the row is
// upserted with the snapshot fields verbatim, the source.feedback.recorded
// event is appended, and no ingest happens without the ingest flag.
func TestSourceFeedbackHappyPath(t *testing.T) {
	f := newFixture(t)
	seedEmailSource(t, f)
	res, err := f.svc.sourceFeedback(mustJSON(t, map[string]any{
		"source": "email", "external_ref": "<m-f1@x>", "decision": "accept",
		"snapshot": map[string]any{
			"subject": "Quote request #1", "from_addr": "cust@example.com", "excerpt": "please quote",
		},
	}))
	if err != nil {
		t.Fatalf("source.feedback: %v", err)
	}
	m := res.(map[string]any)
	if m["feedback_id"] == int64(0) {
		t.Errorf("feedback_id = %v, want a rowid", m["feedback_id"])
	}
	if _, ok := m["lead_id"]; ok {
		t.Errorf("no ingest flag: lead_id must be absent, got %v", m["lead_id"])
	}
	var decision, subject, fromAddr, excerpt string
	if err := f.st.DB().QueryRow(
		"SELECT decision, subject, from_addr, excerpt FROM source_feedback WHERE source = 'email' AND external_ref = '<m-f1@x>'",
	).Scan(&decision, &subject, &fromAddr, &excerpt); err != nil {
		t.Fatalf("read feedback row: %v", err)
	}
	if decision != "accept" || subject != "Quote request #1" || fromAddr != "cust@example.com" || excerpt != "please quote" {
		t.Errorf("row = %s/%s/%s/%s, want snapshot stored verbatim", decision, subject, fromAddr, excerpt)
	}
	if got := eventTypes(t, f.evlog, "lead", "<m-f1@x>"); !contains(got, "source.feedback.recorded") {
		t.Errorf("events = %v, want source.feedback.recorded", got)
	}
	var leads int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM leads").Scan(&leads); err != nil {
		t.Fatalf("count leads: %v", err)
	}
	if leads != 1 {
		t.Errorf("leads = %d, want 1 (the fixture seed; no-ingest feedback creates none)", leads)
	}
}

// TestSourceFeedbackFlipDecision pins the UPSERT: flipping accept to reject
// keeps exactly one row per (source, external_ref) with the new decision,
// and BOTH calls return that row's id (last_insert_rowid is stale on the
// DO UPDATE path, so the id must be read back, not taken from the upsert).
func TestSourceFeedbackFlipDecision(t *testing.T) {
	f := newFixture(t)
	seedEmailSource(t, f)
	params := func(decision string) []byte {
		return mustJSON(t, map[string]any{
			"source": "email", "external_ref": "<m-f2@x>", "decision": decision,
			"snapshot": map[string]any{"subject": "S", "from_addr": "a@x", "excerpt": "e"},
		})
	}
	first, err := f.svc.sourceFeedback(params("accept"))
	if err != nil {
		t.Fatalf("first feedback: %v", err)
	}
	flip, err := f.svc.sourceFeedback(params("reject"))
	if err != nil {
		t.Fatalf("flipped feedback: %v", err)
	}
	var n int
	var rowid int64
	var decision string
	if err := f.st.DB().QueryRow(
		"SELECT COUNT(*), (SELECT id FROM source_feedback WHERE source = 'email' AND external_ref = '<m-f2@x>') FROM source_feedback",
	).Scan(&n, &rowid); err != nil {
		t.Fatalf("read row: %v", err)
	}
	if n != 1 {
		t.Fatalf("rows = %d, want 1 (flip upserts in place)", n)
	}
	if got := flip.(map[string]any)["feedback_id"]; got != rowid {
		t.Errorf("flipped feedback_id = %v, want the flipped row's id %d", got, rowid)
	}
	if got := first.(map[string]any)["feedback_id"]; got != rowid {
		t.Errorf("first feedback_id = %v, want the same row's id %d", got, rowid)
	}
	if err := f.st.DB().QueryRow("SELECT decision FROM source_feedback").Scan(&decision); err != nil {
		t.Fatalf("read decision: %v", err)
	}
	if decision != "reject" {
		t.Errorf("decision = %v, want reject (latest wins)", decision)
	}
}

func TestSourceFeedbackInvalidParams(t *testing.T) {
	f := newFixture(t)
	seedEmailSource(t, f)
	cases := []struct {
		name   string
		params map[string]any
	}{
		{"bad decision", map[string]any{"source": "email", "external_ref": "<x@x>", "decision": "maybe"}},
		{"empty decision", map[string]any{"source": "email", "external_ref": "<x@x>"}},
		{"empty external_ref", map[string]any{"source": "email", "decision": "accept"}},
		{"unknown source", map[string]any{"source": "nope", "external_ref": "<x@x>", "decision": "accept"}},
		{"empty source", map[string]any{"external_ref": "<x@x>", "decision": "accept"}},
		{"non-email source", map[string]any{"source": "manual", "external_ref": "<x@x>", "decision": "accept"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.svc.sourceFeedback(mustJSON(t, tc.params))
			var re *rpcError
			if !errors.As(err, &re) || re.code != codeInvalidParam {
				t.Fatalf("want -32602, got %v", err)
			}
		})
	}
	var n int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM source_feedback").Scan(&n); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if n != 0 {
		t.Errorf("refused feedback wrote %d rows, want 0", n)
	}
}

// TestSourceFeedbackIngestAccept pins the optional ingest leg: ingest=true
// with accept resolves the ref through the mailbox listing and returns the
// created lead; ingest failure surfaces while the feedback row stands.
func TestSourceFeedbackIngestAccept(t *testing.T) {
	f := newFixture(t)
	seedEmailSource(t, f)
	fake := &fakeMailbox{
		messages: []sidecar.ListEmailMessage{{UID: 7, MessageID: "<m-f3@x>", Subject: "S"}},
		lead:     sidecar.EmailLead{Subject: "S", FromAddr: "a@x", Body: "b", MessageID: "<m-f3@x>"},
	}
	f.svc.SetMailbox(fake)
	res, err := f.svc.sourceFeedback(mustJSON(t, map[string]any{
		"source": "email", "external_ref": "<m-f3@x>", "decision": "accept", "ingest": true,
		"snapshot": map[string]any{"subject": "S", "from_addr": "a@x", "excerpt": "e"},
	}))
	if err != nil {
		t.Fatalf("feedback+ingest: %v", err)
	}
	m := res.(map[string]any)
	leadID, _ := m["lead_id"].(string)
	if !strings.HasPrefix(leadID, "lead-") {
		t.Fatalf("lead_id = %v, want a lead- id", m["lead_id"])
	}
	if m["created"] != true {
		t.Errorf("created = %v, want true", m["created"])
	}

	// Ingest failure leg: the fetch errors but the feedback row stands.
	f2 := newFixture(t)
	seedEmailSource(t, f2)
	f2.svc.SetMailbox(&fakeMailbox{
		messages: []sidecar.ListEmailMessage{{UID: 8, MessageID: "<m-f4@x>"}},
		fetchErr: errors.New("imap down"),
	})
	_, err = f2.svc.sourceFeedback(mustJSON(t, map[string]any{
		"source": "email", "external_ref": "<m-f4@x>", "decision": "accept", "ingest": true,
		"snapshot": map[string]any{"subject": "S", "from_addr": "a@x", "excerpt": "e"},
	}))
	if err == nil {
		t.Fatalf("ingest failure must surface, got nil")
	}
	var n int
	if err := f2.st.DB().QueryRow("SELECT COUNT(*) FROM source_feedback").Scan(&n); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if n != 1 {
		t.Errorf("feedback rows after ingest failure = %d, want 1 (markup is the durable fact)", n)
	}
}
