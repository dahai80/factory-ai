package sidecar

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/lead"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/tree"
)

// fakeEmailSource is a scripted EmailSource: one batch of leads, repeatable.
type fakeEmailSource struct {
	leads  []EmailLead
	err    error
	calls  int
	params PollEmailParams
}

func (f *fakeEmailSource) PollEmail(ctx context.Context, params PollEmailParams) ([]EmailLead, error) {
	f.calls++
	f.params = params
	if f.err != nil {
		return nil, f.err
	}
	return f.leads, nil
}

func newLeadTestService(t *testing.T) (*lead.Service, *store.Store, string) {
	t.Helper()
	root := t.TempDir()
	st, err := store.Open(filepath.Join(root, "factory-ai.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	log := events.New(st.DB())
	artifacts := filepath.Join(root, "artifacts")
	tr := tree.New(artifacts)
	return lead.New(st, log, tr, []byte("# test policy\n")), st, artifacts
}

func countLeads(t *testing.T, st *store.Store) int {
	t.Helper()
	var n int
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM leads").Scan(&n); err != nil {
		t.Fatalf("count leads: %v", err)
	}
	return n
}

func TestEmailLeadIngest(t *testing.T) {
	svc, st, artifacts := newLeadTestService(t)
	src := &fakeEmailSource{leads: []EmailLead{{
		Subject:   "Quotation request",
		FromAddr:  "alice@example.com",
		Body:      "Please quote 50 units.",
		MessageID: "<lead-1@example.com>",
		Attachments: []EmailAttachment{{
			Name:       "spec.txt",
			ContentB64: base64.StdEncoding.EncodeToString([]byte("spec body")),
		}},
	}}}
	poller := NewPoller(src, svc, PollEmailParams{
		Host: "imap.example.com", Username: "leads@example.com",
		Credential: "factory-ai-email-imap", Folder: "INBOX",
		Rules:    []SelectionRule{{Field: "subject", Matches: "quotation"}},
		SeenPath: filepath.Join(t.TempDir(), "seen.json"),
	}, time.Minute)

	created, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if created != 1 {
		t.Fatalf("created = %d, want 1", created)
	}

	var source, externalRef, title string
	if err := st.DB().QueryRow(
		"SELECT source, external_ref, COALESCE(title, '') FROM leads LIMIT 1",
	).Scan(&source, &externalRef, &title); err != nil {
		t.Fatalf("read lead row: %v", err)
	}
	if source != "email" {
		t.Errorf("source = %q, want email", source)
	}
	if externalRef != "<lead-1@example.com>" {
		t.Errorf("external_ref = %q, want the message_id", externalRef)
	}
	if title != "Quotation request" {
		t.Errorf("title = %q, want the email subject", title)
	}

	// The raw payload (full JSON lead) lands in the artifact tree.
	var leadID string
	if err := st.DB().QueryRow("SELECT id FROM leads LIMIT 1").Scan(&leadID); err != nil {
		t.Fatalf("read lead id: %v", err)
	}
	rawDir := filepath.Join(artifacts, "leads", leadID, "raw")
	entries, err := os.ReadDir(rawDir)
	if err != nil {
		t.Fatalf("read raw dir: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("raw dir has %d files, want 1", len(entries))
	}
	data, err := os.ReadFile(filepath.Join(rawDir, entries[0].Name()))
	if err != nil {
		t.Fatalf("read raw payload: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatalf("raw payload must be JSON, got %q: %v", strings.TrimSpace(string(data))[:40], err)
	}
	if payload["message_id"] != "<lead-1@example.com>" {
		t.Errorf("raw payload message_id = %v", payload["message_id"])
	}

	// The attachment is decoded and saved into the lead's attachments dir.
	attData, err := os.ReadFile(filepath.Join(artifacts, "leads", leadID, "attachments", "spec.txt"))
	if err != nil {
		t.Fatalf("read attachment: %v", err)
	}
	if string(attData) != "spec body" {
		t.Errorf("attachment content = %q, want spec body", attData)
	}

	// Dedup: re-polling the same email creates no second lead.
	created, err = poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("second PollOnce: %v", err)
	}
	if created != 0 {
		t.Fatalf("second cycle created = %d, want 0 (message_id dedup)", created)
	}
	if n := countLeads(t, st); n != 1 {
		t.Fatalf("leads rows = %d, want 1 after dedup", n)
	}
}

func TestPollerPollFailureAbortsCycle(t *testing.T) {
	svc, st, _ := newLeadTestService(t)
	src := &fakeEmailSource{err: ErrSidecarUnavailable}
	poller := NewPoller(src, svc, PollEmailParams{}, time.Minute)
	if _, err := poller.PollOnce(context.Background()); !IsUnavailable(err) {
		t.Fatalf("want ErrSidecarUnavailable, got %v", err)
	}
	if n := countLeads(t, st); n != 0 {
		t.Errorf("failed poll must not ingest, leads rows = %d", n)
	}
}

func TestPollerSkipsLeadWithoutMessageID(t *testing.T) {
	svc, st, _ := newLeadTestService(t)
	src := &fakeEmailSource{leads: []EmailLead{{Subject: "no id", MessageID: ""}}}
	poller := NewPoller(src, svc, PollEmailParams{}, time.Minute)
	created, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if created != 0 || countLeads(t, st) != 0 {
		t.Errorf("lead without message_id must be dropped, created=%d rows=%d", created, countLeads(t, st))
	}
}
