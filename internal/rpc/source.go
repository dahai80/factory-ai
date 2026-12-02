package rpc

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/dahai80/factory-ai/internal/sidecar"
)

// MailboxClient is the read-only mailbox surface source.browse and
// source.ingest dispatch against. The sidecar *Client implements it; tests
// supply fakes.
type MailboxClient interface {
	ListEmail(ctx context.Context, params sidecar.ListEmailParams) ([]sidecar.ListEmailMessage, error)
	FetchEmail(ctx context.Context, params sidecar.FetchEmailParams) (sidecar.EmailLead, error)
}

// errNoMailbox is the fail-closed -32000 error for a run without a wired
// sidecar client: browse never degrades to an empty list with a note.
var errNoMailbox = &rpcError{codeServer, "mailbox client not initialized"}

// Browse limit policy: 1..50, default 20 — clamped server-side; the sidecar
// clamps the same values again on the wire.
const (
	browseDefaultLimit = 20
	browseMaxLimit     = 50
)

// SetMailbox registers the sidecar mailbox client (main.go wires the same
// instance the email poller uses). Safe to call before Serve; source.browse
// and source.ingest fail closed until it is set.
func (s *Service) SetMailbox(c MailboxClient) {
	s.mail = c
	log.Printf("rpc: mailbox client registered")
}

// clampBrowseLimit resolves the effective browse page size: an explicit
// limit wins, then the source's poll_limit, then the default; the result is
// clamped into 1..50.
func clampBrowseLimit(limit, pollLimit int) int {
	if limit <= 0 {
		limit = pollLimit
	}
	if limit <= 0 {
		limit = browseDefaultLimit
	}
	if limit > browseMaxLimit {
		return browseMaxLimit
	}
	return limit
}

// sourceBrowse lists one source's inbound queue. Email sources list the live
// mailbox through the sidecar and annotate each row with ingested/lead_id
// via the lead dedup index; every other kind serves the already-ingested
// leads-table rows (note "queue rows"). Unknown sources fail with -32602, a
// sidecar failure with -32000 — never an empty list with a degradation note.
func (s *Service) sourceBrowse(params json.RawMessage) (any, error) {
	var p struct {
		Source string `json:"source"`
		Limit  int    `json:"limit"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.Source == "" {
		return nil, invalidParam("source.browse: source must not be empty")
	}
	src, ok := s.cfg.Sources[p.Source]
	if !ok {
		return nil, invalidParam("source.browse: unknown source %q", p.Source)
	}
	limit := clampBrowseLimit(p.Limit, src.PollLimit)
	if src.Kind != "email" {
		return s.browseQueue(p.Source, src.Kind, limit)
	}
	if s.mail == nil {
		return nil, errNoMailbox
	}
	msgs, err := s.mail.ListEmail(context.Background(), sidecar.ListEmailParams{
		Host: src.Host, Username: src.Username, Folder: src.Folder,
		Credential: src.Credential, Limit: limit,
	})
	if err != nil {
		return nil, fmt.Errorf("source.browse: %w", err)
	}
	known, err := s.leads.LookupByRefs(p.Source, messageRefs(msgs))
	if err != nil {
		return nil, err
	}
	items := make([]map[string]any, 0, len(msgs))
	for _, m := range msgs {
		leadID := known[m.MessageID]
		items = append(items, map[string]any{
			"uid": m.UID, "message_id": m.MessageID, "subject": m.Subject,
			"from_addr": m.FromAddr, "date": m.Date, "excerpt": m.Excerpt,
			"ingested": leadID != "", "lead_id": leadID,
		})
	}
	log.Printf("rpc: source.browse source=%s kind=email limit=%d items=%d", p.Source, limit, len(items))
	return map[string]any{"source": p.Source, "kind": src.Kind, "items": items}, nil
}

// messageRefs collects the Message-IDs for the dedup lookup, skipping empty
// ids and duplicates so the IN clause stays minimal.
func messageRefs(msgs []sidecar.ListEmailMessage) []string {
	seen := map[string]bool{}
	refs := make([]string, 0, len(msgs))
	for _, m := range msgs {
		if m.MessageID == "" || seen[m.MessageID] {
			continue
		}
		seen[m.MessageID] = true
		refs = append(refs, m.MessageID)
	}
	return refs
}

// browseQueue serves the non-email kinds from the leads table: the rows
// already ingested for the source, newest first.
func (s *Service) browseQueue(source, kind string, limit int) (any, error) {
	rows, err := s.leads.ListBySource(source, limit)
	if err != nil {
		return nil, err
	}
	items := make([]map[string]any, 0, len(rows))
	for _, r := range rows {
		items = append(items, map[string]any{
			"lead_id":     r.ID,
			"title":       r.Title,
			"status":      r.Status,
			"received_at": r.CreatedAt,
		})
	}
	log.Printf("rpc: source.browse source=%s kind=%s limit=%d queue_rows=%d", source, kind, limit, len(items))
	return map[string]any{"source": source, "kind": kind, "items": items, "note": "queue rows"}, nil
}

// sourceIngest fetches one mailbox message by UID and runs it through the
// exact poller ingest path (shared sidecar.IngestEmail helper, so the
// lead.created event and tree writes are identical to polled mail). A
// message without Message-ID is refused (-32602); a duplicate Message-ID
// returns the existing lead with created=false.
func (s *Service) sourceIngest(params json.RawMessage) (any, error) {
	var p struct {
		Source string `json:"source"`
		UID    int64  `json:"uid"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.Source == "" {
		return nil, invalidParam("source.ingest: source must not be empty")
	}
	src, ok := s.cfg.Sources[p.Source]
	if !ok {
		return nil, invalidParam("source.ingest: unknown source %q", p.Source)
	}
	if src.Kind != "email" {
		return nil, invalidParam("source.ingest: source %q is kind %q, only email sources ingest by uid", p.Source, src.Kind)
	}
	if p.UID <= 0 {
		return nil, invalidParam("source.ingest: uid must be a positive integer")
	}
	if s.mail == nil {
		return nil, errNoMailbox
	}
	l, err := s.mail.FetchEmail(context.Background(), sidecar.FetchEmailParams{
		Host: src.Host, Username: src.Username, Folder: src.Folder,
		Credential: src.Credential, UID: p.UID,
	})
	if err != nil {
		return nil, fmt.Errorf("source.ingest: %w", err)
	}
	if l.MessageID == "" {
		return nil, invalidParam("ingest: email has no Message-ID")
	}
	row, created, err := sidecar.IngestEmail(l, s.leads)
	if err != nil {
		return nil, err
	}
	log.Printf("rpc: source.ingest source=%s uid=%d lead=%s created=%t", p.Source, p.UID, row.ID, created)
	return map[string]any{"lead_id": row.ID, "created": created}, nil
}

// sourceFeedback records one operator markup decision (accept/reject) for a
// browsed message — the labeled input the M4b rule induction learns from
// (plan Task 5). Row is UPSERTed first (latest decision wins, one row per
// (source, external_ref)), the source.feedback.recorded event rides the same
// transaction, and only then does the optional ingest leg run: ingest
// failure surfaces as an error while the feedback row stands (the markup is
// the durable fact; the lead creation is the follow-up action).
func (s *Service) sourceFeedback(params json.RawMessage) (any, error) {
	var p struct {
		Source      string `json:"source"`
		ExternalRef string `json:"external_ref"`
		Decision    string `json:"decision"`
		Snapshot    struct {
			Subject  string `json:"subject"`
			FromAddr string `json:"from_addr"`
			Excerpt  string `json:"excerpt"`
		} `json:"snapshot"`
		Ingest bool `json:"ingest"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.Source == "" {
		return nil, invalidParam("source.feedback: source must not be empty")
	}
	if _, ok := s.cfg.Sources[p.Source]; !ok {
		return nil, invalidParam("source.feedback: unknown source %q", p.Source)
	}
	if src := s.cfg.Sources[p.Source]; src.Kind != "email" {
		return nil, invalidParam("source.feedback: source %q is kind %q, feedback applies to email sources only", p.Source, src.Kind)
	}
	if p.ExternalRef == "" {
		return nil, invalidParam("source.feedback: external_ref must not be empty")
	}
	if p.Decision != "accept" && p.Decision != "reject" {
		return nil, invalidParam("source.feedback: decision must be accept or reject, got %q", p.Decision)
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.st.DB().Begin()
	if err != nil {
		return nil, fmt.Errorf("source.feedback: begin transaction: %w", err)
	}
	if _, err := tx.Exec(
		"INSERT INTO source_feedback (source, external_ref, decision, subject, from_addr, excerpt, decided_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?) "+
			"ON CONFLICT(source, external_ref) DO UPDATE SET decision = excluded.decision, "+
			"subject = excluded.subject, from_addr = excluded.from_addr, excerpt = excluded.excerpt, "+
			"decided_at = excluded.decided_at",
		p.Source, p.ExternalRef, p.Decision, p.Snapshot.Subject, p.Snapshot.FromAddr, p.Snapshot.Excerpt, ts,
	); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("source.feedback: upsert feedback row: %w", err)
	}
	// last_insert_rowid is NOT updated when an upsert takes the DO UPDATE
	// path, so the id is read back explicitly — a decision flip must return
	// the flipped row's id, not a stale one from an earlier insert.
	var feedbackID int64
	if err := tx.QueryRow(
		"SELECT id FROM source_feedback WHERE source = ? AND external_ref = ?", p.Source, p.ExternalRef,
	).Scan(&feedbackID); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("source.feedback: read feedback row id: %w", err)
	}
	if _, err := s.evlog.Append(tx, ts, "source.feedback.recorded", "lead", p.ExternalRef, map[string]any{
		"source": p.Source, "decision": p.Decision, "ingest": p.Ingest,
	}); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("source.feedback: append event: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("source.feedback: commit: %w", err)
	}

	out := map[string]any{"feedback_id": feedbackID, "created": false}
	if p.Ingest && p.Decision == "accept" {
		lead, created, err := s.ingestByRef(p.Source, p.ExternalRef)
		if err != nil {
			// The feedback row stands; the ingest failure must surface.
			return nil, fmt.Errorf("source.feedback: feedback %d recorded but ingest failed: %w", feedbackID, err)
		}
		out["lead_id"] = lead
		out["created"] = created
	}
	log.Printf("rpc: source.feedback source=%s ref=%s decision=%s ingest=%t feedback_id=%d",
		p.Source, p.ExternalRef, p.Decision, p.Ingest, feedbackID)
	return out, nil
}

// ingestByRef ingests one already-browsed message by its external_ref
// (Message-ID): re-lists the mailbox to resolve the UID, then runs the same
// fetch + IngestEmail path as sourceIngest. Returns (lead_id, created).
func (s *Service) ingestByRef(source, externalRef string) (string, bool, error) {
	src, ok := s.cfg.Sources[source]
	if !ok || src.Kind != "email" {
		return "", false, invalidParam("source.feedback: source %q is not an email source, cannot ingest by ref", source)
	}
	if s.mail == nil {
		return "", false, errNoMailbox
	}
	msgs, err := s.mail.ListEmail(context.Background(), sidecar.ListEmailParams{
		Host: src.Host, Username: src.Username, Folder: src.Folder,
		Credential: src.Credential, Limit: browseMaxLimit,
	})
	if err != nil {
		return "", false, fmt.Errorf("resolve %s: %w", externalRef, err)
	}
	var uid int64
	for _, m := range msgs {
		if m.MessageID == externalRef {
			uid = m.UID
			break
		}
	}
	if uid <= 0 {
		return "", false, fmt.Errorf("message %s no longer present in mailbox", externalRef)
	}
	l, err := s.mail.FetchEmail(context.Background(), sidecar.FetchEmailParams{
		Host: src.Host, Username: src.Username, Folder: src.Folder,
		Credential: src.Credential, UID: uid,
	})
	if err != nil {
		return "", false, fmt.Errorf("fetch %s: %w", externalRef, err)
	}
	if l.MessageID == "" {
		return "", false, invalidParam("ingest: email has no Message-ID")
	}
	row, created, err := sidecar.IngestEmail(l, s.leads)
	if err != nil {
		return "", false, err
	}
	return row.ID, created, nil
}
