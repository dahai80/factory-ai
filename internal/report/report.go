// Package report builds the weekly commercial report (M2 task 10): it
// aggregates the control-plane tables into per-project rows (code,
// operator-set internal title, status, per-stage run counts, cost token
// sums), renders one markdown artifact under <config-root>/reports/, records
// a reports table row, and self-sends the report to the configured operator
// address through the channel-bridge sidecar.
//
// Red-line (design ruling 3, human-approved): the report shows the internal
// project code and the operator-set internal lead title only — never the raw
// intake email subject or any platform-derived customer text. The build
// refuses (fail-closed) when a project's title still equals its intake email
// subject unchanged (compared in both the raw and RFC-2047 decoded subject
// forms, whitespace/case/prefix-normalized), and when an email-source lead's
// raw intake payload cannot be recovered (the red-line cannot be verified).
// The self-send goes to the operator's own fixed address
// and is therefore EXEMPT from the hash-bound approval red-line; a sidecar
// outage or missing credentials degrades to artifact-only with a loud log
// and sent_at stays NULL (fail-visible, never a fail-closed abort, never a
// retry — send_email is not idempotent).
package report

import (
	"bytes"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/mail"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/dahai80/factory-ai/internal/approvals"
	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/readiness"
	"github.com/dahai80/factory-ai/internal/sidecar"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/tree"
	"golang.org/x/text/encoding/ianaindex"
)

// Vocabulary: filesystem layout, event types, and the weekly default
// cadence. The report filename is fixed-shape (report-<YYYY-MM-DD>.md) and
// written exclusively — an existing report is never overwritten.
const (
	reportsDirName   = "reports"
	reportFilePrefix = "report-"
	reportFileSuffix = ".md"
	dateLayout       = "2006-01-02"
	outboundFile     = "outbound.yaml"

	entityReport   = "report"
	eventGenerated = "report.generated"
	eventSent      = "report.sent"

	// Business view (M3b task 1): the quote price comes from the newest
	// approved quote-approve approval bound to the project (M3a G1 capture),
	// gate counts from the decided approvals rows, delivered = archived.
	quoteApproveAction   = "quote-approve"
	projectStateArchived = "archived"

	defaultInterval = 168 * time.Hour

	dirPerm  = 0o755
	filePerm = 0o644
)

// ProjectRow is one aggregated per-project report row. Title is the
// operator-set internal lead title (leads.title) — never customer text.
// QuotePrice is the newest approved quote-approve price verbatim ("" = not
// quoted); GatesApproved/GatesRejected count the project's decided approval
// rows (all-time, the build keeps no period window); Delivered mirrors the
// archived terminal state.
type ProjectRow struct {
	Code          string
	Title         string
	State         string
	StageCounts   map[string]int
	TokensIn      int64
	TokensOut     int64
	QuotePrice    string
	GatesApproved int
	GatesRejected int
	Delivered     bool
}

// Report is one built weekly report.
type Report struct {
	GeneratedAt string
	Projects    []ProjectRow
}

// projectRow is the internal aggregation row: the wire ProjectRow plus the
// keys the red-line check needs (lead id and source).
type projectRow struct {
	ProjectRow
	id     string
	leadID string
	source string
}

// Service builds weekly reports. dataRoot is the factory-ai data dir — the
// lead tree under it holds the raw intake emails the red-line check reads.
// The markdown artifact lands under the config root (the directory holding
// outbound.yaml and the ai-XXXX project trees).
type Service struct {
	cfg   *config.Config
	st    *store.Store
	evlog *events.Log
	apr   *approvals.Service
	tr    *tree.Tree
	sc    sidecar.Transport
}

// New wires the report service. The sidecar transport starts unregistered:
// Build stays artifact-only until SetSidecar hands in a real client. The
// approvals handle reuses the same store/event-log pair (the report only
// reads approval rows, never writes them).
func New(cfg *config.Config, st *store.Store, evlog *events.Log, dataRoot string) *Service {
	log.Printf("report: service ready data_root=%s", dataRoot)
	return &Service{cfg: cfg, st: st, evlog: evlog, apr: approvals.New(st, evlog), tr: tree.New(dataRoot)}
}

// SetSidecar registers the report self-send transport. Safe to call before
// any build; without it (or when the transport is unavailable) Build
// degrades to artifact-only with sent_at left NULL.
func (s *Service) SetSidecar(c sidecar.Transport) {
	s.sc = c
	log.Printf("report: sidecar transport registered")
}

// Build aggregates, renders, records, and self-sends one weekly report.
// Order: aggregate -> red-line check (fail-closed BEFORE any write) ->
// exclusive markdown write -> reports row + event in one transaction ->
// best-effort self-send (degrades to artifact-only). A refusal or a build
// error leaves no artifact and no row behind.
func (s *Service) Build() (Report, error) {
	now := time.Now().UTC()
	rows, err := s.aggregate()
	if err != nil {
		return Report{}, err
	}
	if err := s.checkRedLine(rows); err != nil {
		return Report{}, err
	}
	rep := Report{GeneratedAt: now.Format(time.RFC3339)}
	for _, r := range rows {
		rep.Projects = append(rep.Projects, r.ProjectRow)
	}
	markdown := renderMarkdown(rep, s.currency())
	path, err := s.writeArtifact(now, markdown)
	if err != nil {
		return Report{}, err
	}
	id, err := s.recordReport(path, now, len(rows))
	if err != nil {
		_ = os.Remove(path)
		return Report{}, err
	}
	s.selfSend(id, markdown)
	log.Printf("report: built id=%s path=%s projects=%d generated_at=%s", id, path, len(rows), rep.GeneratedAt)
	return rep, nil
}

// aggregate reads every project with its lead title/source and folds in the
// per-stage run counts and the cost token sums. Oldest project first so the
// report order is stable.
func (s *Service) aggregate() ([]projectRow, error) {
	rows, err := s.st.DB().Query(
		"SELECT p.id, p.code, p.status, p.lead_id, COALESCE(l.title, ''), COALESCE(l.source, '') " +
			"FROM projects p LEFT JOIN leads l ON l.id = p.lead_id ORDER BY p.rowid ASC")
	if err != nil {
		return nil, fmt.Errorf("report: read project rows: %w", err)
	}
	defer rows.Close()
	out := []projectRow{}
	for rows.Next() {
		var r projectRow
		if err := rows.Scan(&r.id, &r.Code, &r.State, &r.leadID, &r.Title, &r.source); err != nil {
			return nil, fmt.Errorf("report: scan project row: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("report: iterate project rows: %w", err)
	}
	for i := range out {
		counts, err := s.stageCounts(out[i].id)
		if err != nil {
			return nil, err
		}
		out[i].StageCounts = counts
		in, outTok, err := s.tokenSums(out[i].id)
		if err != nil {
			return nil, err
		}
		out[i].TokensIn, out[i].TokensOut = in, outTok
		price, ok, err := s.apr.LatestApprovedPrice(out[i].id, quoteApproveAction)
		if err != nil {
			return nil, err
		}
		if ok {
			out[i].QuotePrice = price
		}
		appr, rej, err := s.gateCounts(out[i].id)
		if err != nil {
			return nil, err
		}
		out[i].GatesApproved, out[i].GatesRejected = appr, rej
		out[i].Delivered = out[i].State == projectStateArchived
	}
	quoted := 0
	for _, r := range out {
		if r.QuotePrice != "" {
			quoted++
		}
	}
	log.Printf("report: business view enriched projects=%d quoted=%d", len(out), quoted)
	return out, nil
}

// gateCounts counts the project's decided approval rows by status (all-time:
// the build aggregates no period window, so the counts are project-lifetime).
// Pending rows and non-decided statuses are ignored.
func (s *Service) gateCounts(projectID string) (approved, rejected int, err error) {
	rows, err := s.st.DB().Query(
		"SELECT status, COUNT(*) FROM approvals "+
			"WHERE project_id = ? AND decided_at IS NOT NULL AND status IN ('approved', 'rejected') "+
			"GROUP BY status", projectID)
	if err != nil {
		return 0, 0, fmt.Errorf("report: read gate counts for %s: %w", projectID, err)
	}
	defer rows.Close()
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return 0, 0, fmt.Errorf("report: scan gate count for %s: %w", projectID, err)
		}
		switch status {
		case approvals.StatusApproved:
			approved = n
		case approvals.StatusRejected:
			rejected = n
		}
	}
	if err := rows.Err(); err != nil {
		return 0, 0, fmt.Errorf("report: iterate gate counts for %s: %w", projectID, err)
	}
	return approved, rejected, nil
}

// stageCounts counts dispatched runs per stage for one project.
func (s *Service) stageCounts(projectID string) (map[string]int, error) {
	rows, err := s.st.DB().Query(
		"SELECT stage, COUNT(*) FROM runs WHERE project_id = ? GROUP BY stage", projectID)
	if err != nil {
		return nil, fmt.Errorf("report: read run counts for %s: %w", projectID, err)
	}
	defer rows.Close()
	counts := map[string]int{}
	for rows.Next() {
		var stage string
		var n int
		if err := rows.Scan(&stage, &n); err != nil {
			return nil, fmt.Errorf("report: scan run count for %s: %w", projectID, err)
		}
		counts[stage] = n
	}
	return counts, rows.Err()
}

// tokenSums sums the costs table token columns for one project.
func (s *Service) tokenSums(projectID string) (int64, int64, error) {
	var in, out int64
	err := s.st.DB().QueryRow(
		"SELECT COALESCE(SUM(tokens_in), 0), COALESCE(SUM(tokens_out), 0) FROM costs WHERE project_id = ?",
		projectID,
	).Scan(&in, &out)
	if err != nil {
		return 0, 0, fmt.Errorf("report: read token sums for %s: %w", projectID, err)
	}
	return in, out, nil
}

// checkRedLine enforces design ruling 3: a project whose title still equals
// its intake email subject unchanged fails the whole build (fail-closed) —
// the operator must set an internal title first. Only email-source leads are
// checked; the intake subject is recovered from the lead tree raw file. The
// title is compared against the subject in BOTH forms the Python intake
// parser (fusion-channel EmailImapAdapter) can have seeded: the raw undecoded
// header value and the RFC-2047 decoded text (WordDecoder with an IANA
// charset reader so non-UTF-8 charsets like gbk decode the same way Python
// did). Both sides are normalized (whitespace, case, reply/forward prefixes)
// before comparing. An unrecoverable raw payload cannot verify the red-line
// and refuses the build (fail-closed, never skipped silently).
func (s *Service) checkRedLine(rows []projectRow) error {
	for _, r := range rows {
		if r.source != "email" {
			continue
		}
		raw, decoded, err := s.intakeEmailSubject(r.leadID)
		if err != nil {
			log.Printf("report: RED-LINE check refused project=%s lead=%s: intake email subject not recoverable: %v", r.id, r.leadID, err)
			return fmt.Errorf("report: red-line check cannot recover the intake email subject for project %s: %w (fail-closed: the red-line cannot be verified, so the build is refused)", r.Code, err)
		}
		title := normalizeSubject(r.Title)
		for _, form := range []string{raw, decoded} {
			if title == normalizeSubject(form) {
				log.Printf("report: RED-LINE VIOLATION project=%s code=%s: title equals its intake email subject unchanged", r.id, r.Code)
				return fmt.Errorf("report: red-line violation: project %s title equals its intake email subject unchanged; set an operator internal title before the report can build (fail-closed)", r.Code)
			}
		}
	}
	return nil
}

// subjectPrefixes are the reply/forward markers stripped (repeatedly, from
// the left) before comparing a title with an intake subject — a prefixed
// title is still the customer subject.
var subjectPrefixes = []string{"re:", "fw:", "fwd:", "回复:", "回复：", "转发:", "转发："}

// normalizeSubject folds one subject/title into its comparable shape:
// repeated reply/forward prefixes stripped, whitespace runs collapsed to a
// single space, trimmed, case-folded.
func normalizeSubject(s string) string {
	out := strings.TrimSpace(s)
	for {
		lower := strings.ToLower(out)
		matched := false
		for _, p := range subjectPrefixes {
			if strings.HasPrefix(lower, p) {
				out = strings.TrimSpace(out[len(p):])
				matched = true
				break
			}
		}
		if !matched {
			break
		}
	}
	var b strings.Builder
	prevSpace := false
	for _, r := range out {
		if unicode.IsSpace(r) {
			prevSpace = true
			continue
		}
		if prevSpace && b.Len() > 0 {
			b.WriteRune(' ')
		}
		prevSpace = false
		b.WriteRune(r)
	}
	return strings.ToLower(b.String())
}

// charsetReader backs the red-line WordDecoder: it decodes RFC-2047 encoded
// words in the same non-UTF-8 charsets the Python intake parser supports
// (gbk, big5, iso-8859-x, ...) via golang.org/x/text's IANA index. Unknown
// charsets fail the decode and leave the raw encoded form for comparison.
func charsetReader(charset string, input io.Reader) (io.Reader, error) {
	enc, err := ianaindex.MIME.Encoding(charset)
	if err != nil {
		enc, err = ianaindex.IANA.Encoding(charset)
	}
	if err != nil {
		return nil, fmt.Errorf("report: charset %q not supported for red-line subject decode: %w", charset, err)
	}
	return enc.NewDecoder().Reader(input), nil
}

// intakeEmailSubject reads the lead tree raw file
// (<dataRoot>/leads/<lead-id>/raw/...) and returns its Subject in both forms
// the red-line check compares against: the raw undecoded header value and the
// RFC-2047 decoded text (decoded form falls back to the raw value when the
// decode fails). Any unresolvable leg (invalid lead id, missing/unparseable
// file) is an error — the caller fails the build closed.
func (s *Service) intakeEmailSubject(leadID string) (raw, decoded string, err error) {
	dir := s.tr.LeadDir(leadID)
	if dir == "" {
		return "", "", fmt.Errorf("lead id %q is not tree-safe", leadID)
	}
	rawDir := filepath.Join(dir, "raw")
	entries, err := os.ReadDir(rawDir)
	if err != nil {
		return "", "", fmt.Errorf("raw dir unreadable: %w", err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(rawDir, e.Name()))
		if err != nil {
			return "", "", fmt.Errorf("raw file %s unreadable: %w", e.Name(), err)
		}
		msg, err := mail.ReadMessage(bytes.NewReader(data))
		if err != nil {
			return "", "", fmt.Errorf("raw file %s is not RFC-5322 mail: %w", e.Name(), err)
		}
		raw = msg.Header.Get("Subject")
		wd := mime.WordDecoder{CharsetReader: charsetReader}
		decoded, derr := wd.DecodeHeader(raw)
		if derr != nil {
			log.Printf("report: intake subject kept in raw form for lead=%s: encoded-word decode failed: %v", leadID, derr)
			return raw, raw, nil
		}
		return raw, decoded, nil
	}
	return "", "", errors.New("raw dir holds no file")
}

// renderMarkdown renders the human-readable report. Only internal data goes
// in here: project codes, operator-set titles, stage run counts, token sums,
// and the per-project business line (quote price verbatim plus the
// configured currency label; gate counts; delivered flag). An unquoted
// project renders no price and therefore no currency label.
func renderMarkdown(rep Report, currency string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Weekly commercial report\n\n")
	fmt.Fprintf(&b, "Generated: %s\n", rep.GeneratedAt)
	fmt.Fprintf(&b, "Window: all-time (project lifetime, no period filter)\n\n")
	if len(rep.Projects) == 0 {
		b.WriteString("No projects this period.\n")
		return b.String()
	}
	for _, p := range rep.Projects {
		fmt.Fprintf(&b, "## %s — %s\n\n", p.Code, p.Title)
		fmt.Fprintf(&b, "- State: %s\n", p.State)
		quote := "未报价"
		if p.QuotePrice != "" {
			quote = "报价 " + p.QuotePrice + " " + currency
		}
		delivery := "未交付"
		if p.Delivered {
			delivery = "已交付"
		}
		fmt.Fprintf(&b, "- Business: %s · 闸门 %d/%d · %s\n", quote, p.GatesApproved, p.GatesRejected, delivery)
		stages := make([]string, 0, len(p.StageCounts))
		for stage := range p.StageCounts {
			stages = append(stages, stage)
		}
		sort.Strings(stages)
		parts := make([]string, 0, len(stages))
		for _, stage := range stages {
			parts = append(parts, fmt.Sprintf("%s=%d", stage, p.StageCounts[stage]))
		}
		if len(parts) == 0 {
			parts = append(parts, "none")
		}
		fmt.Fprintf(&b, "- Runs: %s\n", strings.Join(parts, ", "))
		fmt.Fprintf(&b, "- Tokens: in %d / out %d\n\n", p.TokensIn, p.TokensOut)
	}
	return b.String()
}

// writeArtifact writes the markdown to
// <configRoot>/reports/report-<YYYY-MM-DD>.md exclusively (O_EXCL): an
// existing report for the same day is a visible error, never an overwrite.
func (s *Service) writeArtifact(now time.Time, markdown string) (string, error) {
	root := s.configRoot()
	if root == "" {
		return "", errors.New("report: config root not resolvable from PolicyPath")
	}
	name := reportFilePrefix + now.Format(dateLayout) + reportFileSuffix
	safe, err := tree.SafeName(name)
	if err != nil {
		return "", fmt.Errorf("report: report filename rejected: %w", err)
	}
	dir := filepath.Join(root, reportsDirName)
	if err := os.MkdirAll(dir, dirPerm); err != nil {
		return "", fmt.Errorf("report: create reports dir %s: %w", dir, err)
	}
	path := filepath.Join(dir, safe)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, filePerm)
	if err != nil {
		if os.IsExist(err) {
			return "", fmt.Errorf("report: %s already exists (nothing overwritten; rebuild refused)", path)
		}
		return "", fmt.Errorf("report: create report file %s: %w", path, err)
	}
	if _, err := f.WriteString(markdown); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("report: write report file %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("report: close report file %s: %w", path, err)
	}
	return path, nil
}

// recordReport inserts the reports row (sent_at NULL until the self-send
// actually completes) and the report.generated event in one transaction.
// The caller removes the markdown file when this fails, so no artifact
// without a ledger row survives.
func (s *Service) recordReport(path string, now time.Time, projectCount int) (string, error) {
	id, err := newID("rpt-")
	if err != nil {
		return "", err
	}
	ts := now.Format(time.RFC3339)
	tx, err := s.st.DB().Begin()
	if err != nil {
		return "", fmt.Errorf("report: begin record transaction: %w", err)
	}
	if _, err := tx.Exec(
		"INSERT INTO reports (id, path, generated_at, sent_at) VALUES (?, ?, ?, NULL)",
		id, path, ts,
	); err != nil {
		_ = tx.Rollback()
		return "", fmt.Errorf("report: insert reports row %s: %w", id, err)
	}
	if _, err := s.evlog.Append(tx, ts, eventGenerated, entityReport, id, map[string]any{
		"path": path, "projects": projectCount, "sent": false,
	}); err != nil {
		_ = tx.Rollback()
		return "", fmt.Errorf("report: append %s event: %w", eventGenerated, err)
	}
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("report: commit reports row %s: %w", id, err)
	}
	return id, nil
}

// selfSend sends the report to the operator's own fixed address through the
// sidecar and stamps sent_at on success. Every degraded leg is a loud log
// with sent_at staying NULL — artifact-only, never an error, and never a
// retry (send_email is not idempotent, the transport does exactly one
// attempt). The self-send is exempt from the hash-bound approval red-line
// (design ruling 3: the recipient is the operator's own fixed address).
func (s *Service) selfSend(id, markdown string) {
	ob, err := s.outboundConfig()
	if err != nil {
		log.Printf("report: SELF-SEND SKIPPED report=%s: outbound config unreadable (%v), artifact-only (sent_at stays NULL)", id, err)
		return
	}
	if strings.TrimSpace(ob.Report.To) == "" {
		log.Printf("report: SELF-SEND SKIPPED report=%s: no report recipient configured in outbound.yaml, artifact-only (sent_at stays NULL)", id)
		return
	}
	if s.sc == nil {
		log.Printf("report: SELF-SEND SKIPPED report=%s: no sidecar transport registered, artifact-only (sent_at stays NULL)", id)
		return
	}
	log.Printf("report: SELF-SEND EXEMPT from hash-bound approval (design ruling 3: operator's own fixed address) report=%s to=%s", id, ob.Report.To)
	resp, err := s.sc.SendEmail(sidecar.SendEmailRequest{
		To:      ob.Report.To,
		Subject: "factory-ai weekly commercial report " + time.Now().UTC().Format(dateLayout),
		Body:    markdown,
	})
	if err != nil {
		log.Printf("report: SELF-SEND FAILED report=%s to=%s: %v (sent_at stays NULL, artifact-only, no retry)", id, ob.Report.To, err)
		return
	}
	if err := s.recordSent(id, resp.MessageID); err != nil {
		log.Printf("report: SELF-SEND receipt recording failed report=%s: %v (email already sent, sent_at stays NULL)", id, err)
		return
	}
	log.Printf("report: self-sent report=%s to=%s message_id=%s", id, ob.Report.To, resp.MessageID)
}

// recordSent stamps sent_at (only while still NULL) and appends the
// report.sent event in one transaction.
func (s *Service) recordSent(id, messageID string) error {
	ts := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.st.DB().Begin()
	if err != nil {
		return fmt.Errorf("report: begin sent transaction: %w", err)
	}
	res, err := tx.Exec("UPDATE reports SET sent_at = ? WHERE id = ? AND sent_at IS NULL", ts, id)
	if err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("report: update reports row %s: %w", id, err)
	}
	if n, rerr := res.RowsAffected(); rerr != nil || n == 0 {
		_ = tx.Rollback()
		return fmt.Errorf("report: reports row %s already sent or missing (concurrent send lost)", id)
	}
	if _, err := s.evlog.Append(tx, ts, eventSent, entityReport, id, map[string]any{
		"message_id": messageID, "sent": true,
	}); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("report: append %s event: %w", eventSent, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("report: commit sent stamp %s: %w", id, err)
	}
	return nil
}

// List returns report rows newest first for the report.list RPC verb.
func (s *Service) List() ([]map[string]any, error) {
	rows, err := s.st.DB().Query(
		"SELECT id, generated_at, COALESCE(sent_at, '') FROM reports ORDER BY rowid DESC")
	if err != nil {
		return nil, fmt.Errorf("report: read report rows: %w", err)
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id, generatedAt, sentAt string
		if err := rows.Scan(&id, &generatedAt, &sentAt); err != nil {
			return nil, fmt.Errorf("report: scan report row: %w", err)
		}
		out = append(out, map[string]any{
			"id": id, "generated_at": generatedAt, "sent_at": sentAt,
		})
	}
	return out, rows.Err()
}

// Get returns one report row plus its stored markdown for the report.get
// RPC verb. The stored path is containment-checked against the config-root
// reports tree before any read (fail-closed on drift).
func (s *Service) Get(id string) (map[string]any, error) {
	if id == "" {
		return nil, errors.New("report: id must not be empty")
	}
	var path, generatedAt, sentAt string
	err := s.st.DB().QueryRow(
		"SELECT path, generated_at, COALESCE(sent_at, '') FROM reports WHERE id = ?", id,
	).Scan(&path, &generatedAt, &sentAt)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("report: report %s not found", id)
	}
	if err != nil {
		return nil, fmt.Errorf("report: read report row %s: %w", id, err)
	}
	markdown, err := s.readMarkdown(path)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"id": id, "generated_at": generatedAt, "sent_at": sentAt, "markdown": markdown,
	}, nil
}

// readMarkdown resolves one stored report path against the config-root
// reports tree: the target must stay inside <configRoot>/reports/ and carry
// a safe report filename — anything else fails closed.
func (s *Service) readMarkdown(path string) (string, error) {
	root := s.configRoot()
	if root == "" {
		return "", errors.New("report: config root not resolvable from PolicyPath")
	}
	reportsRoot := filepath.Join(root, reportsDirName)
	clean := filepath.Clean(path)
	rel, err := filepath.Rel(reportsRoot, clean)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		log.Printf("report: stored path %q escapes the reports tree %s (fail-closed)", path, reportsRoot)
		return "", fmt.Errorf("report: stored path escapes the reports tree (fail-closed)")
	}
	base := filepath.Base(clean)
	if _, err := tree.SafeName(base); err != nil {
		log.Printf("report: stored filename %q rejected (fail-closed): %v", base, err)
		return "", fmt.Errorf("report: stored filename rejected (fail-closed): %v", err)
	}
	data, err := os.ReadFile(clean)
	if err != nil {
		return "", fmt.Errorf("report: read report markdown %s: %w", clean, err)
	}
	return string(data), nil
}

// configRoot derives the configuration root from cfg.PolicyPath (same
// derivation the outbound and readiness services use).
func (s *Service) configRoot() string {
	if s.cfg == nil || s.cfg.PolicyPath == "" {
		return ""
	}
	return filepath.Dir(s.cfg.PolicyPath)
}

// currency resolves the report currency: the rates.yaml value when set, the
// documented default otherwise (same resolution the retro report uses).
func (s *Service) currency() string {
	if s.cfg != nil && s.cfg.Rates.Currency != "" {
		return s.cfg.Rates.Currency
	}
	return config.DefaultCurrency
}

// outboundConfig loads and validates outbound.yaml from the config root via
// the shared readiness loader (single source of the validation rules).
func (s *Service) outboundConfig() (readiness.OutboundConfig, error) {
	root := s.configRoot()
	if root == "" {
		return readiness.OutboundConfig{}, errors.New("report: config root not resolvable from PolicyPath")
	}
	return readiness.LoadOutboundConfig(filepath.Join(root, outboundFile))
}

// IntervalFromConfig resolves the report build cadence from the deployed
// outbound.yaml report block. A missing or unreadable config, an unset
// interval, or an unparseable one falls back to the weekly default (the
// loader validates the interval at P1 time, so this is startup defense).
func IntervalFromConfig(configRoot string) time.Duration {
	if configRoot == "" {
		return defaultInterval
	}
	ob, err := readiness.LoadOutboundConfig(filepath.Join(configRoot, outboundFile))
	if err != nil {
		log.Printf("report: interval config unreadable (%v), weekly default %s", err, defaultInterval)
		return defaultInterval
	}
	if ob.Report.Interval == "" {
		return defaultInterval
	}
	d, err := time.ParseDuration(ob.Report.Interval)
	if err != nil || d <= 0 {
		log.Printf("report: configured interval %q invalid, weekly default %s", ob.Report.Interval, defaultInterval)
		return defaultInterval
	}
	log.Printf("report: build interval resolved from config: %s", d)
	return d
}

// newID generates one random application-side id with the given prefix
// (schema comment: ids are set by application code).
func newID(prefix string) (string, error) {
	buf := make([]byte, 6)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("report: generate %s id: %w", prefix, err)
	}
	return prefix + hex.EncodeToString(buf), nil
}
