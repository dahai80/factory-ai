package report

import (
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/approvals"
	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/sidecar"
	"github.com/dahai80/factory-ai/internal/store"
	"golang.org/x/text/encoding/simplifiedchinese"
)

const fixtureTS = "2026-11-27T00:00:00Z"

const testOutboundYAML = `smtp_host: smtp.example.local
smtp_port: 25
from: pipeline-test@example.local
credential: outbound-smtp-test
report:
  to: operator@example.local
  credential: outbound-smtp-test
  interval: 168h
`

// fixture wires the report service over two temp dirs: configRoot holds
// req-policy.md, outbound.yaml, and receives the reports/ tree; dataRoot
// holds the store and the lead tree (raw intake email lookup).
type fixture struct {
	t          *testing.T
	configRoot string
	dataRoot   string
	st         *store.Store
	evlog      *events.Log
	apr        *approvals.Service
	svc        *Service
	runSeq     int
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	configRoot := t.TempDir()
	dataRoot := t.TempDir()
	st, err := store.Open(filepath.Join(dataRoot, "factory-ai.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	if err := st.Migrate(); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := writeFile(configRoot, "req-policy.md", "# policy\n"); err != nil {
		t.Fatalf("seed req-policy.md: %v", err)
	}
	if err := writeFile(configRoot, "outbound.yaml", testOutboundYAML); err != nil {
		t.Fatalf("seed outbound.yaml: %v", err)
	}
	evlog := events.New(st.DB())
	cfg := &config.Config{PolicyPath: filepath.Join(configRoot, "req-policy.md")}
	return &fixture{
		t: t, configRoot: configRoot, dataRoot: dataRoot, st: st, evlog: evlog,
		apr: approvals.New(st, evlog),
		svc: New(cfg, st, evlog, dataRoot),
	}
}

// seedProject inserts one lead and one active project row directly (the
// report package never creates projects; it consumes existing rows).
func (f *fixture) seedProject(leadID, source, externalRef, title, code string) string {
	f.t.Helper()
	ts := fixtureTS
	if _, err := f.st.DB().Exec(
		"INSERT INTO leads (id, source, external_ref, title, status, raw_hash, policy_snapshot_json, created_at, updated_at) "+
			"VALUES (?, ?, ?, ?, 'intake', NULL, NULL, ?, ?)",
		leadID, source, externalRef, title, ts, ts,
	); err != nil {
		f.t.Fatalf("seed lead %s: %v", leadID, err)
	}
	id := "proj-" + strings.TrimPrefix(code, "ai-")
	if _, err := f.st.DB().Exec(
		"INSERT INTO projects (id, lead_id, code, repo_url, status, created_at, archived_at) "+
			"VALUES (?, ?, ?, '', 'active', ?, NULL)",
		id, leadID, code, ts,
	); err != nil {
		f.t.Fatalf("seed project %s: %v", code, err)
	}
	return id
}

func (f *fixture) seedRun(projectID, stage string) {
	f.t.Helper()
	f.runSeq++
	if _, err := f.st.DB().Exec(
		"INSERT INTO runs (id, project_id, stage, role, task_id, status, tokens_spent, created_at) "+
			"VALUES (?, ?, ?, 'rnd', 'task', 'ok', 0, ?)",
		fmt.Sprintf("run-%03d", f.runSeq), projectID, stage, fixtureTS,
	); err != nil {
		f.t.Fatalf("seed run %s/%s: %v", projectID, stage, err)
	}
}

func (f *fixture) seedCost(costID, projectID string, tokensIn, tokensOut int64) {
	f.t.Helper()
	if _, err := f.st.DB().Exec(
		"INSERT INTO costs (id, project_id, stage, task_ref, tokens_in, tokens_out, est_cost, source) "+
			"VALUES (?, ?, 'S2', NULL, ?, ?, 0, 'test')",
		costID, projectID, tokensIn, tokensOut,
	); err != nil {
		f.t.Fatalf("seed cost %s: %v", costID, err)
	}
}

// writeIntakeEmail writes the raw intake email into the lead tree, exactly
// where lead.Create leaves it (leads/<id>/raw/raw-<external_ref>).
func (f *fixture) writeIntakeEmail(leadID, externalRef, subject string) {
	f.t.Helper()
	raw := "From: client@example.com\r\n" +
		"To: pipeline-test@example.local\r\n" +
		"Subject: " + subject + "\r\n" +
		"Message-ID: <" + externalRef + ">\r\n" +
		"\r\nbody\r\n"
	dir := filepath.Join(f.dataRoot, "leads", leadID, "raw")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		f.t.Fatalf("create lead raw dir: %v", err)
	}
	name := "raw-" + externalRef
	if err := os.WriteFile(filepath.Join(dir, name), []byte(raw), 0o644); err != nil {
		f.t.Fatalf("write intake email: %v", err)
	}
}

func (f *fixture) reportRow(id string) (path, generatedAt, sentAt string) {
	f.t.Helper()
	err := f.st.DB().QueryRow(
		"SELECT path, generated_at, COALESCE(sent_at, '') FROM reports WHERE id = ?", id,
	).Scan(&path, &generatedAt, &sentAt)
	if err != nil {
		f.t.Fatalf("read reports row %s: %v", id, err)
	}
	return path, generatedAt, sentAt
}

func (f *fixture) reportCount() int {
	f.t.Helper()
	var n int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM reports").Scan(&n); err != nil {
		f.t.Fatalf("count reports: %v", err)
	}
	return n
}

func (f *fixture) reportMarkdown() string {
	f.t.Helper()
	entries, err := os.ReadDir(filepath.Join(f.configRoot, "reports"))
	if err != nil {
		f.t.Fatalf("read reports dir: %v", err)
	}
	if len(entries) != 1 {
		f.t.Fatalf("reports dir has %d entries, want exactly 1", len(entries))
	}
	data, err := os.ReadFile(filepath.Join(f.configRoot, "reports", entries[0].Name()))
	if err != nil {
		f.t.Fatalf("read report markdown: %v", err)
	}
	return string(data)
}

func (f *fixture) eventTypes(entity, entityID string) []string {
	f.t.Helper()
	evs, err := f.evlog.Query(entity, entityID)
	if err != nil {
		f.t.Fatalf("query events: %v", err)
	}
	out := make([]string, 0, len(evs))
	for _, ev := range evs {
		out = append(out, ev.Type)
	}
	return out
}

func writeFile(dir, name, content string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644)
}

// seedApproval runs one full approval cycle through the real approvals
// service: request bound to the project, then the human decision (price
// override rides the quote-approve decision snapshot).
func (f *fixture) seedApproval(projectID, action, decision string, price *string) {
	f.t.Helper()
	id, err := f.apr.Request("artifact", "hash-"+action+"-"+projectID, action, projectID)
	if err != nil {
		f.t.Fatalf("seed approval %s/%s: %v", projectID, action, err)
	}
	if err := f.apr.Decide(id, decision, price); err != nil {
		f.t.Fatalf("seed approval decision %s/%s: %v", projectID, action, err)
	}
}

// archiveProject flips a seeded project to the archived terminal state
// (status=archived, archived_at set) exactly as the state machine does.
func (f *fixture) archiveProject(id string) {
	f.t.Helper()
	if _, err := f.st.DB().Exec(
		"UPDATE projects SET status = 'archived', archived_at = ? WHERE id = ?", fixtureTS, id,
	); err != nil {
		f.t.Fatalf("archive project %s: %v", id, err)
	}
}

// TestReportBusinessLineWithQuote pins the business view of the report: the
// newest approved quote-approve price renders verbatim plus the configured
// currency label, gate decision counts come from the decided approvals rows
// (2 approved / 1 rejected), and an archived project renders as delivered.
// Red-line: the external intake ref never appears.
func TestReportBusinessLineWithQuote(t *testing.T) {
	f := newFixture(t)
	pa := f.seedProject("lead-1", "manual", "ref-1", "Internal Project Alpha", "ai-0001")
	f.seedRun(pa, "S2")
	price := "12800.00"
	f.seedApproval(pa, "quote-approve", approvals.DecisionApprove, &price)
	f.seedApproval(pa, "screen-accept", approvals.DecisionApprove, nil)
	f.seedApproval(pa, "screen-accept", approvals.DecisionReject, nil)
	f.archiveProject(pa)

	rep, err := f.svc.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if len(rep.Projects) != 1 {
		t.Fatalf("projects = %d, want 1", len(rep.Projects))
	}
	row := rep.Projects[0]
	if row.QuotePrice != "12800.00" || row.GatesApproved != 2 || row.GatesRejected != 1 || !row.Delivered {
		t.Errorf("business fields = price %q gates %d/%d delivered %t, want 12800.00 2/1 true",
			row.QuotePrice, row.GatesApproved, row.GatesRejected, row.Delivered)
	}
	markdown := f.reportMarkdown()
	if !strings.Contains(markdown, "报价 12800.00 CNY · 闸门 2/1 · 已交付") {
		t.Errorf("markdown must carry the delivered business line, got %q", markdown)
	}
	if strings.Contains(markdown, "ref-1") {
		t.Errorf("red-line: the external intake ref must never appear, got %q", markdown)
	}
}

// TestReportBusinessLineNoApprovals pins the missing-data honesty rule: a
// project with zero approvals renders 未报价 with 0/0 gates — never a fake
// "报价 0" that would read as a real zero price.
func TestReportBusinessLineNoApprovals(t *testing.T) {
	f := newFixture(t)
	pa := f.seedProject("lead-1", "manual", "ref-1", "Internal Project Alpha", "ai-0001")
	f.seedRun(pa, "S2")

	rep, err := f.svc.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	row := rep.Projects[0]
	if row.QuotePrice != "" || row.GatesApproved != 0 || row.GatesRejected != 0 {
		t.Errorf("business fields = price %q gates %d/%d, want empty price and 0/0",
			row.QuotePrice, row.GatesApproved, row.GatesRejected)
	}
	markdown := f.reportMarkdown()
	if !strings.Contains(markdown, "未报价 · 闸门 0/0") {
		t.Errorf("markdown must render the unquoted business line, got %q", markdown)
	}
	if strings.Contains(markdown, "报价 0") {
		t.Errorf("markdown must never render a fake zero price, got %q", markdown)
	}
}

// TestReportBusinessLineUndelivered pins the delivery flag: an active (not
// archived) project renders 未交付 even when a price was approved, with the
// configured currency label on the quoted price.
func TestReportBusinessLineUndelivered(t *testing.T) {
	f := newFixture(t)
	pa := f.seedProject("lead-1", "manual", "ref-1", "Internal Project Alpha", "ai-0001")
	f.seedRun(pa, "S2")
	price := "8800.00"
	f.seedApproval(pa, "quote-approve", approvals.DecisionApprove, &price)

	rep, err := f.svc.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if rep.Projects[0].Delivered {
		t.Errorf("active project must not be delivered")
	}
	markdown := f.reportMarkdown()
	if !strings.Contains(markdown, "报价 8800.00 CNY · 闸门 1/0 · 未交付") {
		t.Errorf("markdown must render the undelivered business line, got %q", markdown)
	}
	if strings.Contains(markdown, "已交付") {
		t.Errorf("markdown must not render 已交付 for an active project, got %q", markdown)
	}
}

// fakeSidecar records the last request; fail != nil makes every call return
// that error (the sidecar.ErrSidecarUnavailable case is the degraded leg).
type fakeSidecar struct {
	last  sidecar.SendEmailRequest
	calls int
	fail  error
}

func (f *fakeSidecar) SendEmail(req sidecar.SendEmailRequest) (sidecar.SendEmailResponse, error) {
	f.calls++
	f.last = req
	if f.fail != nil {
		return sidecar.SendEmailResponse{}, f.fail
	}
	return sidecar.SendEmailResponse{MessageID: "<report-test@sidecar.local>"}, nil
}

// TestReportAggregation pins the aggregation: seeded projects/runs/costs
// rows must produce exact ProjectRow values (code, operator-set lead title,
// project status, per-stage run counts, cost token sums), and the rendered
// markdown must land under <configRoot>/reports/report-<YYYY-MM-DD>.md
// carrying the internal titles.
func TestReportAggregation(t *testing.T) {
	f := newFixture(t)
	pa := f.seedProject("lead-1", "manual", "ref-1", "Internal Project Alpha", "ai-0001")
	pb := f.seedProject("lead-2", "manual", "ref-2", "Internal Project Beta", "ai-0002")
	f.seedRun(pa, "S2")
	f.seedRun(pa, "S2")
	f.seedRun(pa, "S3")
	f.seedRun(pb, "S2")
	f.seedCost("cost-a1", pa, 100, 40)
	f.seedCost("cost-a2", pa, 30, 10)
	f.seedCost("cost-b1", pb, 7, 3)

	rep, err := f.svc.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if rep.GeneratedAt == "" {
		t.Fatalf("GeneratedAt must be stamped")
	}
	if len(rep.Projects) != 2 {
		t.Fatalf("got %d project rows, want 2", len(rep.Projects))
	}
	a, b := rep.Projects[0], rep.Projects[1]
	if a.Code != "ai-0001" || a.Title != "Internal Project Alpha" || a.State != "active" {
		t.Errorf("row a = %+v, want ai-0001 / Internal Project Alpha / active", a)
	}
	if a.StageCounts["S2"] != 2 || a.StageCounts["S3"] != 1 || len(a.StageCounts) != 2 {
		t.Errorf("row a stage counts = %v, want S2=2 S3=1", a.StageCounts)
	}
	if a.TokensIn != 130 || a.TokensOut != 50 {
		t.Errorf("row a tokens = in %d out %d, want 130/50", a.TokensIn, a.TokensOut)
	}
	if b.Code != "ai-0002" || b.Title != "Internal Project Beta" {
		t.Errorf("row b = %+v", b)
	}
	if b.StageCounts["S2"] != 1 || len(b.StageCounts) != 1 {
		t.Errorf("row b stage counts = %v, want S2=1", b.StageCounts)
	}
	if b.TokensIn != 7 || b.TokensOut != 3 {
		t.Errorf("row b tokens = in %d out %d, want 7/3", b.TokensIn, b.TokensOut)
	}

	markdown := f.reportMarkdown()
	if !strings.Contains(markdown, "ai-0001") || !strings.Contains(markdown, "Internal Project Alpha") {
		t.Errorf("markdown must carry the internal project code + title, got %q", markdown)
	}
	if !strings.Contains(markdown, "S2=2") {
		t.Errorf("markdown must carry the per-stage run counts, got %q", markdown)
	}
	if n := f.reportCount(); n != 1 {
		t.Errorf("reports rows = %d, want 1", n)
	}
}

// expectRedLineRefusal pins the fail-closed shape of a red-line refusal: the
// build errors naming the red-line rule, and no artifact or reports row is
// left behind.
func (f *fixture) expectRedLineRefusal() {
	f.t.Helper()
	rep, err := f.svc.Build()
	if err != nil {
		if !strings.Contains(err.Error(), "red-line") {
			f.t.Errorf("error must name the red-line rule, got %v", err)
		}
	} else {
		f.t.Fatalf("build must refuse the red-line violation, got %+v", rep)
	}
	if n := f.reportCount(); n != 0 {
		f.t.Errorf("reports rows = %d, want 0 (build refused before any write)", n)
	}
	entries, rerr := os.ReadDir(filepath.Join(f.configRoot, "reports"))
	if rerr == nil && len(entries) != 0 {
		f.t.Errorf("reports dir must stay empty on refusal, got %d entries", len(entries))
	}
}

// TestReportRedLineBlocksEmailSubjectTitle pins the red-line (design ruling
// 3): a project whose operator title is still the intake email subject
// unchanged must fail the whole build (fail-closed) — no markdown file, no
// reports row. The subject must match in every form the Python intake parser
// can produce: the plain text, the RFC-2047 decoded form of a non-UTF-8
// charset (gbk — Go must decode the same bytes the Python side decoded into
// the title), the folded-header form (Python joins folds with one space), and
// the reply-prefixed form (Re:).
func TestReportRedLineBlocksEmailSubjectTitle(t *testing.T) {
	t.Run("plain subject", func(t *testing.T) {
		f := newFixture(t)
		f.seedProject("lead-em", "email", "msg-1@local", "Buy our product now", "ai-0001")
		f.writeIntakeEmail("lead-em", "msg-1@local", "Buy our product now")
		f.expectRedLineRefusal()
	})

	t.Run("gbk encoded-word subject", func(t *testing.T) {
		// The Python intake parser decodes =?gbk?B?...?= into the Chinese
		// title; the Go red-line check must decode the same encoded word (the
		// raw encoded form does NOT equal the title) and refuse. The payload
		// is real gbk bytes, exactly what the Python fixture side produced.
		gbkBytes, err := simplifiedchinese.GBK.NewEncoder().Bytes([]byte("采购合同审核请通过"))
		if err != nil {
			t.Fatalf("encode gbk fixture: %v", err)
		}
		enc := base64.StdEncoding.EncodeToString(gbkBytes)
		f := newFixture(t)
		f.seedProject("lead-em", "email", "msg-1@local", "采购合同审核请通过", "ai-0001")
		f.writeIntakeEmail("lead-em", "msg-1@local", "=?gbk?B?"+enc+"?=")
		f.expectRedLineRefusal()
	})

	t.Run("folded header subject", func(t *testing.T) {
		// Python joins folded subject lines with one space; Go must compare
		// against that joined form (whitespace-normalized), not the raw fold.
		f := newFixture(t)
		f.seedProject("lead-em", "email", "msg-1@local", "Buy our product now", "ai-0001")
		f.writeIntakeEmail("lead-em", "msg-1@local", "Buy our product\r\n  now")
		f.expectRedLineRefusal()
	})

	t.Run("reply-prefixed title", func(t *testing.T) {
		// A reply-prefixed title is still the customer subject — the prefix
		// must not launder the red-line check.
		f := newFixture(t)
		f.seedProject("lead-em", "email", "msg-1@local", "Re: Buy our product now", "ai-0001")
		f.writeIntakeEmail("lead-em", "msg-1@local", "Buy our product now")
		f.expectRedLineRefusal()
	})
}

// TestReportRedLineFailsClosedOnMissingRaw pins F2 fail-closed: an
// email-source project whose raw intake payload cannot be recovered refuses
// the report build (the red-line cannot be verified, so it is not skipped).
func TestReportRedLineFailsClosedOnMissingRaw(t *testing.T) {
	f := newFixture(t)
	f.seedProject("lead-em", "email", "msg-1@local", "Internal Project Alpha", "ai-0001")

	rep, err := f.svc.Build()
	if err == nil {
		t.Fatalf("build must refuse when the intake raw payload is unrecoverable, got %+v", rep)
	}
	if !strings.Contains(err.Error(), "red-line") {
		t.Errorf("error must name the red-line rule, got %v", err)
	}
	if n := f.reportCount(); n != 0 {
		t.Errorf("reports rows = %d, want 0 (build refused before any write)", n)
	}
}

// TestReportSelfSendSetsSentAt pins the self-send happy path: the sidecar
// gets exactly one send_email to the configured operator address carrying the
// report body, the reports row flips to sent_at set, and a report.sent event
// is recorded. Self-send is exempt from hash-bound approvals (ruling 3) — no
// approval leg runs.
func TestReportSelfSendSetsSentAt(t *testing.T) {
	f := newFixture(t)
	pa := f.seedProject("lead-1", "manual", "ref-1", "Internal Project Alpha", "ai-0001")
	f.seedRun(pa, "S2")
	fs := &fakeSidecar{}
	f.svc.SetSidecar(fs)

	if _, err := f.svc.Build(); err != nil {
		t.Fatalf("build: %v", err)
	}
	if fs.calls != 1 {
		t.Fatalf("sidecar send calls = %d, want exactly 1 (send_email is not idempotent)", fs.calls)
	}
	if fs.last.To != "operator@example.local" {
		t.Errorf("send To = %q, want the outbound.yaml report address", fs.last.To)
	}
	if !strings.Contains(fs.last.Subject, "factory-ai") {
		t.Errorf("send Subject = %q, want a factory-ai report subject", fs.last.Subject)
	}
	if !strings.Contains(fs.last.Body, "ai-0001") {
		t.Errorf("send body must carry the report markdown (project code), got %q", fs.last.Body)
	}
	rows, err := f.svc.List()
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("reports rows = %d, want 1", len(rows))
	}
	if got := rows[0]["sent_at"]; got == "" {
		t.Errorf("sent_at must be set after a successful self-send, got %q", got)
	}
	id, _ := rows[0]["id"].(string)
	if evs := f.eventTypes("report", id); !strings.Contains(strings.Join(evs, ","), "report.sent") {
		t.Errorf("report.sent event missing, got %v", evs)
	}
}

// TestReportSidecarDownDegradesToArtifactOnly pins the degraded leg: the
// sidecar being unavailable is NOT a build error — the markdown artifact and
// the reports row still land, sent_at stays NULL, and the failure is visible
// in the log (fail-visible, never a silent or fatal abort).
func TestReportSidecarDownDegradesToArtifactOnly(t *testing.T) {
	f := newFixture(t)
	pa := f.seedProject("lead-1", "manual", "ref-1", "Internal Project Alpha", "ai-0001")
	f.seedRun(pa, "S2")
	f.svc.SetSidecar(&fakeSidecar{fail: sidecar.ErrSidecarUnavailable})

	rep, err := f.svc.Build()
	if err != nil {
		t.Fatalf("sidecar down must degrade to artifact-only, got error: %v", err)
	}
	if len(rep.Projects) != 1 {
		t.Errorf("projects = %d, want 1", len(rep.Projects))
	}
	if markdown := f.reportMarkdown(); !strings.Contains(markdown, "ai-0001") {
		t.Errorf("markdown artifact must exist, got %q", markdown)
	}
	rows, err := f.svc.List()
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("reports rows = %d, want 1", len(rows))
	}
	if got := rows[0]["sent_at"]; got != "" {
		t.Errorf("sent_at must stay NULL when the sidecar is down, got %q", got)
	}
}

// TestReportGetReturnsMarkdown pins the report.get surface: the stored
// markdown is readable back through Get, and an unknown id fails closed.
func TestReportGetReturnsMarkdown(t *testing.T) {
	f := newFixture(t)
	pa := f.seedProject("lead-1", "manual", "ref-1", "Internal Project Alpha", "ai-0001")
	f.seedRun(pa, "S2")
	rep, err := f.svc.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	rows, err := f.svc.List()
	if err != nil || len(rows) != 1 {
		t.Fatalf("list = %v, %v", rows, err)
	}
	id, _ := rows[0]["id"].(string)
	got, err := f.svc.Get(id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !strings.Contains(got["markdown"].(string), "Internal Project Alpha") {
		t.Errorf("get markdown = %q", got["markdown"])
	}
	if got["generated_at"] == "" || got["generated_at"] != rep.GeneratedAt {
		t.Errorf("get generated_at = %v, want %q", got["generated_at"], rep.GeneratedAt)
	}
	if _, err := f.svc.Get("rpt-nonexistent"); err == nil {
		t.Errorf("get on an unknown id must fail closed, got nil error")
	}
}

// TestReportIntervalFromConfig pins the ticker cadence resolution: a valid
// configured interval wins, everything else (missing file, empty, invalid)
// falls back to the weekly default.
func TestReportIntervalFromConfig(t *testing.T) {
	dir := t.TempDir()
	if got := IntervalFromConfig(dir); got != defaultInterval {
		t.Errorf("missing config interval = %v, want weekly default %v", got, defaultInterval)
	}
	if err := writeFile(dir, "outbound.yaml", testOutboundYAML); err != nil {
		t.Fatalf("seed outbound.yaml: %v", err)
	}
	if got := IntervalFromConfig(dir); got != 168*time.Hour {
		t.Errorf("configured interval = %v, want 168h", got)
	}
	broken := strings.Replace(testOutboundYAML, "168h", "nonsense", 1)
	if err := writeFile(dir, "outbound.yaml", broken); err != nil {
		t.Fatalf("seed broken outbound.yaml: %v", err)
	}
	if got := IntervalFromConfig(dir); got != defaultInterval {
		t.Errorf("invalid interval = %v, want weekly default %v", got, defaultInterval)
	}
}
