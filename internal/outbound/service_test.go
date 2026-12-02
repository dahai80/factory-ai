package outbound

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/mail"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/approvals"
	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/sidecar"
	"github.com/dahai80/factory-ai/internal/store"
)

const fixtureTS = "2026-11-27T00:00:00Z"

const testOutboundYAML = `smtp_host: smtp.example.local
smtp_port: 25
from: pipeline-test@example.local
credential: outbound-smtp-test
`

// transmitEnabledYAML adds the M2 transmit block: enabled + keychain ref.
const transmitEnabledYAML = testOutboundYAML + `transmit:
  enabled: true
  credential: outbound-transmit-test
`

// fixture wires the outbound service over two temp dirs: configRoot holds
// req-policy.md, outbound.yaml, and the ai-XXXX/docs artifact tree; dataRoot
// holds the store and the drafts directory.
type fixture struct {
	t          *testing.T
	configRoot string
	dataRoot   string
	st         *store.Store
	evlog      *events.Log
	apr        *approvals.Service
	svc        *Service
	projectID  string
	code       string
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
	apr := approvals.New(st, evlog)
	cfg := &config.Config{PolicyPath: filepath.Join(configRoot, "req-policy.md")}
	f := &fixture{
		t: t, configRoot: configRoot, dataRoot: dataRoot, st: st, evlog: evlog, apr: apr,
		svc: New(cfg, st, evlog, dataRoot),
	}
	f.seedProject("ai-0001")
	return f
}

// seedProject inserts one lead and one active project row directly (the
// outbound package never creates projects; it consumes existing rows).
func (f *fixture) seedProject(code string) {
	f.t.Helper()
	if _, err := f.st.DB().Exec(
		"INSERT INTO leads (id, source, external_ref, title, status, raw_hash, policy_snapshot_json, created_at, updated_at) "+
			"VALUES ('lead-1', 'manual', 'ref-1', 'Test lead', 'new', NULL, NULL, ?, ?)",
		fixtureTS, fixtureTS,
	); err != nil {
		f.t.Fatalf("seed lead: %v", err)
	}
	id := "proj-" + strings.TrimPrefix(code, "ai-")
	if _, err := f.st.DB().Exec(
		"INSERT INTO projects (id, lead_id, code, repo_url, status, created_at, archived_at) "+
			"VALUES (?, 'lead-1', ?, '', 'active', ?, NULL)",
		id, code, fixtureTS,
	); err != nil {
		f.t.Fatalf("seed project: %v", err)
	}
	f.projectID, f.code = id, code
}

// writeArtifact writes one docs artifact under the config root project tree.
func (f *fixture) writeArtifact(name, content string) string {
	f.t.Helper()
	path := filepath.Join(f.configRoot, f.code, "docs", name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		f.t.Fatalf("create docs dir: %v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		f.t.Fatalf("write artifact: %v", err)
	}
	return path
}

func writeFile(dir, name, content string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644)
}

// deliveryRow reads the delivery row for a project (empty accepted_at/sent_at
// surface as "" via COALESCE).
func (f *fixture) deliveryRow(projectID string) (id, pkgHash, channel, sentAt, acceptedAt string) {
	f.t.Helper()
	err := f.st.DB().QueryRow(
		"SELECT id, package_hash, channel, COALESCE(sent_at, ''), COALESCE(accepted_at, '') "+
			"FROM delivery WHERE project_id = ? ORDER BY rowid DESC LIMIT 1", projectID,
	).Scan(&id, &pkgHash, &channel, &sentAt, &acceptedAt)
	if err != nil {
		f.t.Fatalf("read delivery row: %v", err)
	}
	return id, pkgHash, channel, sentAt, acceptedAt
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

func contains(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

// TestSendRendersValidEML pins the full happy path: the rendered .eml parses
// with net/mail, carries the outbound.yaml From, the operator@local
// placeholder To, the "<code> <artifact>" subject, and the artifact body plus
// the generated footer; the result reports sent=false and the on-disk sha256.
func TestSendRendersValidEML(t *testing.T) {
	f := newFixture(t)
	body := "## Review plan\n\nStep one: screen the lead.\n"
	artifactPath := f.writeArtifact("review-plan.md", body)

	res, err := f.svc.Send(f.projectID, "email", "review-plan")
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	draftPath, _ := res["draft_path"].(string)
	if draftPath == "" {
		t.Fatalf("send returned no draft_path: %v", res)
	}
	if sent, _ := res["sent"].(bool); sent {
		t.Fatalf("sent must be false on a draft, got %v", res["sent"])
	}
	wantSum := sha256.Sum256([]byte(body))
	wantSHA := hex.EncodeToString(wantSum[:])
	if got, _ := res["package_hash"].(string); got != wantSHA {
		t.Fatalf("package_hash = %q, want sha256 of artifact %q", got, wantSHA)
	}

	data, err := os.ReadFile(draftPath)
	if err != nil {
		t.Fatalf("read draft %s: %v", draftPath, err)
	}
	msg, err := mail.ReadMessage(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("draft does not parse as RFC-5322 mail: %v", err)
	}
	if got := msg.Header.Get("From"); got != "pipeline-test@example.local" {
		t.Errorf("From = %q, want outbound.yaml from", got)
	}
	if got := msg.Header.Get("To"); got != "operator@local" {
		t.Errorf("To = %q, want operator@local placeholder", got)
	}
	if got := msg.Header.Get("Subject"); got != "ai-0001 review-plan.md" {
		t.Errorf("Subject = %q, want %q", got, "ai-0001 review-plan.md")
	}
	if msg.Header.Get("Date") == "" {
		t.Errorf("Date header missing from draft")
	}
	gotBody, err := io.ReadAll(msg.Body)
	if err != nil {
		t.Fatalf("read draft body: %v", err)
	}
	if !strings.Contains(string(gotBody), body) {
		t.Errorf("draft body must contain the artifact content, got %q", string(gotBody))
	}
	if !strings.Contains(string(gotBody), wantSHA) {
		t.Errorf("draft footer must carry the package sha256 %q, got %q", wantSHA, string(gotBody))
	}
	if !strings.Contains(string(gotBody), "nothing was sent") {
		t.Errorf("draft footer must state render-only semantics, got %q", string(gotBody))
	}
	_ = artifactPath
}

// TestSendRecordsDeliveryRowWithNullSentAt pins the delivery record shape:
// package_hash is the on-disk artifact sha256, channel is as requested, and
// both sent_at and accepted_at stay NULL (render-only M1 boundary).
func TestSendRecordsDeliveryRowWithNullSentAt(t *testing.T) {
	f := newFixture(t)
	body := "package body\n"
	f.writeArtifact("delivery-package.md", body)
	res, err := f.svc.Send(f.projectID, "email", "delivery-package")
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	wantSHA, _ := res["package_hash"].(string)

	id, pkgHash, channel, sentAt, acceptedAt := f.deliveryRow(f.projectID)
	if id == "" {
		t.Fatalf("no delivery id recorded")
	}
	if pkgHash != wantSHA {
		t.Errorf("delivery package_hash = %q, want %q", pkgHash, wantSHA)
	}
	if channel != "email" {
		t.Errorf("delivery channel = %q, want email", channel)
	}
	if sentAt != "" {
		t.Errorf("sent_at must stay NULL in M1, got %q", sentAt)
	}
	if acceptedAt != "" {
		t.Errorf("accepted_at must stay NULL before accept, got %q", acceptedAt)
	}
	if evs := f.eventTypes("project", f.projectID); !contains(evs, "outbound.drafted") {
		t.Errorf("outbound.drafted event missing, got %v", evs)
	}
}

// TestSendSecondDraftFailsOnExistingFile pins the O_EXCL rule: a second send
// for the same project+artifact refuses to overwrite the draft and records no
// second delivery row.
func TestSendSecondDraftFailsOnExistingFile(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("review-plan.md", "body one\n")
	if _, err := f.svc.Send(f.projectID, "email", "review-plan"); err != nil {
		t.Fatalf("first send: %v", err)
	}
	draftPath := filepath.Join(f.dataRoot, "drafts", f.projectID+"-review-plan.md.eml")
	before, err := os.ReadFile(draftPath)
	if err != nil {
		t.Fatalf("read draft after first send: %v", err)
	}
	_, err = f.svc.Send(f.projectID, "email", "review-plan")
	if err == nil {
		t.Fatalf("second send must fail on the existing draft")
	}
	if !strings.Contains(err.Error(), "already exists") {
		t.Errorf("second send error should name the existing draft, got %v", err)
	}
	after, err := os.ReadFile(draftPath)
	if err != nil {
		t.Fatalf("read draft after second send: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Errorf("existing draft was modified by the failed second send")
	}
	var n int
	if err := f.st.DB().QueryRow(
		"SELECT COUNT(*) FROM delivery WHERE project_id = ?", f.projectID,
	).Scan(&n); err != nil {
		t.Fatalf("count delivery rows: %v", err)
	}
	if n != 1 {
		t.Errorf("want exactly 1 delivery row after failed second send, got %d", n)
	}
}

// TestSendFailsOnMissingArtifact pins the offline-artifact branch: a
// payload_ref that does not resolve under <configRoot>/<code>/docs is a
// business error, no draft and no delivery row.
func TestSendFailsOnMissingArtifact(t *testing.T) {
	f := newFixture(t)
	_, err := f.svc.Send(f.projectID, "email", "no-such-artifact")
	if err == nil {
		t.Fatalf("send with unknown artifact must fail")
	}
	if !strings.Contains(err.Error(), "no-such-artifact") {
		t.Errorf("error should name the missing artifact, got %v", err)
	}
	var n int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM delivery").Scan(&n); err != nil {
		t.Fatalf("count delivery rows: %v", err)
	}
	if n != 0 {
		t.Errorf("failed send must record no delivery row, got %d", n)
	}
}

// TestSendFailsOnUnreadableArtifact pins the unreadable-artifact branch: a
// docs entry that is a directory (or otherwise unreadable as a file) fails
// the send.
func TestSendFailsOnUnreadableArtifact(t *testing.T) {
	f := newFixture(t)
	dirArtifact := filepath.Join(f.configRoot, f.code, "docs", "weird-artifact.md")
	if err := os.MkdirAll(dirArtifact, 0o755); err != nil {
		t.Fatalf("create directory artifact: %v", err)
	}
	if _, err := f.svc.Send(f.projectID, "email", "weird-artifact"); err == nil {
		t.Fatalf("send over a directory artifact must fail")
	}
}

// TestSendFailsOnUnknownOrInactiveProject pins the project guard: unknown
// project ids and non-active projects both fail closed.
func TestSendFailsOnUnknownOrInactiveProject(t *testing.T) {
	f := newFixture(t)
	if _, err := f.svc.Send("proj-missing", "email", "review-plan"); err == nil {
		t.Fatalf("send for unknown project must fail")
	}
	if _, err := f.st.DB().Exec(
		"UPDATE projects SET status = 'archived' WHERE id = ?", f.projectID,
	); err != nil {
		t.Fatalf("archive project: %v", err)
	}
	f.writeArtifact("review-plan.md", "body\n")
	if _, err := f.svc.Send(f.projectID, "email", "review-plan"); err == nil {
		t.Fatalf("send for archived project must fail")
	}
}

// TestAcceptSetsAcceptedAt pins the acceptance flow: accept after send sets
// accepted_at, emits outbound.accepted, and returns the row id.
func TestAcceptSetsAcceptedAt(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("review-plan.md", "body\n")
	if _, err := f.svc.Send(f.projectID, "email", "review-plan"); err != nil {
		t.Fatalf("send: %v", err)
	}
	res, err := f.svc.Accept(f.projectID)
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	if got, _ := res["accepted_at"].(string); got == "" {
		t.Fatalf("accept returned no accepted_at: %v", res)
	}
	_, _, _, _, acceptedAt := f.deliveryRow(f.projectID)
	if acceptedAt == "" {
		t.Errorf("accepted_at must be set after accept")
	}
	if evs := f.eventTypes("project", f.projectID); !contains(evs, "outbound.accepted") {
		t.Errorf("outbound.accepted event missing, got %v", evs)
	}
}

// TestAcceptWithoutDeliveryFails pins the no-row guard.
func TestAcceptWithoutDeliveryFails(t *testing.T) {
	f := newFixture(t)
	f.seedSecondProject("ai-0002")
	if _, err := f.svc.Accept("proj-0002"); err == nil {
		t.Fatalf("accept without a delivery row must fail")
	}
}

// TestDoubleAcceptFails pins the idempotency semantics: a second accept on
// the same project errors instead of overwriting accepted_at.
func TestDoubleAcceptFails(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("review-plan.md", "body\n")
	if _, err := f.svc.Send(f.projectID, "email", "review-plan"); err != nil {
		t.Fatalf("send: %v", err)
	}
	first, err := f.svc.Accept(f.projectID)
	if err != nil {
		t.Fatalf("first accept: %v", err)
	}
	_, err = f.svc.Accept(f.projectID)
	if err == nil {
		t.Fatalf("second accept must fail")
	}
	if !strings.Contains(err.Error(), "already accepted") {
		t.Errorf("double accept error should state the delivery is accepted, got %v", err)
	}
	_, _, _, _, acceptedAt := f.deliveryRow(f.projectID)
	if acceptedAt != first["accepted_at"].(string) {
		t.Errorf("accepted_at must not change on the failed second accept")
	}
}

// seedSecondProject adds another project (with its own lead) so tests can
// exercise the no-delivery guard without touching the primary fixture
// project.
func (f *fixture) seedSecondProject(code string) {
	f.t.Helper()
	if _, err := f.st.DB().Exec(
		"INSERT INTO leads (id, source, external_ref, title, status, raw_hash, policy_snapshot_json, created_at, updated_at) "+
			"VALUES ('lead-2', 'manual', 'ref-2', 'Second lead', 'new', NULL, NULL, ?, ?)",
		fixtureTS, fixtureTS,
	); err != nil {
		f.t.Fatalf("seed second lead: %v", err)
	}
	if _, err := f.st.DB().Exec(
		"INSERT INTO projects (id, lead_id, code, repo_url, status, created_at, archived_at) "+
			"VALUES ('proj-0002', 'lead-2', ?, '', 'active', ?, NULL)",
		code, fixtureTS,
	); err != nil {
		f.t.Fatalf("seed second project: %v", err)
	}
}

// TestSendMissingOutboundConfigFails pins the config dependency: without a
// readable outbound.yaml the send fails closed (no draft, no row).
func TestSendMissingOutboundConfigFails(t *testing.T) {
	f := newFixture(t)
	if err := os.Remove(filepath.Join(f.configRoot, "outbound.yaml")); err != nil {
		t.Fatalf("remove outbound.yaml: %v", err)
	}
	f.writeArtifact("review-plan.md", "body\n")
	_, err := f.svc.Send(f.projectID, "email", "review-plan")
	if err == nil {
		t.Fatalf("send without outbound.yaml must fail")
	}
	var n int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM delivery").Scan(&n); err != nil {
		t.Fatalf("count delivery rows: %v", err)
	}
	if n != 0 {
		t.Errorf("failed send must record no delivery row, got %d", n)
	}
}

// fakeSidecar records the last request; fail != nil makes every call return
// that error (ErrSidecarUnavailable exercises the draft-mode fallback).
type fakeSidecar struct {
	last sidecar.SendEmailRequest
	fail error
}

func (f *fakeSidecar) SendEmail(req sidecar.SendEmailRequest) (sidecar.SendEmailResponse, error) {
	if f.fail != nil {
		return sidecar.SendEmailResponse{}, f.fail
	}
	f.last = req
	return sidecar.SendEmailResponse{MessageID: "<msg-test-1@sidecar.local>"}, nil
}

// setDraftTo hand-edits the rendered draft .eml To: header in place — the
// operator step between outbound.send and outbound.transmit (the rendered
// draft always carries the operator@local placeholder).
func (f *fixture) setDraftTo(projectID, to string) {
	f.t.Helper()
	path := filepath.Join(f.dataRoot, draftsDirName, projectID+"-"+deliveryArtifact+draftSuffix)
	data, err := os.ReadFile(path)
	if err != nil {
		f.t.Fatalf("read draft %s: %v", path, err)
	}
	edited := strings.Replace(string(data), "To: "+toPlaceholder, "To: "+to, 1)
	if edited == string(data) {
		f.t.Fatalf("draft %s carries no %s To header to edit", path, toPlaceholder)
	}
	if err := os.WriteFile(path, []byte(edited), filePerm); err != nil {
		f.t.Fatalf("rewrite draft %s: %v", path, err)
	}
}

// appendDraftBody hand-edits the rendered draft body in place (appends one
// line after the header block), simulating an operator body edit.
func (f *fixture) appendDraftBody(projectID, line string) {
	f.t.Helper()
	path := filepath.Join(f.dataRoot, draftsDirName, projectID+"-"+deliveryArtifact+draftSuffix)
	data, err := os.ReadFile(path)
	if err != nil {
		f.t.Fatalf("read draft %s: %v", path, err)
	}
	edited := string(data) + line + "\n"
	if err := os.WriteFile(path, []byte(edited), filePerm); err != nil {
		f.t.Fatalf("rewrite draft %s: %v", path, err)
	}
}

// setOutboundYAML rewrites the fixture outbound.yaml (transmit on/off).
func (f *fixture) setOutboundYAML(content string) {
	f.t.Helper()
	if err := writeFile(f.configRoot, "outbound.yaml", content); err != nil {
		f.t.Fatalf("rewrite outbound.yaml: %v", err)
	}
}

// approveDelivery requests and immediately approves a delivery-approve
// approval bound to the given subject hash (the G5a shape).
func (f *fixture) approveDelivery(sha string) {
	f.t.Helper()
	id, err := f.apr.Request("artifact", sha, "delivery-approve")
	if err != nil {
		f.t.Fatalf("request approval: %v", err)
	}
	if err := f.apr.Decide(id, "approve", nil); err != nil {
		f.t.Fatalf("decide approval: %v", err)
	}
}

// currentArtifactSHA hashes the on-disk delivery-package.md.
func (f *fixture) currentArtifactSHA() string {
	f.t.Helper()
	data, err := os.ReadFile(filepath.Join(f.configRoot, f.code, "docs", "delivery-package.md"))
	if err != nil {
		f.t.Fatalf("read delivery artifact: %v", err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// receiptRows counts transmit_receipts rows for one delivery.
func (f *fixture) receiptRows(deliveryID string) int {
	f.t.Helper()
	var n int
	if err := f.st.DB().QueryRow(
		"SELECT COUNT(*) FROM transmit_receipts WHERE delivery_id = ?", deliveryID,
	).Scan(&n); err != nil {
		f.t.Fatalf("count transmit receipts: %v", err)
	}
	return n
}

// deliveryIDs returns all delivery row ids for the fixture project, oldest
// first.
func (f *fixture) deliveryIDs() []string {
	f.t.Helper()
	rows, err := f.st.DB().Query(
		"SELECT id FROM delivery WHERE project_id = ? ORDER BY rowid ASC", f.projectID,
	)
	if err != nil {
		f.t.Fatalf("list delivery ids: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			f.t.Fatalf("scan delivery id: %v", err)
		}
		out = append(out, id)
	}
	return out
}

// TestTransmitRequiresApproval pins the G5a re-check: a transmit with no
// approved delivery-approve approval is refused, no receipt row, no event.
func TestTransmitRequiresApproval(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("delivery-package.md", "package body\n")
	if _, err := f.svc.Send(f.projectID, "email", "delivery-package"); err != nil {
		t.Fatalf("send: %v", err)
	}
	_, err := f.svc.Transmit(f.projectID)
	if err == nil {
		t.Fatalf("transmit without approval must fail")
	}
	if !strings.Contains(err.Error(), "delivery-approve") {
		t.Errorf("error should name the missing delivery-approve approval, got %v", err)
	}
	if id, _, _, _, _ := f.deliveryRow(f.projectID); f.receiptRows(id) != 0 {
		t.Errorf("refused transmit must record no receipt row")
	}
	if contains(f.eventTypes("project", f.projectID), "outbound.transmitted") {
		t.Errorf("refused transmit must record no outbound.transmitted event")
	}
}

// TestTransmitHashDriftRefused pins the hash binding: the approval is bound
// to the artifact hash at approval time; overwriting the artifact on disk
// afterwards makes the transmit fail closed (stale binding).
func TestTransmitHashDriftRefused(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("delivery-package.md", "package body v1\n")
	if _, err := f.svc.Send(f.projectID, "email", "delivery-package"); err != nil {
		t.Fatalf("send: %v", err)
	}
	f.approveDelivery(f.currentArtifactSHA())
	f.writeArtifact("delivery-package.md", "package body v2 — drifted\n")
	_, err := f.svc.Transmit(f.projectID)
	if err == nil {
		t.Fatalf("transmit after hash drift must fail")
	}
	if !strings.Contains(err.Error(), "fail-closed") {
		t.Errorf("drift error should state fail-closed, got %v", err)
	}
	if id, _, _, _, _ := f.deliveryRow(f.projectID); f.receiptRows(id) != 0 {
		t.Errorf("drifted transmit must record no receipt row")
	}
}

// TestTransmitApprovalBoundToOldHashRefusedOnFreshDelivery pins the core of
// the current-hash-keyed approval lookup: approve hash v1, overwrite the
// artifact (v2), Send again (a fresh delivery row recording pkgHash=v2 — the
// first draft is removed first, as the operator moving it would), then
// Transmit. Only the approval lookup keyed to the CURRENT hash can refuse
// this: the fresh delivery's package_hash matches the on-disk artifact, so
// the package-drift check passes. Refusal expected, no receipt row, no event.
func TestTransmitApprovalBoundToOldHashRefusedOnFreshDelivery(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("delivery-package.md", "package body v1\n")
	if _, err := f.svc.Send(f.projectID, "email", "delivery-package"); err != nil {
		t.Fatalf("first send: %v", err)
	}
	f.approveDelivery(f.currentArtifactSHA())
	f.writeArtifact("delivery-package.md", "package body v2 — drifted\n")
	draftPath := filepath.Join(f.dataRoot, draftsDirName, f.projectID+"-delivery-package.md"+draftSuffix)
	if err := os.Remove(draftPath); err != nil {
		t.Fatalf("remove first draft: %v", err)
	}
	if _, err := f.svc.Send(f.projectID, "email", "delivery-package"); err != nil {
		t.Fatalf("second send: %v", err)
	}
	id, pkgHash, _, _, _ := f.deliveryRow(f.projectID)
	if pkgHash != f.currentArtifactSHA() {
		t.Fatalf("fresh delivery must record the current (v2) hash, got %q", pkgHash)
	}
	_, err := f.svc.Transmit(f.projectID)
	if err == nil {
		t.Fatalf("transmit with approval bound to the old hash must fail")
	}
	if !strings.Contains(err.Error(), "fail-closed") {
		t.Errorf("stale-binding error should state fail-closed, got %v", err)
	}
	if f.receiptRows(id) != 0 {
		t.Errorf("refused transmit must record no receipt row")
	}
	if contains(f.eventTypes("project", f.projectID), "outbound.transmitted") {
		t.Errorf("refused transmit must record no outbound.transmitted event")
	}
}

// TestTransmitDraftModeFallback pins the unavailable-transport branch: sidecar
// reports ErrSidecarUnavailable -> sent=false, draft_mode=true, NO error, NO
// receipt row, and the delivery stays accept-able.
func TestTransmitDraftModeFallback(t *testing.T) {
	f := newFixture(t)
	f.setOutboundYAML(transmitEnabledYAML)
	f.writeArtifact("delivery-package.md", "package body\n")
	if _, err := f.svc.Send(f.projectID, "email", "delivery-package"); err != nil {
		t.Fatalf("send: %v", err)
	}
	f.approveDelivery(f.currentArtifactSHA())
	f.setDraftTo(f.projectID, "customer@example.com")
	f.svc.SetSidecar(&fakeSidecar{fail: sidecar.ErrSidecarUnavailable})

	res, err := f.svc.Transmit(f.projectID)
	if err != nil {
		t.Fatalf("sidecar-unavailable transmit must fall back, not error: %v", err)
	}
	if sent, _ := res["sent"].(bool); sent {
		t.Errorf("sent must be false in draft mode, got %v", res)
	}
	if dm, _ := res["draft_mode"].(bool); !dm {
		t.Errorf("draft_mode must be true, got %v", res)
	}
	if id, _ := res["delivery_id"].(string); id == "" {
		t.Errorf("draft-mode result must carry delivery_id, got %v", res)
	}
	if id, _, _, _, _ := f.deliveryRow(f.projectID); f.receiptRows(id) != 0 {
		t.Errorf("draft-mode fallback must record no receipt row")
	}
	if contains(f.eventTypes("project", f.projectID), "outbound.transmitted") {
		t.Errorf("draft-mode fallback must record no outbound.transmitted event")
	}
}

// TestTransmitSuccessWritesReceipt pins the real-send path: the draft To is
// hand-edited to the real recipient (the operator step between send and
// transmit), a fake sidecar client gets the edited draft content, and the
// receipt row + event are recorded; a second transmit is refused (duplicate
// send).
func TestTransmitSuccessWritesReceipt(t *testing.T) {
	f := newFixture(t)
	f.setOutboundYAML(transmitEnabledYAML)
	body := "package body\n"
	f.writeArtifact("delivery-package.md", body)
	if _, err := f.svc.Send(f.projectID, "email", "delivery-package"); err != nil {
		t.Fatalf("send: %v", err)
	}
	f.approveDelivery(f.currentArtifactSHA())
	f.setDraftTo(f.projectID, "customer@example.com")
	fs := &fakeSidecar{}
	f.svc.SetSidecar(fs)

	res, err := f.svc.Transmit(f.projectID)
	if err != nil {
		t.Fatalf("transmit: %v", err)
	}
	if sent, _ := res["sent"].(bool); !sent {
		t.Fatalf("sent must be true, got %v", res)
	}
	if dm, _ := res["draft_mode"].(bool); dm {
		t.Errorf("draft_mode must be false on a real send, got %v", res)
	}
	msgID, _ := res["message_id"].(string)
	if msgID != "<msg-test-1@sidecar.local>" {
		t.Errorf("message_id = %q, want the sidecar-assigned id", msgID)
	}
	if fs.last.To != "customer@example.com" {
		t.Errorf("sidecar To = %q, want the hand-edited recipient", fs.last.To)
	}
	if fs.last.Subject != "ai-0001 delivery-package.md" {
		t.Errorf("sidecar Subject = %q, want the draft subject", fs.last.Subject)
	}
	if !strings.Contains(fs.last.Body, body) {
		t.Errorf("sidecar Body must carry the drafted artifact body, got %q", fs.last.Body)
	}
	deliveryID, _, _, _, _ := f.deliveryRow(f.projectID)
	if f.receiptRows(deliveryID) != 1 {
		t.Errorf("want exactly 1 receipt row after a real send")
	}
	var gotMsg, gotHash, gotSentAt string
	if err := f.st.DB().QueryRow(
		"SELECT COALESCE(message_id, ''), COALESCE(param_hash, ''), sent_at FROM transmit_receipts WHERE delivery_id = ?",
		deliveryID,
	).Scan(&gotMsg, &gotHash, &gotSentAt); err != nil {
		t.Fatalf("read receipt row: %v", err)
	}
	if gotMsg != msgID || gotHash != f.currentArtifactSHA() || gotSentAt == "" {
		t.Errorf("receipt row mismatch: message_id=%q param_hash=%q sent_at=%q", gotMsg, gotHash, gotSentAt)
	}
	if !contains(f.eventTypes("project", f.projectID), "outbound.transmitted") {
		t.Errorf("outbound.transmitted event missing after a real send")
	}
	if _, err := f.svc.Transmit(f.projectID); err == nil {
		t.Errorf("second transmit must be refused (duplicate send)")
	} else if !strings.Contains(err.Error(), "already transmitted") {
		t.Errorf("duplicate transmit error should state the refusal, got %v", err)
	}
}

// TestTransmitPlaceholderRecipientDraftModeFallback pins the recipient
// contract: the rendered draft always carries the operator@local placeholder
// To, and transmit with the un-edited placeholder (or an empty To) refuses to
// send — draft-mode fallback (sent=false, draft_mode=true, loud log), NO
// error, NO receipt row, NO event. A real send requires the operator to have
// hand-edited the draft To first.
func TestTransmitPlaceholderRecipientDraftModeFallback(t *testing.T) {
	f := newFixture(t)
	f.setOutboundYAML(transmitEnabledYAML)
	f.writeArtifact("delivery-package.md", "package body\n")
	if _, err := f.svc.Send(f.projectID, "email", "delivery-package"); err != nil {
		t.Fatalf("send: %v", err)
	}
	f.approveDelivery(f.currentArtifactSHA())
	fs := &fakeSidecar{}
	f.svc.SetSidecar(fs)

	res, err := f.svc.Transmit(f.projectID)
	if err != nil {
		t.Fatalf("placeholder-recipient transmit must fall back, not error: %v", err)
	}
	if sent, _ := res["sent"].(bool); sent {
		t.Errorf("sent must be false with an un-edited placeholder To, got %v", res)
	}
	if dm, _ := res["draft_mode"].(bool); !dm {
		t.Errorf("draft_mode must be true with an un-edited placeholder To, got %v", res)
	}
	if fs.last.To != "" {
		t.Errorf("no sidecar send may happen with an un-edited placeholder To, got %+v", fs.last)
	}
	if id, _, _, _, _ := f.deliveryRow(f.projectID); f.receiptRows(id) != 0 {
		t.Errorf("placeholder-recipient fallback must record no receipt row")
	}
	if contains(f.eventTypes("project", f.projectID), "outbound.transmitted") {
		t.Errorf("placeholder-recipient fallback must record no outbound.transmitted event")
	}
}

// TestTransmitEditedDraftBodyRefused pins the draft-body binding: a draft
// whose body was hand-edited after approval cannot ride the still-valid
// artifact hash — transmit refuses fail-closed (hard error, loud log), no
// receipt row, no event, even though the on-disk artifact itself is
// unchanged and the approval binding is current.
func TestTransmitEditedDraftBodyRefused(t *testing.T) {
	f := newFixture(t)
	f.setOutboundYAML(transmitEnabledYAML)
	f.writeArtifact("delivery-package.md", "package body\n")
	if _, err := f.svc.Send(f.projectID, "email", "delivery-package"); err != nil {
		t.Fatalf("send: %v", err)
	}
	f.approveDelivery(f.currentArtifactSHA())
	f.setDraftTo(f.projectID, "customer@example.com")
	f.appendDraftBody(f.projectID, "hand-edited extra line")
	fs := &fakeSidecar{}
	f.svc.SetSidecar(fs)

	_, err := f.svc.Transmit(f.projectID)
	if err == nil {
		t.Fatalf("transmit with an edited draft body must fail")
	}
	if !strings.Contains(err.Error(), "fail-closed") {
		t.Errorf("edited-body error should state fail-closed, got %v", err)
	}
	if fs.last.To != "" {
		t.Errorf("no sidecar send may happen with an edited draft body, got %+v", fs.last)
	}
	if id, _, _, _, _ := f.deliveryRow(f.projectID); f.receiptRows(id) != 0 {
		t.Errorf("refused transmit must record no receipt row")
	}
	if contains(f.eventTypes("project", f.projectID), "outbound.transmitted") {
		t.Errorf("refused transmit must record no outbound.transmitted event")
	}
}

// TestAcceptByID pins the explicit-id acceptance handle: AcceptByID targets
// the named delivery row, the latest-row fallback still works, and an unknown
// id fails closed.
func TestAcceptByID(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("delivery-package.md", "package body\n")
	f.writeArtifact("review-plan.md", "review body\n")
	if _, err := f.svc.Send(f.projectID, "email", "delivery-package"); err != nil {
		t.Fatalf("first send: %v", err)
	}
	if _, err := f.svc.Send(f.projectID, "email", "review-plan"); err != nil {
		t.Fatalf("second send: %v", err)
	}
	ids := f.deliveryIDs()
	if len(ids) != 2 {
		t.Fatalf("want 2 delivery rows, got %d", len(ids))
	}
	res, err := f.svc.AcceptByID(ids[0])
	if err != nil {
		t.Fatalf("accept by id: %v", err)
	}
	if got, _ := res["id"].(string); got != ids[0] {
		t.Errorf("accept by id returned %q, want %q", got, ids[0])
	}
	for i, id := range ids {
		_, _, _, _, acceptedAt := f.deliveryRowByIndex(i)
		if i == 0 && acceptedAt == "" {
			t.Errorf("explicitly accepted delivery %s must carry accepted_at", id)
		}
		if i == 1 && acceptedAt != "" {
			t.Errorf("delivery %s must stay unaccepted before the latest-row accept", id)
		}
	}
	latest, err := f.svc.Accept(f.projectID)
	if err != nil {
		t.Fatalf("accept latest fallback: %v", err)
	}
	if got, _ := latest["id"].(string); got != ids[1] {
		t.Errorf("latest-row accept returned %q, want the newest delivery %q", got, ids[1])
	}
	if _, err := f.svc.AcceptByID("del-missing"); err == nil {
		t.Errorf("accept of an unknown delivery id must fail")
	} else if !strings.Contains(err.Error(), "not found") {
		t.Errorf("unknown id error should state not found, got %v", err)
	}
}

// deliveryRowByIndex reads the i-th delivery row (rowid ASC) for the fixture
// project.
func (f *fixture) deliveryRowByIndex(i int) (id, pkgHash, channel, sentAt, acceptedAt string) {
	f.t.Helper()
	rows, err := f.st.DB().Query(
		"SELECT id, package_hash, channel, COALESCE(sent_at, ''), COALESCE(accepted_at, '') "+
			"FROM delivery WHERE project_id = ? ORDER BY rowid ASC LIMIT 1 OFFSET ?", f.projectID, i,
	)
	if err != nil {
		f.t.Fatalf("read delivery row %d: %v", i, err)
	}
	defer rows.Close()
	if !rows.Next() {
		f.t.Fatalf("no delivery row at index %d", i)
	}
	if err := rows.Scan(&id, &pkgHash, &channel, &sentAt, &acceptedAt); err != nil {
		f.t.Fatalf("scan delivery row %d: %v", i, err)
	}
	return id, pkgHash, channel, sentAt, acceptedAt
}

// TestTransmitPopulatesInReplyToFromEmailLead pins the M2 task 8 threading:
// when the project's lead is an email lead, transmit threads the reply via
// In-Reply-To carrying the inbound Message-ID; a non-email lead leaves it
// empty (threading is best-effort, never a send blocker).
func TestTransmitPopulatesInReplyToFromEmailLead(t *testing.T) {
	f := newFixture(t)
	f.setOutboundYAML(transmitEnabledYAML)

	sendAndTransmit := func(projectID, code string) sidecar.SendEmailRequest {
		f.t.Helper()
		path := filepath.Join(f.configRoot, code, "docs", "delivery-package.md")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			f.t.Fatalf("mkdir docs: %v", err)
		}
		if err := os.WriteFile(path, []byte("package body "+code+"\n"), 0o644); err != nil {
			f.t.Fatalf("write artifact: %v", err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			f.t.Fatalf("read artifact: %v", err)
		}
		sum := sha256.Sum256(data)
		if _, err := f.svc.Send(projectID, "email", "delivery-package"); err != nil {
			f.t.Fatalf("send for %s: %v", projectID, err)
		}
		f.approveDelivery(hex.EncodeToString(sum[:]))
		f.setDraftTo(projectID, "customer@example.com")
		fs := &fakeSidecar{}
		f.svc.SetSidecar(fs)
		if _, err := f.svc.Transmit(projectID); err != nil {
			f.t.Fatalf("transmit for %s: %v", projectID, err)
		}
		return fs.last
	}

	// Baseline: the fixture lead is manual, so no threading header.
	last := sendAndTransmit(f.projectID, f.code)
	if last.InReplyTo != "" {
		t.Errorf("InReplyTo = %q for a manual lead, want empty", last.InReplyTo)
	}

	// Email lead: a second project whose lead carries an inbound Message-ID.
	if _, err := f.st.DB().Exec(
		"INSERT INTO leads (id, source, external_ref, title, status, raw_hash, policy_snapshot_json, created_at, updated_at) "+
			"VALUES ('lead-email', 'email', '<lead-9@example.com>', 'Email lead', 'new', NULL, NULL, ?, ?)",
		fixtureTS, fixtureTS,
	); err != nil {
		f.t.Fatalf("seed email lead: %v", err)
	}
	if _, err := f.st.DB().Exec(
		"INSERT INTO projects (id, lead_id, code, repo_url, status, created_at, archived_at) "+
			"VALUES ('proj-email', 'lead-email', 'ai-0002', '', 'active', ?, NULL)",
		fixtureTS,
	); err != nil {
		f.t.Fatalf("seed email project: %v", err)
	}
	last = sendAndTransmit("proj-email", "ai-0002")
	if last.InReplyTo != "<lead-9@example.com>" {
		t.Errorf("InReplyTo = %q, want the inbound message_id", last.InReplyTo)
	}
}
