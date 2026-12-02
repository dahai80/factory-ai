package rpc

import (
	"bufio"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/approvals"
	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/dispatch"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/gates"
	"github.com/dahai80/factory-ai/internal/lead"
	"github.com/dahai80/factory-ai/internal/outbound"
	"github.com/dahai80/factory-ai/internal/retro"
	"github.com/dahai80/factory-ai/internal/sm"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/studioclient"
	"github.com/dahai80/factory-ai/internal/tree"
)

// mustJSON marshals v or fails the test; handler params are raw JSON.
func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal test params: %v", err)
	}
	return b
}

// fixture wires the full M0 dependency set over a temp dir: store, event
// log, tree, config (testdata/valid: S0 producer req/glm, reviewer rev/kimi),
// evaluator, state machine, approvals, lead service, and the rpc Service.
// The projects root is seeded with a non-matching dir so the ai-XXXX scan
// starts at 1, and an ai-template docs skeleton.
type fixture struct {
	t            *testing.T
	root         string
	projectsRoot string
	stageCount   int
	st           *store.Store
	evlog        *events.Log
	tr           *tree.Tree
	cfg          *config.Config
	smm          *sm.Machine
	svc          *Service
	leadID       string
	nextRow      int
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	root := t.TempDir()
	st, err := store.Open(filepath.Join(root, "ctrl.db"))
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
	evlog := events.New(st.DB())
	tr := tree.New(root)
	cfg, err := config.Load(filepath.Join("testdata", "valid"))
	if err != nil {
		t.Fatalf("load config fixture: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate config fixture: %v", err)
	}
	templateRoot := filepath.Join(root, "ai-template")
	if err := writeFile(filepath.Join(templateRoot, "docs"), "README.md", "# template docs\n"); err != nil {
		t.Fatalf("seed template: %v", err)
	}
	projectsRoot := filepath.Join(root, "projects")
	if err := os.MkdirAll(filepath.Join(projectsRoot, "leads"), 0o755); err != nil {
		t.Fatalf("seed projects root: %v", err)
	}
	ev := gates.New(st, &cfg.Pipeline, root)
	smm := sm.New(&cfg.Pipeline, st, evlog)
	apr := approvals.New(st, evlog)
	leads := lead.New(st, evlog, tr, []byte("policy"))
	svc := New(st, evlog, tr, cfg, ev, smm, apr, leads, projectsRoot, templateRoot)
	svc.SetRetro(retro.New(cfg, st, evlog, apr, projectsRoot))
	f := &fixture{t: t, root: root, projectsRoot: projectsRoot, st: st, evlog: evlog, tr: tr, cfg: cfg, smm: smm, svc: svc, stageCount: len(cfg.Pipeline.Stages)}
	lrow, created, err := leads.Create("manual", "ref-1", "Test lead", []byte("body"), nil)
	if err != nil || !created {
		t.Fatalf("seed lead: created=%t err=%v", created, err)
	}
	f.leadID = lrow.ID
	return f
}

// writeFile creates dir then writes one file inside it.
func writeFile(dir, name, content string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644)
}

// createProject runs project.create for the fixture lead and returns the
// result map (id, code, status).
func (f *fixture) createProject() map[string]any {
	f.t.Helper()
	res, err := f.svc.projectCreate(mustJSON(f.t, map[string]any{"lead_id": f.leadID}))
	if err != nil {
		f.t.Fatalf("project.create: %v", err)
	}
	return res.(map[string]any)
}

// projectIDOf extracts the created project id.
func (f *fixture) projectIDOf(res map[string]any) string {
	f.t.Helper()
	id, _ := res["id"].(string)
	if id == "" {
		f.t.Fatalf("project.create returned no id: %v", res)
	}
	return id
}

// seedG0 writes the S0 review artifact through the tree, inserts the
// artifacts row, submits a passing review, and requests+approves the
// screen-accept approval bound to the artifact hash - the full G0 pass set.
func (f *fixture) seedG0(projectID string) string {
	f.t.Helper()
	data := []byte("screening ok")
	rel, sha, _, err := f.tr.WriteLeadRaw(f.leadID, "review-s0.md", data)
	if err != nil {
		f.t.Fatalf("write review artifact: %v", err)
	}
	f.nextRow++
	if _, err := f.st.DB().Exec(
		"INSERT INTO artifacts (id, project_id, stage, rel_path, sha256, size, media_type, classification, created_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		fmt.Sprintf("art-%d", f.nextRow), projectID, "S0", rel, sha, len(data), "text/markdown", "", fixtureTS,
	); err != nil {
		f.t.Fatalf("insert artifacts row: %v", err)
	}
	if _, err := f.svc.reviewSubmit(mustJSON(f.t, map[string]any{
		"project_id": projectID, "stage": "S0", "artifact": "review-s0.md",
		"verdict": "pass", "reviewer": "rev",
	})); err != nil {
		f.t.Fatalf("seed review submit: %v", err)
	}
	aprRes, err := f.svc.approvalRequest(mustJSON(f.t, map[string]any{
		"subject_type": "artifact", "subject_hash": sha, "action": "screen-accept",
	}))
	if err != nil {
		f.t.Fatalf("seed approval request: %v", err)
	}
	aprID, ok := aprRes.(map[string]any)["id"].(int64)
	if !ok {
		f.t.Fatalf("approval.request returned no int64 id: %v", aprRes)
	}
	if _, err := f.svc.approvalDecide(mustJSON(f.t, map[string]any{
		"id": aprID, "decision": "approve",
	})); err != nil {
		f.t.Fatalf("seed approval decide: %v", err)
	}
	return sha
}

const fixtureTS = "2026-11-27T00:00:00Z"

// openStageState reads (stage, state) for the project's most recent open
// run, or reports none found.
func openStageState(t *testing.T, db *sql.DB, projectID string) (string, string, bool) {
	t.Helper()
	var stage, state string
	err := db.QueryRow(
		"SELECT stage, state FROM stage_runs WHERE project_id = ? AND finished_at IS NULL ORDER BY rowid DESC LIMIT 1",
		projectID,
	).Scan(&stage, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", false
	}
	if err != nil {
		t.Fatalf("read open stage run: %v", err)
	}
	return stage, state, true
}

func eventTypes(t *testing.T, evlog *events.Log, entity, entityID string) []string {
	t.Helper()
	evs, err := evlog.Query(entity, entityID)
	if err != nil {
		t.Fatalf("query events: %v", err)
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

// startServer runs the service on a real UDS socket under a temp dir and
// returns the socket path plus a stop func.
func (f *fixture) startServer() (sockPath string, stop func()) {
	f.t.Helper()
	// darwin limits unix socket paths to ~104 bytes; the default temp root
	// exceeds that, so the socket dir lives directly under /tmp.
	dir, err := os.MkdirTemp("/tmp", "bzs-")
	if err != nil {
		f.t.Fatalf("create socket dir: %v", err)
	}
	f.t.Cleanup(func() { _ = os.RemoveAll(dir) })
	ln, listenErr := Listen(dir)
	if listenErr != nil {
		f.t.Fatalf("listen: %v", listenErr)
	}
	done := make(chan struct{})
	go func() {
		if err := f.svc.Serve(ln); err != nil {
			f.t.Errorf("serve: %v", err)
		}
		close(done)
	}()
	sockPath = filepath.Join(dir, "factory-ai.sock")
	stop = func() {
		_ = ln.Close()
		<-done
	}
	return sockPath, stop
}

// roundTrip dials the socket, sends one request line, and returns the
// decoded response envelope.
func roundTrip(t *testing.T, sockPath string, line string) map[string]any {
	t.Helper()
	conn, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte(line + "\n")); err != nil {
		t.Fatalf("write request: %v", err)
	}
	reader := bufio.NewReader(conn)
	lineBytes, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	var env map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(lineBytes)), &env); err != nil {
		t.Fatalf("decode response %q: %v", lineBytes, err)
	}
	return env
}

func TestHelloOverUDS(t *testing.T) {
	f := newFixture(t)
	sock, stop := f.startServer()
	defer stop()
	env := roundTrip(t, sock, `{"id":7,"method":"rpc.hello","params":{}}`)
	if env["jsonrpc"] != "2.0" {
		t.Fatalf("want jsonrpc 2.0, got %v", env["jsonrpc"])
	}
	if id, ok := env["id"].(float64); !ok || id != 7 {
		t.Fatalf("want id echoed as 7, got %v", env["id"])
	}
	res, ok := env["result"].(map[string]any)
	if !ok {
		t.Fatalf("want result object, got %v", env["result"])
	}
	if res["name"] != "factory-ai" || res["version"] != "0.1.0" {
		t.Fatalf("want {factory-ai 0.1.0} binding, got %v", res)
	}
}

func TestUnknownMethodReturns32601(t *testing.T) {
	f := newFixture(t)
	sock, stop := f.startServer()
	defer stop()
	env := roundTrip(t, sock, `{"id":1,"method":"nope.method","params":{}}`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("want error object, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32601 {
		t.Fatalf("want -32601, got %v", errObj["code"])
	}
	if _, has := env["result"]; has {
		t.Fatalf("error response must not carry a result")
	}
}

func TestOutboundSendFailsClosedWithoutBackend(t *testing.T) {
	f := newFixture(t)
	sock, stop := f.startServer()
	defer stop()
	env := roundTrip(t, sock, `{"id":2,"method":"outbound.send","params":{"project_id":"p","channel":"email","payload_ref":"a"}}`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("want error object, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32000 {
		t.Fatalf("want -32000, got %v", code)
	}
	if msg, _ := errObj["message"].(string); msg != "outbound service not initialized" {
		t.Fatalf("want fail-closed message, got %q", msg)
	}
}

func TestParseErrorReturns32700(t *testing.T) {
	f := newFixture(t)
	sock, stop := f.startServer()
	defer stop()
	env := roundTrip(t, sock, `{definitely not json`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("want error object, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32700 {
		t.Fatalf("want -32700, got %v", errObj["code"])
	}
}

func TestUnknownParamReturns32602(t *testing.T) {
	f := newFixture(t)
	res, err := f.svc.projectCreate(mustJSON(t, map[string]any{"lead_id": f.leadID, "bogus_field": 1}))
	if err == nil {
		t.Fatalf("want -32602 for unknown param, got %v", res)
	}
	var re *rpcError
	if !errors.As(err, &re) || re.code != -32602 {
		t.Fatalf("want typed -32602 error, got %v", err)
	}
}

func TestProjectCreateScaffoldAndCodes(t *testing.T) {
	f := newFixture(t)
	p1 := f.createProject()
	if p1["code"] != "ai-0001" {
		t.Fatalf("want ai-0001 (scan skips non-matching dirs), got %v", p1["code"])
	}
	p2 := f.createProject()
	if p2["code"] != "ai-0002" {
		t.Fatalf("want ai-0002, got %v", p2["code"])
	}
	// Skeleton copied verbatim from the template.
	skel, err := os.ReadFile(filepath.Join(f.root, "projects", "ai-0001", "docs", "README.md"))
	if err != nil {
		t.Fatalf("docs skeleton missing: %v", err)
	}
	if string(skel) != "# template docs\n" {
		t.Fatalf("skeleton content drifted: %q", skel)
	}
	// Rows: status active, distinct ids.
	for _, id := range []string{f.projectIDOf(p1), f.projectIDOf(p2)} {
		var status string
		if err := f.st.DB().QueryRow("SELECT status FROM projects WHERE id = ?", id).Scan(&status); err != nil {
			t.Fatalf("read project row %s: %v", id, err)
		}
		if status != "active" {
			t.Fatalf("want active project, got %q", status)
		}
	}
	if err := f.evlog.Verify(); err != nil {
		t.Fatalf("event chain verify: %v", err)
	}
}

func TestProjectCreateAllocatesMaxPlusOne(t *testing.T) {
	f := newFixture(t)
	seed := filepath.Join(f.root, "projects", "ai-0007")
	if err := os.MkdirAll(seed, 0o755); err != nil {
		t.Fatalf("seed ai-0007: %v", err)
	}
	p := f.createProject()
	if p["code"] != "ai-0008" {
		t.Fatalf("want max+1 ai-0008, got %v", p["code"])
	}
}

func TestProjectCreateUnknownLeadFails(t *testing.T) {
	f := newFixture(t)
	if _, err := f.svc.projectCreate(mustJSON(t, map[string]any{"lead_id": "lead-missing"})); err == nil {
		t.Fatalf("want fail-closed error on unknown lead")
	}
}

func TestProjectCreateMissingTemplateFails(t *testing.T) {
	f := newFixture(t)
	f.svc.templateRoot = filepath.Join(f.root, "no-such-template")
	if _, err := f.svc.projectCreate(mustJSON(t, map[string]any{"lead_id": f.leadID})); err == nil {
		t.Fatalf("want fail-closed error on missing ai-template")
	}
}

func TestProjectCreateScaffoldFailureCleansUpOrphan(t *testing.T) {
	f := newFixture(t)
	// Broken symlink after "docs" in ReadDir order: docs/ scaffolds fine,
	// then the symlink read fails mid-scaffold, exercising the orphan
	// cleanup path (row rollback + dir removal).
	if err := os.Symlink(filepath.Join(f.root, "no-such-target"),
		filepath.Join(f.root, "ai-template", "z-broken")); err != nil {
		t.Fatalf("seed broken symlink: %v", err)
	}
	res, err := f.svc.projectCreate(mustJSON(t, map[string]any{"lead_id": f.leadID}))
	if err == nil {
		t.Fatalf("want fail-closed error on mid-scaffold failure, got %v", res)
	}
	var rows int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM projects").Scan(&rows); err != nil {
		t.Fatalf("count projects: %v", err)
	}
	if rows != 0 {
		t.Fatalf("want no projects row after failed create, got %d", rows)
	}
	var events int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM events WHERE type = 'project.created'").Scan(&events); err != nil {
		t.Fatalf("count project.created events: %v", err)
	}
	if events != 0 {
		t.Fatalf("want no project.created event after failed create, got %d", events)
	}
	if _, err := os.Stat(filepath.Join(f.root, "projects", "ai-0001")); !os.IsNotExist(err) {
		t.Fatalf("want scaffolded ai-0001 removed after failed create, stat err=%v", err)
	}
	// The template is repaired, so the next allocation must restart at
	// ai-0001 instead of advancing past the cleaned-up orphan.
	if err := os.Remove(filepath.Join(f.root, "ai-template", "z-broken")); err != nil {
		t.Fatalf("remove broken symlink: %v", err)
	}
	p := f.createProject()
	if p["code"] != "ai-0001" {
		t.Fatalf("want next create to reuse ai-0001, got %v", p["code"])
	}
}

func TestProjectCreatePreexistingTargetLeftInPlace(t *testing.T) {
	f := newFixture(t)
	// A non-directory ai-0001 at the projects root is invisible to the code
	// scan (IsDir filter), so the allocation lands on ai-0001, the scaffold
	// fails closed, and the pre-existing path is NOT this call's creation:
	// it must be left untouched while the row rolls back.
	if err := writeFile(filepath.Join(f.root, "projects"), "ai-0001", "not a project dir\n"); err != nil {
		t.Fatalf("seed pre-existing target file: %v", err)
	}
	if _, err := f.svc.projectCreate(mustJSON(t, map[string]any{"lead_id": f.leadID})); err == nil {
		t.Fatalf("want fail-closed error on pre-existing target path")
	}
	var rows int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM projects").Scan(&rows); err != nil {
		t.Fatalf("count projects: %v", err)
	}
	if rows != 0 {
		t.Fatalf("want no projects row after failed create, got %d", rows)
	}
	content, err := os.ReadFile(filepath.Join(f.root, "projects", "ai-0001"))
	if err != nil {
		t.Fatalf("pre-existing path was removed: %v", err)
	}
	if string(content) != "not a project dir\n" {
		t.Fatalf("pre-existing file content drifted: %q", content)
	}
}

func TestReviewSubmitFamilyCollision(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	res, err := f.svc.reviewSubmit(mustJSON(t, map[string]any{
		"project_id": projectID, "stage": "S0", "artifact": "review-s0.md",
		"verdict": "pass", "reviewer": "req",
	}))
	if err == nil {
		t.Fatalf("want independence violation for reviewer req (family glm == producer glm), got %v", res)
	}
	var n int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM review_results").Scan(&n); err != nil {
		t.Fatalf("count review_results: %v", err)
	}
	if n != 0 {
		t.Fatalf("no row must be written on violation, found %d", n)
	}
	types := eventTypes(t, f.evlog, "project", "")
	if !contains(types, "review.rejected") {
		t.Fatalf("want review.rejected event, got %v", types)
	}
	if err := f.evlog.Verify(); err != nil {
		t.Fatalf("chain verify: %v", err)
	}
}

func TestReviewSubmitHappyPath(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	if _, err := f.svc.reviewSubmit(mustJSON(t, map[string]any{
		"project_id": projectID, "stage": "S0", "artifact": "review-s0.md",
		"verdict": "pass", "reviewer": "rev",
	})); err != nil {
		t.Fatalf("review submit: %v", err)
	}
	var family string
	if err := f.st.DB().QueryRow(
		"SELECT reviewer_model_family FROM review_results WHERE project_id = ?", projectID,
	).Scan(&family); err != nil {
		t.Fatalf("read review row: %v", err)
	}
	if family != "kimi" {
		t.Fatalf("want reviewer family kimi from team.yaml, got %q", family)
	}
}

func TestReviewSubmitUnknownReviewerOrStageFails(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	for _, params := range []map[string]any{
		{"project_id": projectID, "stage": "S0", "artifact": "review-s0.md", "verdict": "pass", "reviewer": "ghost"},
		{"project_id": projectID, "stage": "S9", "artifact": "x.md", "verdict": "pass", "reviewer": "rev"},
	} {
		if _, err := f.svc.reviewSubmit(mustJSON(t, params)); err == nil {
			t.Fatalf("want fail-closed error for %v", params["reviewer"])
		}
	}
}

// TestSelfApprovalBlocked pins the M2 self-approval rule: the producing
// member of a dispatched artifact (the runs.role of the stage's most recent
// run — dispatch writes the team.yaml worker name there) must never review
// their own artifact. The block fires before the family check (reviewer ==
// producer implies same family, which would mask the specific reason) and
// refuses with no review_results row plus one review.rejected event. An
// independent reviewer accepts the same artifact, an artifact without
// dispatched provenance (no artifacts row) passes the block, and a
// dispatched-shape artifacts row whose producing run vanished refuses
// defensively instead of silently skipping the check.
func TestSelfApprovalBlocked(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	// Dispatched provenance: one ok runs row for S0 whose role is the S0
	// producer, plus the artifacts row its write-back would have recorded
	// (<code>/docs/<output>.md).
	if _, err := f.st.DB().Exec(
		"INSERT INTO runs (id, project_id, stage, role, task_id, status, tokens_spent, created_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, 0, ?)",
		"run-self-1", projectID, "S0", "req", projectID+"-S0", "ok", fixtureTS,
	); err != nil {
		t.Fatalf("seed runs row: %v", err)
	}
	if _, err := f.st.DB().Exec(
		"INSERT INTO artifacts (id, project_id, stage, rel_path, sha256, size, media_type, classification, created_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		"art-self-1", projectID, "S0", "ai-0001/docs/requirements-brief.md", "", 0, "text/markdown", "", fixtureTS,
	); err != nil {
		t.Fatalf("seed artifacts row: %v", err)
	}

	// The producing member reviews their own artifact: refused with the
	// pinned -32000 reason, no row, one review.rejected event.
	_, err := f.svc.reviewSubmit(mustJSON(t, map[string]any{
		"project_id": projectID, "stage": "S0", "artifact": "requirements-brief.md",
		"verdict": "pass", "reviewer": "req",
	}))
	if err == nil {
		t.Fatalf("want self-approval refusal for producer req")
	}
	if !strings.Contains(err.Error(), "review: self-approval blocked (reviewer req produced this artifact)") {
		t.Fatalf("want self-approval reason, got: %v", err)
	}
	// The plain business error lands in the -32000 server range at the wire
	// (errorResponse), the same mapping pinned for the independence violation.
	var n int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM review_results").Scan(&n); err != nil {
		t.Fatalf("count review_results: %v", err)
	}
	if n != 0 {
		t.Fatalf("no row must be written on self-approval block, found %d", n)
	}
	types := eventTypes(t, f.evlog, "project", "")
	if !contains(types, "review.rejected") {
		t.Fatalf("want review.rejected event, got %v", types)
	}

	// An independent reviewer accepts the same artifact.
	if _, err := f.svc.reviewSubmit(mustJSON(t, map[string]any{
		"project_id": projectID, "stage": "S0", "artifact": "requirements-brief.md",
		"verdict": "pass", "reviewer": "rev",
	})); err != nil {
		t.Fatalf("independent reviewer must pass: %v", err)
	}

	// Manual/M0-era artifact (no dispatched provenance): the block is inert.
	// Producer req can review stage S1's artifact because no artifacts row
	// exists for it there (and the families differ, glm vs kimi).
	if _, err := f.svc.reviewSubmit(mustJSON(t, map[string]any{
		"project_id": projectID, "stage": "S1", "artifact": "quote",
		"verdict": "pass", "reviewer": "req",
	})); err != nil {
		t.Fatalf("artifact without dispatched provenance must pass the block: %v", err)
	}

	// Defensive fail-closed: a dispatched-shape artifacts row whose producing
	// runs row is gone refuses rather than skipping the check.
	if _, err := f.st.DB().Exec("DELETE FROM runs WHERE id = 'run-self-1'"); err != nil {
		t.Fatalf("remove runs row: %v", err)
	}
	if _, err := f.st.DB().Exec("DELETE FROM review_results"); err != nil {
		t.Fatalf("clear review rows: %v", err)
	}
	_, err = f.svc.reviewSubmit(mustJSON(t, map[string]any{
		"project_id": projectID, "stage": "S0", "artifact": "requirements-brief.md",
		"verdict": "pass", "reviewer": "rev",
	}))
	if err == nil || !strings.Contains(err.Error(), "no producing run") {
		t.Fatalf("want defensive fail-closed refusal, got: %v", err)
	}
	if err := f.evlog.Verify(); err != nil {
		t.Fatalf("chain verify: %v", err)
	}
}

func TestTransitionWithoutGateSatisfactionBlocks(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	if _, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "S0"})); err != nil {
		t.Fatalf("start S0: %v", err)
	}
	_, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "S1"}))
	if err == nil {
		t.Fatalf("want gate failure on G0 (no artifacts, reviews, approvals)")
	}
	if !strings.Contains(err.Error(), "gate") {
		t.Fatalf("error must carry the gate reason, got: %v", err)
	}
	// The blocked overlay is set by sm.Advance(gateOK=false), which the
	// transition service routes through - never by direct SQL here.
	stage, state, ok := openStageState(t, f.st.DB(), projectID)
	if !ok {
		t.Fatalf("S0 run must still be open after blocked transition")
	}
	if stage != "S0" || state != "blocked" {
		t.Fatalf("want S0 blocked overlay, got stage=%s state=%s", stage, state)
	}
	types := eventTypes(t, f.evlog, "project", "")
	if !contains(types, "gate.failed") {
		t.Fatalf("want gate.failed event, got %v", types)
	}
	if err := f.evlog.Verify(); err != nil {
		t.Fatalf("chain verify: %v", err)
	}
}

func TestTransitionHappyPathS0ToS1(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	f.seedG0(projectID)
	if _, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "S0"})); err != nil {
		t.Fatalf("start S0: %v", err)
	}
	res, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "S1"}))
	if err != nil {
		t.Fatalf("transition S0->S1 with full G0 set: %v", err)
	}
	stage, state, ok := openStageState(t, f.st.DB(), projectID)
	if !ok || stage != "S1" || state != "running" {
		t.Fatalf("want S1 running, got stage=%s state=%s ok=%t", stage, state, ok)
	}
	if status, _ := res.(map[string]any)["status"].(string); status != "active" {
		t.Fatalf("want active status in result, got %v", res)
	}
}

func TestTransitionRejectsNonNextStage(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	if _, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "S0"})); err != nil {
		t.Fatalf("start S0: %v", err)
	}
	// Current open stage is S0; S0 itself is declared but not the next
	// stage - routing error before any gate evaluation or mutation.
	_, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "S0"}))
	if err == nil {
		t.Fatalf("want error for non-next stage transition")
	}
	if !strings.Contains(err.Error(), "next stage") {
		t.Fatalf("error must name the next-stage rule: %v", err)
	}
	stage, state, ok := openStageState(t, f.st.DB(), projectID)
	if !ok || stage != "S0" || state != "running" {
		t.Fatalf("non-next transition must not mutate, got stage=%s state=%s", stage, state)
	}
}

func TestTransitionTerminalRejectAndLose(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	if _, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "reject", "reason": "no fit"})); err != nil {
		t.Fatalf("reject: %v", err)
	}
	var status string
	if err := f.st.DB().QueryRow("SELECT status FROM projects WHERE id = ?", projectID).Scan(&status); err != nil {
		t.Fatalf("read status: %v", err)
	}
	if status != "rejected" {
		t.Fatalf("want rejected, got %q", status)
	}
	projectID2 := f.projectIDOf(f.createProject())
	if _, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID2, "to_state": "lost_bid", "reason": "priced out"})); err != nil {
		t.Fatalf("lose: %v", err)
	}
	if err := f.st.DB().QueryRow("SELECT status FROM projects WHERE id = ?", projectID2).Scan(&status); err != nil {
		t.Fatalf("read status 2: %v", err)
	}
	if status != "lost_bid" {
		t.Fatalf("want lost_bid, got %q", status)
	}
}

func TestTransitionFirstStageOnlyOnFreshProject(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	_, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "S1"}))
	if err == nil {
		t.Fatalf("want error: fresh project must start at the first declared stage")
	}
	if !strings.Contains(err.Error(), "first declared stage") {
		t.Fatalf("error should name the first-stage rule: %v", err)
	}
}

// stubReadiness satisfies ReadinessAPI for the dispatch test.
type stubReadiness struct {
	status any
	probed string
}

func (s *stubReadiness) Status() any { return s.status }

func (s *stubReadiness) Probe(name string) (any, error) {
	if name == "boom" {
		return nil, fmt.Errorf("probe failure: boom")
	}
	s.probed = name
	return map[string]any{"item": name, "status": "pass"}, nil
}

func TestReadinessDispatch(t *testing.T) {
	f := newFixture(t)
	// Not initialized: fail closed with the pinned -32000 error.
	if _, err := f.svc.readinessStatus(nil); err == nil {
		t.Fatalf("want fail-closed readiness error before registration")
	}
	stub := &stubReadiness{status: map[string]any{"open": true}}
	f.svc.SetReadiness(stub)
	res, err := f.svc.readinessStatus(nil)
	if err != nil {
		t.Fatalf("readiness.status after registration: %v", err)
	}
	if open, _ := res.(map[string]any)["open"].(bool); !open {
		t.Fatalf("want open=true from stub, got %v", res)
	}
	probe, err := f.svc.readinessProbe(mustJSON(t, map[string]any{"item": "P1"}))
	if err != nil || probe.(map[string]any)["item"] != "P1" {
		t.Fatalf("readiness.probe: res=%v err=%v", probe, err)
	}
	if _, err := f.svc.readinessProbe(mustJSON(t, map[string]any{"item": "boom"})); err == nil {
		t.Fatalf("want probe error propagated")
	}
}

func TestLeadListGet(t *testing.T) {
	f := newFixture(t)
	res, err := f.svc.leadList(nil)
	if err != nil {
		t.Fatalf("lead.list: %v", err)
	}
	rows := res.([]leadRow)
	if len(rows) != 1 || rows[0].ID != f.leadID {
		t.Fatalf("want seeded lead, got %+v", rows)
	}
	getRes, err := f.svc.leadGet(mustJSON(t, map[string]any{"id": f.leadID}))
	if err != nil {
		t.Fatalf("lead.get: %v", err)
	}
	if getRes.(leadRow).Source != "manual" {
		t.Fatalf("want manual source, got %v", getRes)
	}
	if _, err := f.svc.leadGet(mustJSON(t, map[string]any{"id": "lead-missing"})); err == nil {
		t.Fatalf("want not-found error")
	}
}

func TestApprovalRequestDecideListOverRPC(t *testing.T) {
	f := newFixture(t)
	reqRes, err := f.svc.approvalRequest(mustJSON(t, map[string]any{
		"subject_type": "artifact", "subject_hash": "deadbeef", "action": "quote-approve",
	}))
	if err != nil {
		t.Fatalf("approval.request: %v", err)
	}
	id := reqRes.(map[string]any)["id"].(int64)
	if _, err := f.svc.approvalDecide(mustJSON(t, map[string]any{"id": id, "decision": "approve"})); err != nil {
		t.Fatalf("approval.decide: %v", err)
	}
	listRes, err := f.svc.approvalList(nil)
	if err != nil {
		t.Fatalf("approval.list: %v", err)
	}
	rows := listRes.(map[string]any)["approvals"].([]approvals.Row)
	if len(rows) != 1 || rows[0].Status != "approved" || rows[0].DecidedAt == "" {
		t.Fatalf("want one approved row with decided_at, got %+v", rows)
	}
	// Decide-after-decide surfaces as an error through the rpc layer too.
	if _, err := f.svc.approvalDecide(mustJSON(t, map[string]any{"id": id, "decision": "reject"})); err == nil {
		t.Fatalf("want decide-after-decide error")
	}
}

// TestApprovalDecidePriceOverrideValidation pins the RPC-boundary validation
// of price_override on approval.decide: nil keeps the legacy unchanged
// behavior, a whitespace-trimmed empty string clears the price, and any other
// value must be a positive price with up to 12 integer digits and at most 2
// decimals - otherwise -32602 with no decision applied.
func TestApprovalDecidePriceOverrideValidation(t *testing.T) {
	f := newFixture(t)
	strPtr := func(s string) *string { return &s }

	cases := []struct {
		name    string
		price   *string
		wantErr bool
		wantMax string
	}{
		{"plain decimal", strPtr("12800.00"), false, `{"price_override":"12800.00"}`},
		{"integer", strPtr("12800"), false, `{"price_override":"12800"}`},
		{"zero", strPtr("0"), true, ""},
		{"zero decimal", strPtr("0.00"), true, ""},
		{"non numeric", strPtr("abc"), true, ""},
		{"thousands separator", strPtr("12,800"), true, ""},
		{"three decimals", strPtr("12800.000"), true, ""},
		{"negative", strPtr("-5"), true, ""},
		{"padded whitespace ok", strPtr(" 12800.00 "), false, `{"price_override":"12800.00"}`},
		{"thirteen digits", strPtr("99999999999999"), true, ""},
		{"nil unchanged", nil, false, ""},
		{"empty clears", strPtr(""), false, `{"price_override":""}`},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reqRes, err := f.svc.approvalRequest(mustJSON(t, map[string]any{
				"subject_type": "artifact", "subject_hash": fmt.Sprintf("hash-price-%d", i),
				"action": "quote-approve",
			}))
			if err != nil {
				t.Fatalf("approval.request: %v", err)
			}
			id := reqRes.(map[string]any)["id"].(int64)

			params := map[string]any{"id": id, "decision": "approve"}
			if tc.price != nil {
				params["price_override"] = *tc.price
			}
			_, err = f.svc.approvalDecide(mustJSON(t, params))
			if tc.wantErr {
				var re *rpcError
				if !errors.As(err, &re) || re.code != -32602 {
					t.Fatalf("want -32602 invalid param, got %v", err)
				}
				if !strings.Contains(re.msg, "invalid param: price_override") {
					t.Errorf("error message must name price_override, got %q", re.msg)
				}
				var status string
				if err := f.st.DB().QueryRow("SELECT status FROM approvals WHERE rowid = ?", id).Scan(&status); err != nil {
					t.Fatalf("read approval status: %v", err)
				}
				if status != approvals.StatusPending {
					t.Errorf("refused decide must not flip status, got %q", status)
				}
				return
			}
			if err != nil {
				t.Fatalf("approval.decide: %v", err)
			}
			var snapshot sql.NullString
			if err := f.st.DB().QueryRow("SELECT channel_snapshot_json FROM approvals WHERE rowid = ?", id).Scan(&snapshot); err != nil {
				t.Fatalf("read snapshot: %v", err)
			}
			if tc.wantMax == "" {
				if snapshot.Valid {
					t.Errorf("nil price_override must not write a snapshot, got %q", snapshot.String)
				}
				return
			}
			if !snapshot.Valid || snapshot.String != tc.wantMax {
				t.Errorf("snapshot = %v, want %s", snapshot, tc.wantMax)
			}
		})
	}
}

func TestAuditQueryAndCostsReport(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	f.seedG0(projectID)

	page1, err := f.svc.auditQuery(mustJSON(t, map[string]any{"entity": "project", "entity_id": projectID, "limit": 2}))
	if err != nil {
		t.Fatalf("audit.query: %v", err)
	}
	p1 := page1.(map[string]any)
	if p1["count"] != 2 {
		t.Fatalf("want 2 events on page 1, got %v", p1["count"])
	}
	next := p1["next_after_seq"].(int64)
	page2, err := f.svc.auditQuery(mustJSON(t, map[string]any{"after_seq": next}))
	if err != nil {
		t.Fatalf("audit.query page 2: %v", err)
	}
	if page2.(map[string]any)["count"] == float64(0) && page2.(map[string]any)["count"] != 0 {
		t.Fatalf("page 2 empty map shape: %v", page2)
	}
	// costs.report on an empty table still returns the totals shape.
	costs, err := f.svc.costsReport(mustJSON(t, map[string]any{"project_id": projectID}))
	if err != nil {
		t.Fatalf("costs.report: %v", err)
	}
	totals := costs.(map[string]any)["totals"].(map[string]any)
	if _, ok := totals["tokens_in"]; !ok {
		t.Fatalf("want tokens_in in totals, got %v", totals)
	}
}

func TestConfigGetValidate(t *testing.T) {
	f := newFixture(t)
	res, err := f.svc.configGet(nil)
	if err != nil {
		t.Fatalf("config.get: %v", err)
	}
	if len(res.(*config.Config).Team.Workers) != 2 {
		t.Fatalf("want 2 workers from fixture config, got %d", len(res.(*config.Config).Team.Workers))
	}
	val, err := f.svc.configValidate(nil)
	if err != nil {
		t.Fatalf("config.validate: %v", err)
	}
	if valid, _ := val.(map[string]any)["valid"].(bool); !valid {
		t.Fatalf("fixture config must validate: %v", val)
	}
}

func TestChainIntactAfterHappyOps(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	f.seedG0(projectID)
	if _, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "S0"})); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "S1"})); err != nil {
		t.Fatalf("advance: %v", err)
	}
	if err := f.evlog.Verify(); err != nil {
		t.Fatalf("chain verify after full happy path: %v", err)
	}
}

func TestHelloOnEmptyProjectRoot(t *testing.T) {
	f := newFixture(t)
	if _, err := f.svc.hello(nil); err != nil {
		t.Fatalf("hello: %v", err)
	}
}

func TestProjectListGet(t *testing.T) {
	f := newFixture(t)
	created := f.projectIDOf(f.createProject())
	rows, err := f.svc.projectList(nil)
	if err != nil {
		t.Fatalf("project.list: %v", err)
	}
	if len(rows.([]projectRow)) != 1 {
		t.Fatalf("want 1 project row, got %d", len(rows.([]projectRow)))
	}
	getRes, err := f.svc.projectGet(mustJSON(t, map[string]any{"id": created}))
	if err != nil {
		t.Fatalf("project.get: %v", err)
	}
	if getRes.(projectRow).Code != "ai-0001" {
		t.Fatalf("want ai-0001, got %v", getRes)
	}
	if _, err := f.svc.projectGet(mustJSON(t, map[string]any{"id": "proj-missing"})); err == nil {
		t.Fatalf("want not-found error")
	}
}

// --- M1 dispatch wiring tests (run.dispatch / run.list) ---

// fakeStudioD is a minimal scriptable agent-studio daemon for the rpc-level
// dispatch tests: auto-answers the auth bootstrap, delegates everything else
// to the test handler.
func fakeStudioD(t *testing.T, handle func(req map[string]any) string) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bzs-")
	if err != nil {
		t.Fatalf("create socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				reader := bufio.NewReader(c)
				line, err := reader.ReadString('\n')
				if err != nil && line == "" {
					return
				}
				var req map[string]any
				_ = json.Unmarshal([]byte(strings.TrimSpace(line)), &req)
				method, _ := req["method"].(string)
				var reply string
				switch method {
				case "apikey.loopback_create":
					reply = `{"jsonrpc":"2.0","id":1,"result":{"status":"ok","key_id":"key-1","key_secret":"fk-test-secret"}}`
				case "auth.login":
					reply = `{"jsonrpc":"2.0","id":1,"result":{"jwt":"test-jwt","expires_at":4102444800}}`
				default:
					if handle != nil {
						reply = handle(req)
					}
				}
				if reply != "" {
					_, _ = fmt.Fprintln(c, reply)
				}
			}(conn)
		}
	}()
	return sock
}

// wireDispatch builds the dispatch service over the given fake studio socket
// and registers it on the fixture's rpc Service. The artifacts root is the
// projects dir — the directory containing the ai-XXXX project trees, matching
// the production config-root wiring.
func (f *fixture) wireDispatch(sockPath string) *dispatch.Service {
	f.t.Helper()
	disp := dispatch.New(f.cfg, studioclient.New(sockPath), f.st, f.evlog, filepath.Join(f.root, "projects"))
	f.svc.SetDispatch(disp)
	return disp
}

// wireNoopStudio wires a dispatch service against a fake studio that answers
// teams.run_member with a completed ok run immediately.
func (f *fixture) wireNoopStudio() string {
	return fakeStudioD(f.t, func(req map[string]any) string {
		if req["method"] == "teams.register" {
			return `{"jsonrpc":"2.0","id":1,"result":{"status":"ok"}}`
		}
		if req["method"] == "teams.add_task" {
			return `{"jsonrpc":"2.0","id":1,"result":{"status":"ok","task_id":"t"}}`
		}
		if req["method"] != "teams.run_member" {
			return `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"unexpected"}}`
		}
		return `{"jsonrpc":"2.0","id":1,"result":{"status":"ok","result":{"subagent_id":"sub-1","member":"req","status":"ok","summary":"done","tokens_spent":77}}}`
	})
}

// waitForRunStatus polls run.list for the given run id until it reports the
// wanted status.
func waitForRunStatus(t *testing.T, disp *dispatch.Service, runID, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rows, err := disp.List("")
		if err == nil {
			for _, row := range rows {
				if row["id"] == runID && row["status"] == want {
					return
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for run %s to reach %s", runID, want)
}

func TestRunDispatchOverUDSReturnsRunImmediately(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	disp := f.wireDispatch(f.wireNoopStudio())
	sock, stop := f.startServer()
	defer stop()

	env := roundTrip(t, sock, fmt.Sprintf(`{"id":3,"method":"run.dispatch","params":{"project_id":%q,"stage":"S0"}}`, projectID))
	res, ok := env["result"].(map[string]any)
	if !ok {
		t.Fatalf("want result object, got %v", env)
	}
	runID, _ := res["run_id"].(string)
	if runID == "" {
		t.Fatalf("want run_id, got %v", res)
	}
	if res["task_id"] != projectID+"-S0" {
		t.Errorf("want task_id %s-S0, got %v", projectID, res["task_id"])
	}
	if res["status"] != "running" {
		t.Errorf("want status running, got %v", res["status"])
	}
	waitForRunStatus(t, disp, runID, "ok")

	listEnv := roundTrip(t, sock, `{"id":4,"method":"run.list","params":{"project_id":"`+projectID+`"}}`)
	listRes, ok := listEnv["result"].(map[string]any)
	if !ok {
		t.Fatalf("want run.list result object, got %v", listEnv)
	}
	if count, _ := listRes["count"].(float64); count != 1 {
		t.Fatalf("want 1 run row, got %v", listRes)
	}
	rows, _ := listRes["runs"].([]any)
	row, _ := rows[0].(map[string]any)
	if row["id"] != runID || row["status"] != "ok" || row["task_id"] != projectID+"-S0" {
		t.Errorf("run.list row mismatch: %v", row)
	}
}

func TestRunDispatchUnknownProjectAndBadStageAre32000(t *testing.T) {
	f := newFixture(t)
	f.wireDispatch(f.wireNoopStudio())
	sock, stop := f.startServer()
	defer stop()

	env := roundTrip(t, sock, `{"id":5,"method":"run.dispatch","params":{"project_id":"proj-missing","stage":"S0"}}`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("want error object, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32000 {
		t.Errorf("unknown project: want -32000, got %v (%v)", code, errObj["message"])
	}

	f.wireDispatch(f.wireNoopStudio())
	projectID := f.projectIDOf(f.createProject())
	env = roundTrip(t, sock, fmt.Sprintf(`{"id":6,"method":"run.dispatch","params":{"project_id":%q,"stage":"S9"}}`, projectID))
	errObj, ok = env["error"].(map[string]any)
	if !ok {
		t.Fatalf("want error object, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32000 {
		t.Errorf("undeclared stage: want -32000, got %v (%v)", code, errObj["message"])
	}
}

func TestRunDispatchDuplicateWhileRunningIs32000(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	release := make(chan struct{})
	disp := f.wireDispatch(fakeStudioD(t, func(req map[string]any) string {
		if req["method"] == "teams.register" {
			return `{"jsonrpc":"2.0","id":1,"result":{"status":"ok"}}`
		}
		if req["method"] == "teams.add_task" {
			return `{"jsonrpc":"2.0","id":1,"result":{"status":"ok","task_id":"t"}}`
		}
		if req["method"] != "teams.run_member" {
			return `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"unexpected"}}`
		}
		<-release
		return `{"jsonrpc":"2.0","id":1,"result":{"status":"ok","result":{"subagent_id":"sub-1","member":"req","status":"ok","summary":"done","tokens_spent":1}}}`
	}))
	sock, stop := f.startServer()
	defer stop()

	env := roundTrip(t, sock, fmt.Sprintf(`{"id":7,"method":"run.dispatch","params":{"project_id":%q,"stage":"S0"}}`, projectID))
	if _, ok := env["result"].(map[string]any); !ok {
		t.Fatalf("first dispatch must succeed, got %v", env)
	}
	dupEnv := roundTrip(t, sock, fmt.Sprintf(`{"id":8,"method":"run.dispatch","params":{"project_id":%q,"stage":"S0"}}`, projectID))
	errObj, ok := dupEnv["error"].(map[string]any)
	if !ok {
		t.Fatalf("duplicate dispatch must fail, got %v", dupEnv)
	}
	if code, _ := errObj["code"].(float64); code != -32000 {
		t.Errorf("duplicate dispatch: want -32000, got %v (%v)", code, errObj["message"])
	}
	close(release)
	rows, err := disp.List(projectID)
	if err != nil || len(rows) == 0 {
		t.Fatalf("run.list: %v", err)
	}
	waitForRunStatus(t, disp, rows[0]["id"].(string), "ok")
}

func TestRunDispatchStrictParams(t *testing.T) {
	f := newFixture(t)
	f.wireDispatch(f.wireNoopStudio())
	sock, stop := f.startServer()
	defer stop()

	env := roundTrip(t, sock, `{"id":9,"method":"run.dispatch","params":{"project_id":"p","stage":"S0","role":"req"}}`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("unknown param must fail closed, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32602 {
		t.Errorf("unknown param: want -32602, got %v", code)
	}

	listEnv := roundTrip(t, sock, `{"id":10,"method":"run.list","params":{"bogus":1}}`)
	errObj, ok = listEnv["error"].(map[string]any)
	if !ok {
		t.Fatalf("run.list unknown param must fail closed, got %v", listEnv)
	}
	if code, _ := errObj["code"].(float64); code != -32602 {
		t.Errorf("run.list unknown param: want -32602, got %v", code)
	}
}

func TestRunDispatchFailsClosedWithoutBackend(t *testing.T) {
	f := newFixture(t)
	sock, stop := f.startServer()
	defer stop()
	env := roundTrip(t, sock, `{"id":11,"method":"run.dispatch","params":{"project_id":"p","stage":"S0"}}`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("want error object, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32000 {
		t.Errorf("no backend: want -32000, got %v", code)
	}
	if msg, _ := errObj["message"].(string); msg != "dispatch service not initialized" {
		t.Errorf("want fail-closed message, got %q", msg)
	}
}

// wireOutbound points cfg.PolicyPath at the fixture projects root (so the
// outbound config root resolves to the ai-XXXX artifact tree root), seeds a
// valid outbound.yaml there, and registers the outbound backend.
func (f *fixture) wireOutbound() *outbound.Service {
	f.t.Helper()
	f.cfg.PolicyPath = filepath.Join(f.root, "projects", "req-policy.md")
	if err := writeFile(f.root, "req-policy.md", "# policy\n"); err != nil {
		f.t.Fatalf("seed req-policy.md: %v", err)
	}
	if err := writeFile(filepath.Join(f.root, "projects"), "outbound.yaml",
		"smtp_host: smtp.example.local\nsmtp_port: 25\nfrom: pipeline-test@example.local\ncredential: outbound-smtp-test\n"); err != nil {
		f.t.Fatalf("seed outbound.yaml: %v", err)
	}
	ob := outbound.New(f.cfg, f.st, f.evlog, f.root)
	f.svc.SetOutbound(ob)
	return ob
}

// TestOutboundRPCSendAndAccept wires the outbound backend and runs the full
// RPC happy path: outbound.send renders the draft and records the delivery
// row with NULL sent_at; outbound.accept sets accepted_at.
func TestOutboundRPCSendAndAccept(t *testing.T) {
	f := newFixture(t)
	f.wireOutbound()
	projectID := f.projectIDOf(f.createProject())
	if err := writeFile(filepath.Join(f.root, "projects", "ai-0001", "docs"), "review-plan.md", "# review plan\n"); err != nil {
		t.Fatalf("write artifact: %v", err)
	}
	sock, stop := f.startServer()
	defer stop()

	env := roundTrip(t, sock, fmt.Sprintf(`{"id":20,"method":"outbound.send","params":{"project_id":%q,"channel":"email","payload_ref":"review-plan"}}`, projectID))
	res, ok := env["result"].(map[string]any)
	if !ok {
		t.Fatalf("outbound.send must succeed, got %v", env)
	}
	draftPath, _ := res["draft_path"].(string)
	if draftPath == "" {
		t.Fatalf("outbound.send returned no draft_path: %v", res)
	}
	if sent, _ := res["sent"].(bool); sent {
		t.Fatalf("sent must be false on a draft, got %v", res["sent"])
	}
	if _, err := os.Stat(draftPath); err != nil {
		t.Fatalf("draft missing on disk: %v", err)
	}
	var sentAt any
	if err := f.st.DB().QueryRow(
		"SELECT sent_at FROM delivery WHERE project_id = ?", projectID,
	).Scan(&sentAt); err != nil {
		t.Fatalf("read delivery row: %v", err)
	}
	if sentAt != nil {
		t.Fatalf("sent_at must stay NULL in M1, got %v", sentAt)
	}

	accEnv := roundTrip(t, sock, fmt.Sprintf(`{"id":21,"method":"outbound.accept","params":{"project_id":%q}}`, projectID))
	accRes, ok := accEnv["result"].(map[string]any)
	if !ok {
		t.Fatalf("outbound.accept must succeed, got %v", accEnv)
	}
	if acceptedAt, _ := accRes["accepted_at"].(string); acceptedAt == "" {
		t.Fatalf("outbound.accept returned no accepted_at: %v", accRes)
	}
	var acceptedAt any
	if err := f.st.DB().QueryRow(
		"SELECT accepted_at FROM delivery WHERE project_id = ?", projectID,
	).Scan(&acceptedAt); err != nil {
		t.Fatalf("read delivery row: %v", err)
	}
	if acceptedAt == nil {
		t.Fatalf("accepted_at must be set after accept")
	}
}

// TestOutboundRPCBusinessErrorsAre32000 pins the error mapping: an unknown
// artifact (plain business error) and an accept without a delivery row both
// land in the server range -32000.
func TestOutboundRPCBusinessErrorsAre32000(t *testing.T) {
	f := newFixture(t)
	f.wireOutbound()
	projectID := f.projectIDOf(f.createProject())
	sock, stop := f.startServer()
	defer stop()

	env := roundTrip(t, sock, fmt.Sprintf(`{"id":22,"method":"outbound.send","params":{"project_id":%q,"channel":"email","payload_ref":"missing-artifact"}}`, projectID))
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("unknown artifact must fail, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32000 {
		t.Errorf("unknown artifact: want -32000, got %v (%v)", code, errObj["message"])
	}

	accEnv := roundTrip(t, sock, fmt.Sprintf(`{"id":23,"method":"outbound.accept","params":{"project_id":%q}}`, projectID))
	accErr, ok := accEnv["error"].(map[string]any)
	if !ok {
		t.Fatalf("accept without delivery must fail, got %v", accEnv)
	}
	if code, _ := accErr["code"].(float64); code != -32000 {
		t.Errorf("accept without delivery: want -32000, got %v (%v)", code, accErr["message"])
	}
}

// TestOutboundRPCStrictParams pins the unknown-param rejection for both
// outbound methods (-32602).
func TestOutboundRPCStrictParams(t *testing.T) {
	f := newFixture(t)
	f.wireOutbound()
	sock, stop := f.startServer()
	defer stop()

	env := roundTrip(t, sock, `{"id":24,"method":"outbound.send","params":{"project_id":"p","channel":"email","payload_ref":"a","bogus":1}}`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("unknown param must fail closed, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32602 {
		t.Errorf("outbound.send unknown param: want -32602, got %v", code)
	}

	accEnv := roundTrip(t, sock, `{"id":25,"method":"outbound.accept","params":{"project_id":"p","bogus":1}}`)
	accErr, ok := accEnv["error"].(map[string]any)
	if !ok {
		t.Fatalf("unknown param must fail closed, got %v", accEnv)
	}
	if code, _ := accErr["code"].(float64); code != -32602 {
		t.Errorf("outbound.accept unknown param: want -32602, got %v", code)
	}
}

// TestReviewSubmitStoresReviewedHashOfOnDiskArtifact pins the hash binding:
// review.submit resolves the artifact under the project tree
// (<projectsRoot>/<code>/docs/<artifact>) and stores its sha256 (tree.HashFile
// of the on-disk file) in review_results.reviewed_hash. An artifact name
// without the .md suffix gets it appended.
func TestReviewSubmitStoresReviewedHashOfOnDiskArtifact(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	body := []byte("# requirements brief body\n")
	if err := writeFile(filepath.Join(f.root, "projects", "ai-0001", "docs"), "requirements-brief.md", string(body)); err != nil {
		t.Fatalf("write on-disk artifact: %v", err)
	}
	wantSHA, _, err := f.tr.HashFile(filepath.Join(f.root, "projects", "ai-0001", "docs", "requirements-brief.md"))
	if err != nil {
		t.Fatalf("hash on-disk artifact: %v", err)
	}
	if _, err := f.svc.reviewSubmit(mustJSON(t, map[string]any{
		"project_id": projectID, "stage": "S0", "artifact": "requirements-brief",
		"verdict": "pass", "reviewer": "rev",
	})); err != nil {
		t.Fatalf("review submit: %v", err)
	}
	var got string
	if err := f.st.DB().QueryRow(
		"SELECT COALESCE(reviewed_hash, '') FROM review_results WHERE project_id = ?", projectID,
	).Scan(&got); err != nil {
		t.Fatalf("read review row: %v", err)
	}
	if got != wantSHA {
		t.Fatalf("reviewed_hash = %q, want on-disk sha256 %q", got, wantSHA)
	}
}

// TestReviewSubmitMissingArtifactStoresNullHash pins the honest-miss branch:
// a missing on-disk artifact stores a NULL reviewed_hash and the submit still
// succeeds; an artifact name that already carries .md resolves without a
// double suffix.
func TestReviewSubmitMissingArtifactStoresNullHash(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	body := []byte("# s0 review body\n")
	if err := writeFile(filepath.Join(f.root, "projects", "ai-0001", "docs"), "review-s0.md", string(body)); err != nil {
		t.Fatalf("write on-disk artifact: %v", err)
	}
	wantSHA, _, err := f.tr.HashFile(filepath.Join(f.root, "projects", "ai-0001", "docs", "review-s0.md"))
	if err != nil {
		t.Fatalf("hash on-disk artifact: %v", err)
	}
	// Suffixed name resolves as-is (no .md.md).
	if _, err := f.svc.reviewSubmit(mustJSON(t, map[string]any{
		"project_id": projectID, "stage": "S0", "artifact": "review-s0.md",
		"verdict": "pass", "reviewer": "rev",
	})); err != nil {
		t.Fatalf("review submit (suffixed name): %v", err)
	}
	var got string
	if err := f.st.DB().QueryRow(
		"SELECT COALESCE(reviewed_hash, '') FROM review_results WHERE artifact = 'review-s0.md'",
	).Scan(&got); err != nil {
		t.Fatalf("read review row: %v", err)
	}
	if got != wantSHA {
		t.Fatalf("reviewed_hash = %q, want on-disk sha256 %q", got, wantSHA)
	}
	// Missing file: row still written, reviewed_hash NULL, no error.
	if _, err := f.svc.reviewSubmit(mustJSON(t, map[string]any{
		"project_id": projectID, "stage": "S0", "artifact": "ghost-artifact",
		"verdict": "pass", "reviewer": "rev",
	})); err != nil {
		t.Fatalf("review submit (missing file) must not error: %v", err)
	}
	var nullHash sql.NullString
	if err := f.st.DB().QueryRow(
		"SELECT reviewed_hash FROM review_results WHERE artifact = 'ghost-artifact'",
	).Scan(&nullHash); err != nil {
		t.Fatalf("read review row (missing file): %v", err)
	}
	if nullHash.Valid {
		t.Fatalf("missing artifact must store NULL reviewed_hash, got %q", nullHash.String)
	}
}

// TestOutboundRPCTransmitListAcceptByID wires the outbound backend and pins
// the M2 task 4 verbs end to end: outbound.transmit falls back to draft mode
// (no sidecar transport registered — sent=false, no error), outbound.list
// reports the delivery with the G5a approved binding, outbound.accept takes
// the explicit {id} rowid handle, and an unknown id is a -32000 business
// error.
func TestOutboundRPCTransmitListAcceptByID(t *testing.T) {
	f := newFixture(t)
	f.wireOutbound()
	projectID := f.projectIDOf(f.createProject())
	body := "# delivery package body\n"
	if err := writeFile(filepath.Join(f.root, "projects", "ai-0001", "docs"), "delivery-package.md", body); err != nil {
		t.Fatalf("write delivery artifact: %v", err)
	}
	sock, stop := f.startServer()
	defer stop()

	sendEnv := roundTrip(t, sock, fmt.Sprintf(`{"id":30,"method":"outbound.send","params":{"project_id":%q,"channel":"email","payload_ref":"delivery-package"}}`, projectID))
	if _, ok := sendEnv["result"].(map[string]any); !ok {
		t.Fatalf("outbound.send must succeed, got %v", sendEnv)
	}

	// Before any approval: outbound.list reports approved=false (fail-closed).
	listEnv := roundTrip(t, sock, fmt.Sprintf(`{"id":31,"method":"outbound.list","params":{"project_id":%q}}`, projectID))
	listRes, ok := listEnv["result"].(map[string]any)
	if !ok {
		t.Fatalf("outbound.list must succeed, got %v", listEnv)
	}
	deliveries, _ := listRes["deliveries"].([]any)
	if len(deliveries) != 1 {
		t.Fatalf("want 1 delivery row, got %v", listRes)
	}
	row, _ := deliveries[0].(map[string]any)
	deliveryID, _ := row["delivery_id"].(string)
	if deliveryID == "" {
		t.Fatalf("delivery row carries no delivery_id: %v", row)
	}
	if approved, _ := row["approved"].(bool); approved {
		t.Errorf("approved must be false before any delivery-approve approval, got %v", row)
	}

	// Transmit before approval: refused (-32000 business error).
	preEnv := roundTrip(t, sock, fmt.Sprintf(`{"id":32,"method":"outbound.transmit","params":{"project_id":%q}}`, projectID))
	if _, ok := preEnv["error"].(map[string]any); !ok {
		t.Fatalf("transmit without approval must fail, got %v", preEnv)
	}

	// Approve the current on-disk artifact hash (G5a shape).
	wantSHA, _, err := f.tr.HashFile(filepath.Join(f.root, "projects", "ai-0001", "docs", "delivery-package.md"))
	if err != nil {
		t.Fatalf("hash delivery artifact: %v", err)
	}
	reqRes, err := f.svc.approvalRequest(mustJSON(t, map[string]any{
		"subject_type": "artifact", "subject_hash": wantSHA, "action": "delivery-approve",
	}))
	if err != nil {
		t.Fatalf("approval.request: %v", err)
	}
	aprID, _ := reqRes.(map[string]any)["id"].(int64)
	if aprID <= 0 {
		t.Fatalf("approval.request returned no rowid: %v", reqRes)
	}
	if _, err := f.svc.approvalDecide(mustJSON(t, map[string]any{
		"id": aprID, "decision": "approve",
	})); err != nil {
		t.Fatalf("approval.decide: %v", err)
	}

	// Transmit now falls back to draft mode (no sidecar): sent=false, no error.
	txEnv := roundTrip(t, sock, fmt.Sprintf(`{"id":33,"method":"outbound.transmit","params":{"project_id":%q}}`, projectID))
	txRes, ok := txEnv["result"].(map[string]any)
	if !ok {
		t.Fatalf("transmit must fall back to draft mode without error, got %v", txEnv)
	}
	if sent, _ := txRes["sent"].(bool); sent {
		t.Errorf("sent must be false in draft mode, got %v", txRes)
	}
	if dm, _ := txRes["draft_mode"].(bool); !dm {
		t.Errorf("draft_mode must be true, got %v", txRes)
	}
	if gotID, _ := txRes["delivery_id"].(string); gotID != deliveryID {
		t.Errorf("transmit delivery_id = %q, want %q", gotID, deliveryID)
	}

	// outbound.list now reports approved=true, sent=false.
	listEnv = roundTrip(t, sock, fmt.Sprintf(`{"id":34,"method":"outbound.list","params":{}}`))
	listRes, ok = listEnv["result"].(map[string]any)
	if !ok {
		t.Fatalf("outbound.list (all projects) must succeed, got %v", listEnv)
	}
	deliveries, _ = listRes["deliveries"].([]any)
	row, _ = deliveries[0].(map[string]any)
	if approved, _ := row["approved"].(bool); !approved {
		t.Errorf("approved must be true after the hash-bound approval, got %v", row)
	}
	if sent, _ := row["sent"].(bool); sent {
		t.Errorf("sent must be false with no transmit receipt, got %v", row)
	}

	// Accept by explicit delivery id over the wire.
	accEnv := roundTrip(t, sock, fmt.Sprintf(`{"id":35,"method":"outbound.accept","params":{"id":%q}}`, deliveryID))
	accRes, ok := accEnv["result"].(map[string]any)
	if !ok {
		t.Fatalf("outbound.accept by id must succeed, got %v", accEnv)
	}
	if gotID, _ := accRes["id"].(string); gotID != deliveryID {
		t.Errorf("accept by id returned %q, want %q", gotID, deliveryID)
	}

	// Unknown delivery id is a business error (-32000).
	badEnv := roundTrip(t, sock, `{"id":36,"method":"outbound.accept","params":{"id":"del-missing"}}`)
	badErr, ok := badEnv["error"].(map[string]any)
	if !ok {
		t.Fatalf("accept of unknown id must fail, got %v", badEnv)
	}
	if code, _ := badErr["code"].(float64); code != -32000 {
		t.Errorf("unknown delivery id: want -32000, got %v", code)
	}
}

// TestPlatformStatusFailsClosedThenSurfaces pins the M2 task 9 rpc surface:
// platform.status fails closed (-32000) until SetPlatformStatus wires the
// connector accessor, then returns the {status, detail} pair verbatim.
func TestPlatformStatusFailsClosedThenSurfaces(t *testing.T) {
	f := newFixture(t)
	sock, stop := f.startServer()
	defer stop()

	env := roundTrip(t, sock, `{"id":1,"method":"platform.status","params":{}}`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("want error object before wiring, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32000 {
		t.Fatalf("want -32000, got %v", code)
	}
	if msg, _ := errObj["message"].(string); msg != "platform connector not initialized" {
		t.Fatalf("want fail-closed message, got %q", msg)
	}

	f.svc.SetPlatformStatus(func() (string, string) { return "disabled", "no credentials, polling disabled" })
	env = roundTrip(t, sock, `{"id":2,"method":"platform.status","params":{}}`)
	res, ok := env["result"].(map[string]any)
	if !ok {
		t.Fatalf("want result object, got %v", env)
	}
	if res["status"] != "disabled" || res["detail"] != "no credentials, polling disabled" {
		t.Fatalf("platform.status = %v, want {disabled, no credentials...}", res)
	}
}

// TestProjectResumeClearsPause pins the M3a project.resume verb (spec 6a.4):
// resume flips the paused overlay of the open stage run back to running and
// returns {project_id, stage, state}; projects.status is never touched, the
// stage.resumed event is appended, and resume on a non-paused run or an
// unknown project fails closed as -32000 on the wire.
func TestProjectResumeClearsPause(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())
	if _, err := f.svc.projectTransition(mustJSON(t, map[string]any{"project_id": projectID, "to_state": "S0"})); err != nil {
		t.Fatalf("start S0: %v", err)
	}
	// Pause through the same sm machine the service holds: the production
	// pause trigger is the dispatch cap trip (pinned in the dispatch suite);
	// here the operator-side resume leg is under test.
	if err := f.smm.PauseRun(projectID, "budget: test cap trip"); err != nil {
		t.Fatalf("pause open run: %v", err)
	}
	stage, state, ok := openStageState(t, f.st.DB(), projectID)
	if !ok || stage != "S0" || state != "paused" {
		t.Fatalf("precondition: want S0 paused, got stage=%s state=%s ok=%t", stage, state, ok)
	}

	res, err := f.svc.projectResume(mustJSON(t, map[string]any{"project_id": projectID}))
	if err != nil {
		t.Fatalf("project.resume: %v", err)
	}
	m, mok := res.(map[string]any)
	if !mok {
		t.Fatalf("resume result must be a map, got %v", res)
	}
	if m["project_id"] != projectID || m["stage"] != "S0" || m["state"] != "running" {
		t.Errorf("resume result shape mismatch, got %v", m)
	}
	stage, state, ok = openStageState(t, f.st.DB(), projectID)
	if !ok || stage != "S0" || state != "running" {
		t.Errorf("resume must clear the pause overlay to running, got stage=%s state=%s ok=%t", stage, state, ok)
	}
	var status string
	if err := f.st.DB().QueryRow("SELECT status FROM projects WHERE id = ?", projectID).Scan(&status); err != nil {
		t.Fatalf("read project status: %v", err)
	}
	if status != "active" {
		t.Errorf("resume is overlay only, projects.status must stay active, got %q", status)
	}
	types := eventTypes(t, f.evlog, "project", projectID)
	if !contains(types, "stage.resumed") {
		t.Errorf("resume must append a stage.resumed event, got %v", types)
	}

	sock, stop := f.startServer()
	defer stop()

	// Resume on a non-paused (already running) run -> -32000.
	env := roundTrip(t, sock, fmt.Sprintf(`{"id":3,"method":"project.resume","params":{"project_id":%q}}`, projectID))
	errObj, eok := env["error"].(map[string]any)
	if !eok {
		t.Fatalf("resume on running run must fail, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32000 {
		t.Errorf("resume on running run must map to -32000, got %v", errObj["code"])
	}

	// Unknown project -> -32000.
	env = roundTrip(t, sock, `{"id":4,"method":"project.resume","params":{"project_id":"proj-unknown"}}`)
	errObj, eok = env["error"].(map[string]any)
	if !eok {
		t.Fatalf("resume on unknown project must fail, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32000 {
		t.Errorf("resume on unknown project must map to -32000, got %v", errObj["code"])
	}

	if err := f.evlog.Verify(); err != nil {
		t.Errorf("chain verify: %v", err)
	}
}

// TestApprovalRequestWithProjectBinding pins the M3a optional project_id
// param on approval.request: a known project is stored on the approvals row
// and journaled in the request event payload; an unknown project fails with
// -32602; an absent or empty project_id keeps the legacy unbound behavior.
func TestApprovalRequestWithProjectBinding(t *testing.T) {
	f := newFixture(t)
	projectID := f.projectIDOf(f.createProject())

	res, err := f.svc.approvalRequest(mustJSON(t, map[string]any{
		"subject_type": "artifact", "subject_hash": "hash-1", "action": "quote-approve",
		"project_id": projectID,
	}))
	if err != nil {
		t.Fatalf("approval.request with project_id: %v", err)
	}
	id, ok := res.(map[string]any)["id"].(int64)
	if !ok || id <= 0 {
		t.Fatalf("want positive int64 rowid, got %v", res)
	}
	var stored string
	if err := f.st.DB().QueryRow("SELECT project_id FROM approvals WHERE rowid = ?", id).Scan(&stored); err != nil {
		t.Fatalf("read approval row: %v", err)
	}
	if stored != projectID {
		t.Fatalf("project_id stored = %q, want %q", stored, projectID)
	}
	evs, err := f.evlog.Query("approval", "")
	if err != nil {
		t.Fatalf("query approval events: %v", err)
	}
	found := false
	for _, ev := range evs {
		if ev.Type == "approval.requested" && strings.Contains(ev.PayloadJSON, projectID) {
			found = true
		}
	}
	if !found {
		t.Errorf("approval.requested event payload must carry project_id %q", projectID)
	}

	// Unknown project_id -> -32602 (invalid params), no row written.
	var before int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM approvals").Scan(&before); err != nil {
		t.Fatalf("count approvals: %v", err)
	}
	_, err = f.svc.approvalRequest(mustJSON(t, map[string]any{
		"subject_type": "artifact", "subject_hash": "hash-2", "action": "quote-approve",
		"project_id": "prj-unknown",
	}))
	var re *rpcError
	if !errors.As(err, &re) || re.code != -32602 {
		t.Errorf("unknown project_id: want -32602, got %v", err)
	}
	var after int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM approvals").Scan(&after); err != nil {
		t.Fatalf("re-count approvals: %v", err)
	}
	if after != before {
		t.Errorf("rejected request must not write a row: before=%d after=%d", before, after)
	}

	// Empty project_id behaves like absent (legacy unbound request).
	res, err = f.svc.approvalRequest(mustJSON(t, map[string]any{
		"subject_type": "artifact", "subject_hash": "hash-3", "action": "quote-approve",
		"project_id": "",
	}))
	if err != nil {
		t.Fatalf("empty project_id must stay backward compatible: %v", err)
	}
	id2, _ := res.(map[string]any)["id"].(int64)
	var unbound sql.NullString
	if err := f.st.DB().QueryRow("SELECT project_id FROM approvals WHERE rowid = ?", id2).Scan(&unbound); err != nil {
		t.Fatalf("read unbound approval row: %v", err)
	}
	if unbound.Valid {
		t.Errorf("empty project_id must store NULL, got %q", unbound.String)
	}

	if err := f.evlog.Verify(); err != nil {
		t.Errorf("chain verify: %v", err)
	}
}

// TestRetroGetVerb pins the M3a retro.get RPC: a registered retro backend
// returns {retro: ...} for an archived project, and a plain -32000-mapped
// error when the project has no retro (not archived) or does not exist.
func TestRetroGetVerb(t *testing.T) {
	f := newFixture(t)
	res := f.createProject()
	pid := f.projectIDOf(res)

	// Not archived yet: no retro exists, the verb must fail closed.
	if _, err := f.svc.retroGet(mustJSON(t, map[string]any{"project_id": pid})); err == nil {
		t.Fatal("retro.get for a non-archived project must fail, want error")
	}
	if _, err := f.svc.retroGet(mustJSON(t, map[string]any{"project_id": "proj-missing"})); err == nil {
		t.Fatal("retro.get for an unknown project must fail, want error")
	}

	// Drive the machine through all declared stages to the archive (gate
	// evaluation is the rpc layer's job; sm.Advance applies the verdict).
	if err := f.smm.Start(pid); err != nil {
		t.Fatalf("sm start: %v", err)
	}
	for i := 0; i < f.stageCount; i++ {
		if err := f.smm.Advance(pid, true); err != nil {
			t.Fatalf("sm advance %d: %v", i, err)
		}
	}
	got, err := f.svc.retroGet(mustJSON(t, map[string]any{"project_id": pid}))
	if err != nil {
		t.Fatalf("retro.get after archive: %v", err)
	}
	m, ok := got.(map[string]any)
	if !ok {
		t.Fatalf("retro.get result shape = %T, want map", got)
	}
	r, ok := m["retro"]
	if !ok || r == nil {
		t.Fatalf("retro.get result missing retro field: %v", m)
	}
	if _, ok := r.(retro.Retro); !ok {
		t.Fatalf("retro field type = %T, want retro.Retro", r)
	}
}
