package sm

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/gates"
	"github.com/dahai80/factory-ai/internal/store"
)

// newTestMachine builds a Machine over a real store database (temp dir,
// migrated schema v1) and the pipeline config loaded from the config
// package's valid fixture (S0..S5 declared order).
func newTestMachine(t *testing.T) (*Machine, *events.Log, *sql.DB) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "sm.db"))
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
	cfg, err := config.Load(filepath.Join("..", "config", "testdata", "valid"))
	if err != nil {
		t.Fatalf("load valid config fixture: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate config fixture: %v", err)
	}
	evlog := events.New(st.DB())
	return New(&cfg.Pipeline, st, evlog), evlog, st.DB()
}

// createProjectRow inserts one leads row (FK target of projects.lead_id) and
// one active projects row, returning the project id.
func createProjectRow(t *testing.T, db *sql.DB) string {
	t.Helper()
	ts := time.Now().UTC().Format(time.RFC3339)
	if _, err := db.Exec(
		"INSERT INTO leads (id, source, external_ref, title, status, created_at, updated_at) VALUES (?, 'manual', 'sm-test-1', NULL, 'intake', ?, ?)",
		"lead-sm-test", ts, ts,
	); err != nil {
		t.Fatalf("insert lead row: %v", err)
	}
	const projectID = "proj-sm-test"
	if _, err := db.Exec(
		"INSERT INTO projects (id, lead_id, code, status, created_at) VALUES (?, 'lead-sm-test', 'BIZ-SM-TEST', 'active', ?)",
		projectID, ts,
	); err != nil {
		t.Fatalf("insert project row: %v", err)
	}
	return projectID
}

// openRunOf returns the project's open (finished_at IS NULL) run's stage and
// state; found=false when no run is open.
func openRunOf(t *testing.T, db *sql.DB, projectID string) (stage, state string, found bool) {
	t.Helper()
	err := db.QueryRow(
		"SELECT stage, state FROM stage_runs WHERE project_id = ? AND finished_at IS NULL",
		projectID,
	).Scan(&stage, &state)
	if err == sql.ErrNoRows {
		return "", "", false
	}
	if err != nil {
		t.Fatalf("read open run project=%s: %v", projectID, err)
	}
	return stage, state, true
}

// runStateOf returns the state and finished_at presence of the project's run
// for one stage (these test flows create at most one run per stage).
func runStateOf(t *testing.T, db *sql.DB, projectID, stage string) (state string, finished bool) {
	t.Helper()
	var finishedAt sql.NullString
	if err := db.QueryRow(
		"SELECT state, finished_at FROM stage_runs WHERE project_id = ? AND stage = ?",
		projectID, stage,
	).Scan(&state, &finishedAt); err != nil {
		t.Fatalf("read run project=%s stage=%s: %v", projectID, stage, err)
	}
	return state, finishedAt.Valid
}

// projectStatusOf reads projects.status.
func projectStatusOf(t *testing.T, db *sql.DB, projectID string) string {
	t.Helper()
	var status string
	if err := db.QueryRow("SELECT status FROM projects WHERE id = ?", projectID).Scan(&status); err != nil {
		t.Fatalf("read project status: %v", err)
	}
	return status
}

// eventTypesOf returns the project's event types in append order.
func eventTypesOf(t *testing.T, evlog *events.Log, projectID string) []string {
	t.Helper()
	evs, err := evlog.Query("project", projectID)
	if err != nil {
		t.Fatalf("query events: %v", err)
	}
	types := make([]string, 0, len(evs))
	for _, ev := range evs {
		types = append(types, ev.Type)
	}
	return types
}

// countEventsOf counts the project's events of one type.
func countEventsOf(t *testing.T, evlog *events.Log, projectID, typ string) int {
	t.Helper()
	n := 0
	for _, got := range eventTypesOf(t, evlog, projectID) {
		if got == typ {
			n++
		}
	}
	return n
}

// eventPayloadOf returns the payload_json of the first event of one type.
func eventPayloadOf(t *testing.T, evlog *events.Log, projectID, typ string) string {
	t.Helper()
	evs, err := evlog.Query("project", projectID)
	if err != nil {
		t.Fatalf("query events: %v", err)
	}
	for _, ev := range evs {
		if ev.Type == typ {
			return ev.PayloadJSON
		}
	}
	t.Fatalf("no %s event for project=%s", typ, projectID)
	return ""
}

// runCountOf counts all stage_runs rows of the project (open and closed).
func runCountOf(t *testing.T, db *sql.DB, projectID string) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM stage_runs WHERE project_id = ?", projectID).Scan(&n); err != nil {
		t.Fatalf("count runs: %v", err)
	}
	return n
}

func TestStartOpensS0Running(t *testing.T) {
	m, evlog, db := newTestMachine(t)
	pid := createProjectRow(t, db)

	if err := m.Start(pid); err != nil {
		t.Fatalf("start: %v", err)
	}
	stage, state, found := openRunOf(t, db, pid)
	if !found || stage != "S0" || state != "running" {
		t.Fatalf("open run after start = (%q, %q, %v), want (S0, running, true)", stage, state, found)
	}
	var startedAt string
	if err := db.QueryRow("SELECT started_at FROM stage_runs WHERE project_id = ?", pid).Scan(&startedAt); err != nil || startedAt == "" {
		t.Fatalf("started_at = %q (err=%v), want non-empty timestamp", startedAt, err)
	}
	got := eventTypesOf(t, evlog, pid)
	if len(got) != 1 || got[0] != "stage.started" {
		t.Fatalf("events after start = %v, want [stage.started]", got)
	}

	// Double-start fails closed: no extra rows, no extra events.
	if err := m.Start(pid); err == nil {
		t.Fatal("second start succeeded, want error")
	}
	// Unknown project fails closed.
	if err := m.Start("proj-nope"); err == nil {
		t.Fatal("start unknown project succeeded, want error")
	}
	if n := runCountOf(t, db, pid); n != 1 {
		t.Fatalf("run count after failed re-starts = %d, want 1", n)
	}
	if got := eventTypesOf(t, evlog, pid); len(got) != 1 {
		t.Fatalf("event count after failed re-starts = %d, want 1", len(got))
	}
}

func TestAdvanceGatePassMovesS0ToS1(t *testing.T) {
	m, evlog, db := newTestMachine(t)
	pid := createProjectRow(t, db)
	if err := m.Start(pid); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := m.Advance(pid, true); err != nil {
		t.Fatalf("advance gateOK: %v", err)
	}

	state, finished := runStateOf(t, db, pid, "S0")
	if !finished || state != "running" {
		t.Fatalf("closed S0 run = (state %q, finished %v), want (running, true): finished_at marks closure, state keeps its overlay value", state, finished)
	}
	stage, state, found := openRunOf(t, db, pid)
	if !found || stage != "S1" || state != "running" {
		t.Fatalf("open run after advance = (%q, %q, %v), want (S1, running, true)", stage, state, found)
	}
	var startedAt string
	if err := db.QueryRow("SELECT started_at FROM stage_runs WHERE project_id = ? AND stage = 'S1'", pid).Scan(&startedAt); err != nil || startedAt == "" {
		t.Fatalf("S1 started_at = %q (err=%v), want non-empty timestamp", startedAt, err)
	}

	got := eventTypesOf(t, evlog, pid)
	want := []string{"stage.started", "stage.completed", "stage.started"}
	if len(got) != len(want) {
		t.Fatalf("events after advance = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("events after advance = %v, want %v", got, want)
		}
	}
	payload := eventPayloadOf(t, evlog, pid, "stage.completed")
	if !strings.Contains(payload, `"stage_id":"S0"`) {
		t.Fatalf("stage.completed payload = %s, want stage_id S0", payload)
	}
	if !strings.Contains(payload, `"from_state":"running"`) {
		t.Fatalf("stage.completed payload = %s, want from_state running", payload)
	}
}

func TestAdvanceGateFailBlocksAndRecovers(t *testing.T) {
	m, evlog, db := newTestMachine(t)
	pid := createProjectRow(t, db)
	if err := m.Start(pid); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := m.Advance(pid, false); err != nil {
		t.Fatalf("advance gate fail: %v", err)
	}
	stage, state, found := openRunOf(t, db, pid)
	if !found || stage != "S0" || state != "blocked" {
		t.Fatalf("open run after gate fail = (%q, %q, %v), want (S0, blocked, true)", stage, state, found)
	}
	payload := eventPayloadOf(t, evlog, pid, "gate.failed")
	if !strings.Contains(payload, `"stage_id":"S0"`) || !strings.Contains(payload, `"to_state":"blocked"`) {
		t.Fatalf("gate.failed payload = %s, want stage_id S0 and to_state blocked", payload)
	}

	// Re-fail from blocked stays blocked and records a new event (no silent no-op).
	if err := m.Advance(pid, false); err != nil {
		t.Fatalf("advance gate fail from blocked: %v", err)
	}
	if n := countEventsOf(t, evlog, pid, "gate.failed"); n != 2 {
		t.Fatalf("gate.failed event count = %d, want 2", n)
	}
	_, state, _ = openRunOf(t, db, pid)
	if state != "blocked" {
		t.Fatalf("state after re-fail = %q, want blocked", state)
	}

	// Blocked is recoverable: a later gate pass proceeds to the next stage.
	if err := m.Advance(pid, true); err != nil {
		t.Fatalf("advance gate pass from blocked: %v", err)
	}
	stage, state, found = openRunOf(t, db, pid)
	if !found || stage != "S1" || state != "running" {
		t.Fatalf("open run after recovery = (%q, %q, %v), want (S1, running, true)", stage, state, found)
	}
}

func TestPauseResumeRoundtrip(t *testing.T) {
	m, evlog, db := newTestMachine(t)
	pid := createProjectRow(t, db)
	if err := m.Start(pid); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := m.PauseRun(pid, "waiting on customer input"); err != nil {
		t.Fatalf("pause: %v", err)
	}
	_, state, found := openRunOf(t, db, pid)
	if !found || state != "paused" {
		t.Fatalf("open run after pause = (state %q, found %v), want (paused, true)", state, found)
	}
	if got := projectStatusOf(t, db, pid); got != "active" {
		t.Fatalf("project status after pause = %q, want active (pause never touches projects.status)", got)
	}
	payload := eventPayloadOf(t, evlog, pid, "stage.paused")
	for _, want := range []string{`"stage_id":"S0"`, `"from_state":"running"`, `"to_state":"paused"`, `"reason":"waiting on customer input"`} {
		if !strings.Contains(payload, want) {
			t.Fatalf("stage.paused payload = %s, want to contain %s", payload, want)
		}
	}

	// Advance while paused fails closed; the run must be resumed first.
	if err := m.Advance(pid, true); err == nil {
		t.Fatal("advance while paused succeeded, want error")
	}
	// Double-pause fails closed.
	if err := m.PauseRun(pid, "again"); err == nil {
		t.Fatal("pause while paused succeeded, want error")
	}
	if _, state, _ := openRunOf(t, db, pid); state != "paused" {
		t.Fatalf("state after failed re-pause = %q, want paused", state)
	}

	if err := m.ResumeRun(pid); err != nil {
		t.Fatalf("resume: %v", err)
	}
	_, state, _ = openRunOf(t, db, pid)
	if state != "running" {
		t.Fatalf("state after resume = %q, want running", state)
	}
	if got := projectStatusOf(t, db, pid); got != "active" {
		t.Fatalf("project status after resume = %q, want active", got)
	}
	// Resume from running fails closed.
	if err := m.ResumeRun(pid); err == nil {
		t.Fatal("resume while running succeeded, want error")
	}
	// Pipeline continues after the roundtrip.
	if err := m.Advance(pid, true); err != nil {
		t.Fatalf("advance after resume: %v", err)
	}
	if stage, _, _ := openRunOf(t, db, pid); stage != "S1" {
		t.Fatalf("open stage after advance post-resume = %q, want S1", stage)
	}
}

func TestRejectTerminal(t *testing.T) {
	m, evlog, db := newTestMachine(t)
	pid := createProjectRow(t, db)
	if err := m.Start(pid); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := m.Reject(pid, "scope collapsed"); err != nil {
		t.Fatalf("reject: %v", err)
	}
	if got := projectStatusOf(t, db, pid); got != "rejected" {
		t.Fatalf("project status after reject = %q, want rejected", got)
	}
	if _, _, found := openRunOf(t, db, pid); found {
		t.Fatal("open run after reject, want closed")
	}
	state, finished := runStateOf(t, db, pid, "S0")
	if !finished || state != "error" {
		t.Fatalf("S0 run after reject = (state %q, finished %v), want (error, true)", state, finished)
	}
	payload := eventPayloadOf(t, evlog, pid, "project.rejected")
	if !strings.Contains(payload, `"reason":"scope collapsed"`) || !strings.Contains(payload, `"stage_id":"S0"`) {
		t.Fatalf("project.rejected payload = %s, want reason and stage_id S0", payload)
	}

	// Terminal: every further mutation fails closed.
	if err := m.Advance(pid, true); err == nil {
		t.Fatal("advance after reject succeeded, want error")
	}
	if err := m.Start(pid); err == nil {
		t.Fatal("start after reject succeeded, want error")
	}
	if err := m.Reject(pid, "again"); err == nil {
		t.Fatal("re-reject succeeded, want error")
	}
	if n := countEventsOf(t, evlog, pid, "project.rejected"); n != 1 {
		t.Fatalf("project.rejected event count = %d, want 1", n)
	}
}

func TestLoseBidTerminal(t *testing.T) {
	m, evlog, db := newTestMachine(t)
	pid := createProjectRow(t, db)
	if err := m.Start(pid); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := m.LoseBid(pid, "competitor underbid"); err != nil {
		t.Fatalf("lose bid: %v", err)
	}
	if got := projectStatusOf(t, db, pid); got != "lost_bid" {
		t.Fatalf("project status after lose bid = %q, want lost_bid", got)
	}
	if _, _, found := openRunOf(t, db, pid); found {
		t.Fatal("open run after lose bid, want closed")
	}
	payload := eventPayloadOf(t, evlog, pid, "project.lost_bid")
	if !strings.Contains(payload, `"reason":"competitor underbid"`) {
		t.Fatalf("project.lost_bid payload = %s, want reason", payload)
	}
	if err := m.Advance(pid, true); err == nil {
		t.Fatal("advance after lose bid succeeded, want error")
	}
}

func TestRejectWithoutRunStillTerminal(t *testing.T) {
	m, evlog, db := newTestMachine(t)
	pid := createProjectRow(t, db)
	if err := m.Reject(pid, "no fit"); err != nil {
		t.Fatalf("reject without run: %v", err)
	}
	if got := projectStatusOf(t, db, pid); got != "rejected" {
		t.Fatalf("project status = %q, want rejected", got)
	}
	if n := runCountOf(t, db, pid); n != 0 {
		t.Fatalf("run count = %d, want 0 (no run to close)", n)
	}
	if got := eventTypesOf(t, evlog, pid); len(got) != 1 || got[0] != "project.rejected" {
		t.Fatalf("events = %v, want [project.rejected]", got)
	}
}

func TestFullPipelineArchivesAtLastStage(t *testing.T) {
	m, evlog, db := newTestMachine(t)
	pid := createProjectRow(t, db)

	// The stage order comes from the config declaration (S0..S5).
	if len(m.stages) != 6 || m.stages[0] != "S0" || m.stages[5] != "S5" {
		t.Fatalf("machine stages = %v, want [S0 S1 S2 S3 S4 S5] from declared config order", m.stages)
	}

	if err := m.Start(pid); err != nil {
		t.Fatalf("start: %v", err)
	}
	for i := 0; i < 5; i++ {
		if err := m.Advance(pid, true); err != nil {
			t.Fatalf("advance %d: %v", i, err)
		}
	}
	if stage, _, _ := openRunOf(t, db, pid); stage != "S5" {
		t.Fatalf("open stage after 5 advances = %q, want S5", stage)
	}
	if n := runCountOf(t, db, pid); n != 6 {
		t.Fatalf("run count before archive = %d, want 6", n)
	}

	// Advancing the last declared stage archives the project; no further run opens.
	if err := m.Advance(pid, true); err != nil {
		t.Fatalf("advance last stage: %v", err)
	}
	if got := projectStatusOf(t, db, pid); got != "archived" {
		t.Fatalf("project status after last advance = %q, want archived", got)
	}
	var archivedAt sql.NullString
	if err := db.QueryRow("SELECT archived_at FROM projects WHERE id = ?", pid).Scan(&archivedAt); err != nil || !archivedAt.Valid {
		t.Fatalf("archived_at = %v (err=%v), want set after archive", archivedAt, err)
	}
	if _, _, found := openRunOf(t, db, pid); found {
		t.Fatal("open run after archive, want none")
	}
	if n := runCountOf(t, db, pid); n != 6 {
		t.Fatalf("run count after archive = %d, want 6 (no next run opened)", n)
	}
	got := eventTypesOf(t, evlog, pid)
	if len(got) != 13 {
		t.Fatalf("event count for full pipeline = %d, want 13 (1 start + 5 completed+started + 1 completed + 1 archived)", len(got))
	}
	if got[len(got)-2] != "stage.completed" || got[len(got)-1] != "project.archived" {
		t.Fatalf("last two events = %v, want [stage.completed project.archived]", got[len(got)-2:])
	}

	// Archived project: every mutation fails closed.
	if err := m.Advance(pid, true); err == nil {
		t.Fatal("advance after archive succeeded, want error")
	}
	if err := m.Start(pid); err == nil {
		t.Fatal("start after archive succeeded, want error")
	}
	if err := m.PauseRun(pid, "x"); err == nil {
		t.Fatal("pause after archive succeeded, want error")
	}
	if err := m.ResumeRun(pid); err == nil {
		t.Fatal("resume after archive succeeded, want error")
	}
	if err := m.Reject(pid, "x"); err == nil {
		t.Fatal("reject after archive succeeded, want error")
	}
	if err := m.LoseBid(pid, "x"); err == nil {
		t.Fatal("lose bid after archive succeeded, want error")
	}

	// The full flow must leave an intact hash chain.
	if err := evlog.Verify(); err != nil {
		t.Fatalf("verify event chain after full pipeline: %v", err)
	}
}

func TestTransitionsWithoutOpenRunFailClosed(t *testing.T) {
	m, _, db := newTestMachine(t)
	pid := createProjectRow(t, db)
	if err := m.Advance(pid, true); err == nil {
		t.Fatal("advance without start succeeded, want error")
	}
	if err := m.Advance(pid, false); err == nil {
		t.Fatal("gate fail without start succeeded, want error")
	}
	if err := m.PauseRun(pid, "x"); err == nil {
		t.Fatal("pause without start succeeded, want error")
	}
	if err := m.ResumeRun(pid); err == nil {
		t.Fatal("resume without start succeeded, want error")
	}
	if n := runCountOf(t, db, pid); n != 0 {
		t.Fatalf("run count after failed transitions = %d, want 0", n)
	}
}

func TestAdvanceWithGateEnrichesGateFailedPayload(t *testing.T) {
	m, evlog, db := newTestMachine(t)
	pid := createProjectRow(t, db)
	if err := m.Start(pid); err != nil {
		t.Fatalf("start: %v", err)
	}
	res := gates.GateResult{Pass: false, GateID: "G0", Reason: "gate G0: no approved screen-accept approval"}
	if err := m.AdvanceWithGate(pid, res); err != nil {
		t.Fatalf("advance with gate fail: %v", err)
	}
	stage, state, found := openRunOf(t, db, pid)
	if !found || stage != "S0" || state != "blocked" {
		t.Fatalf("open run after gate fail = (%q, %q, %v), want (S0, blocked, true)", stage, state, found)
	}
	payload := eventPayloadOf(t, evlog, pid, "gate.failed")
	for _, want := range []string{
		`"gate_id":"G0"`,
		`"reason":"gate G0: no approved screen-accept approval"`,
		`"stage_id":"S0"`,
		`"to_state":"blocked"`,
	} {
		if !strings.Contains(payload, want) {
			t.Fatalf("gate.failed payload = %s, want it to contain %s", payload, want)
		}
	}
}

func TestAdvanceWithGatePassAdvances(t *testing.T) {
	m, evlog, db := newTestMachine(t)
	pid := createProjectRow(t, db)
	if err := m.Start(pid); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := m.AdvanceWithGate(pid, gates.GateResult{Pass: true, GateID: "G0"}); err != nil {
		t.Fatalf("advance with gate pass: %v", err)
	}
	stage, state, found := openRunOf(t, db, pid)
	if !found || stage != "S1" || state != "running" {
		t.Fatalf("open run after gate pass = (%q, %q, %v), want (S1, running, true)", stage, state, found)
	}
	if n := countEventsOf(t, evlog, pid, "gate.failed"); n != 0 {
		t.Fatalf("gate.failed event count = %d, want 0", n)
	}
}
