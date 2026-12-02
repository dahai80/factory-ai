package retro

import (
	"database/sql"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/approvals"
	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/sm"
	"github.com/dahai80/factory-ai/internal/store"
)

// testEnv wires one retro environment over a temp dir: real store (migrated
// schema), event log, approvals service, the retro service, and a state
// machine with the archive hook installed — the exact wiring main.go uses.
type testEnv struct {
	t            *testing.T
	st           *store.Store
	evlog        *events.Log
	apr          *approvals.Service
	ret          *Service
	smm          *sm.Machine
	db           *sql.DB
	projectsRoot string
	projectID    string
	code         string
	nextCostRow  int
}

const testStages = 6

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	root := t.TempDir()
	st, err := store.Open(filepath.Join(root, "retro.db"))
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
	apr := approvals.New(st, evlog)
	projectsRoot := filepath.Join(root, "projects")
	if err := os.MkdirAll(projectsRoot, 0o755); err != nil {
		t.Fatalf("seed projects root: %v", err)
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	if _, err := st.DB().Exec(
		"INSERT INTO leads (id, source, external_ref, title, status, created_at, updated_at) "+
			"VALUES ('lead-retro', 'manual', 'retro-1', 'Internal lead title', 'intake', ?, ?)",
		ts, ts,
	); err != nil {
		t.Fatalf("insert lead row: %v", err)
	}
	const projectID = "proj-retro-test"
	const code = "ai-0001"
	if _, err := st.DB().Exec(
		"INSERT INTO projects (id, lead_id, code, status, created_at) VALUES (?, 'lead-retro', ?, 'active', ?)",
		projectID, code, ts,
	); err != nil {
		t.Fatalf("insert project row: %v", err)
	}
	docsDir := filepath.Join(projectsRoot, code, "docs")
	if err := os.MkdirAll(docsDir, 0o755); err != nil {
		t.Fatalf("seed docs dir: %v", err)
	}
	ret := New(cfg, st, evlog, apr, projectsRoot)
	smm := sm.New(&cfg.Pipeline, st, evlog)
	smm.SetArchiveHook(ret.ArchiveHook)
	return &testEnv{
		t: t, st: st, evlog: evlog, apr: apr, ret: ret, smm: smm, db: st.DB(),
		projectsRoot: projectsRoot, projectID: projectID, code: code,
	}
}

func (e *testEnv) seedQuotePrice(price string) {
	e.t.Helper()
	id, err := e.apr.Request("artifact", "hash-"+price, "quote-approve", e.projectID)
	if err != nil {
		e.t.Fatalf("request quote approval: %v", err)
	}
	if err := e.apr.Decide(id, "approve", &price); err != nil {
		e.t.Fatalf("decide quote approval: %v", err)
	}
}

func (e *testEnv) seedCosts(tokensIn, tokensOut int64, estCost float64) {
	e.t.Helper()
	e.nextCostRow++
	if _, err := e.db.Exec(
		"INSERT INTO costs (id, project_id, stage, task_ref, tokens_in, tokens_out, est_cost, source) "+
			"VALUES (?, ?, 'S1', 'task-1', ?, ?, ?, 'test')",
		fmt.Sprintf("cost-%d", e.nextCostRow), e.projectID, tokensIn, tokensOut, estCost,
	); err != nil {
		e.t.Fatalf("insert costs row: %v", err)
	}
}

func (e *testEnv) eventTypes() []string {
	e.t.Helper()
	evs, err := e.evlog.Query("project", e.projectID)
	if err != nil {
		e.t.Fatalf("query events: %v", err)
	}
	types := make([]string, 0, len(evs))
	for _, ev := range evs {
		types = append(types, ev.Type)
	}
	return types
}

func (e *testEnv) countEventType(typ string) int {
	e.t.Helper()
	n := 0
	for _, t := range e.eventTypes() {
		if t == typ {
			n++
		}
	}
	return n
}

func (e *testEnv) status() string {
	e.t.Helper()
	var status string
	if err := e.db.QueryRow("SELECT status FROM projects WHERE id = ?", e.projectID).Scan(&status); err != nil {
		e.t.Fatalf("read project status: %v", err)
	}
	return status
}

// driveToLastStage starts the pipeline and advances through all but the last
// stage, leaving the final declared stage run open.
func (e *testEnv) driveToLastStage() {
	e.t.Helper()
	if err := e.smm.Start(e.projectID); err != nil {
		e.t.Fatalf("sm start: %v", err)
	}
	for i := 0; i < testStages-1; i++ {
		if err := e.smm.Advance(e.projectID, true); err != nil {
			e.t.Fatalf("sm advance %d: %v", i, err)
		}
	}
}

func TestRetroBuildWithQuotePrice(t *testing.T) {
	e := newTestEnv(t)
	e.seedQuotePrice("12800.00")
	e.seedCosts(0, 0, 0)
	r, err := e.ret.BuildForProject(e.projectID)
	if err != nil {
		t.Fatalf("BuildForProject: %v", err)
	}
	if r.QuotePrice != "12800.00" {
		t.Errorf("QuotePrice = %q, want 12800.00", r.QuotePrice)
	}
	if r.VariancePct != nil {
		t.Errorf("VariancePct = %v, want nil (zero-token actuals are not computable)", *r.VariancePct)
	}
	if r.Code != e.code {
		t.Errorf("Code = %q, want %q", r.Code, e.code)
	}
	if r.ActualSpend.TokensIn != 0 || r.ActualSpend.TokensOut != 0 {
		t.Errorf("ActualSpend = %+v, want zero tokens", r.ActualSpend)
	}
	md := e.ret.markdown(r)
	if !strings.Contains(md, "报价 12800.00") {
		t.Errorf("markdown missing quote price line, got:\n%s", md)
	}
	if !strings.Contains(md, "12800.00 CNY") {
		t.Errorf("markdown missing quote price with currency, got:\n%s", md)
	}
	if !strings.Contains(md, "token actuals: missing (upstream #826)") {
		t.Errorf("markdown missing honest missing-actuals line, got:\n%s", md)
	}
	if strings.Contains(md, "%") {
		t.Errorf("markdown must never fabricate a variance percentage, got:\n%s", md)
	}
}

func TestRetroBuildWithoutPrice(t *testing.T) {
	e := newTestEnv(t)
	e.seedCosts(0, 0, 0)
	r, err := e.ret.BuildForProject(e.projectID)
	if err != nil {
		t.Fatalf("BuildForProject: %v", err)
	}
	if r.QuotePrice != "" {
		t.Errorf("QuotePrice = %q, want empty", r.QuotePrice)
	}
	if r.VariancePct != nil {
		t.Errorf("VariancePct = %v, want nil without a quote price", *r.VariancePct)
	}
	md := e.ret.markdown(r)
	if !strings.Contains(md, "missing") {
		t.Errorf("markdown must say the price is missing, got:\n%s", md)
	}
	if strings.Contains(md, "%") {
		t.Errorf("markdown must never fabricate a variance percentage, got:\n%s", md)
	}
}

func TestRetroNoteAboveThreshold(t *testing.T) {
	t.Run("34pct above 20 fires", func(t *testing.T) {
		e := newTestEnv(t)
		e.seedQuotePrice("10000.00")
		e.seedCosts(0, 0, 13400.0)
		r, err := e.ret.BuildForProject(e.projectID)
		if err != nil {
			t.Fatalf("BuildForProject: %v", err)
		}
		if r.VariancePct == nil || math.Abs(*r.VariancePct-34.0) > 1e-9 {
			t.Fatalf("VariancePct = %v, want 34.0", r.VariancePct)
		}
		if err := e.ret.NoteWorkPlanGate(e.projectID); err != nil {
			t.Fatalf("NoteWorkPlanGate: %v", err)
		}
		if got := e.countEventType("retro.note"); got != 1 {
			t.Fatalf("retro.note event count = %d, want 1 (events: %v)", got, e.eventTypes())
		}
	})
	t.Run("12pct below 20 does not fire", func(t *testing.T) {
		e := newTestEnv(t)
		e.seedQuotePrice("10000.00")
		e.seedCosts(0, 0, 11200.0)
		r, err := e.ret.BuildForProject(e.projectID)
		if err != nil {
			t.Fatalf("BuildForProject: %v", err)
		}
		if r.VariancePct == nil || math.Abs(*r.VariancePct-12.0) > 1e-9 {
			t.Fatalf("VariancePct = %v, want 12.0", r.VariancePct)
		}
		if err := e.ret.NoteWorkPlanGate(e.projectID); err != nil {
			t.Fatalf("NoteWorkPlanGate: %v", err)
		}
		if got := e.countEventType("retro.note"); got != 0 {
			t.Fatalf("retro.note event count = %d, want 0 below threshold", got)
		}
	})
}

func TestRetroVarianceNotComputableNeverFires(t *testing.T) {
	e := newTestEnv(t)
	e.seedCosts(0, 0, 999999.0)
	r, err := e.ret.BuildForProject(e.projectID)
	if err != nil {
		t.Fatalf("BuildForProject: %v", err)
	}
	if r.VariancePct != nil {
		t.Fatalf("VariancePct = %v, want nil without a quote price", *r.VariancePct)
	}
	if err := e.ret.NoteWorkPlanGate(e.projectID); err != nil {
		t.Fatalf("NoteWorkPlanGate: %v", err)
	}
	if got := e.countEventType("retro.note"); got != 0 {
		t.Fatalf("retro.note event count = %d, want 0 when variance is not computable", got)
	}
}

func TestArchiveWritesRetro(t *testing.T) {
	t.Run("archive writes retro.md and retro.recorded event", func(t *testing.T) {
		e := newTestEnv(t)
		e.seedQuotePrice("6800.00")
		e.driveToLastStage()
		if err := e.smm.Advance(e.projectID, true); err != nil {
			t.Fatalf("final advance (archive): %v", err)
		}
		if got := e.status(); got != "archived" {
			t.Fatalf("project status = %q, want archived", got)
		}
		path := filepath.Join(e.projectsRoot, e.code, "docs", "retro.md")
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("retro.md not written at %s: %v", path, err)
		}
		md := string(data)
		if !strings.Contains(md, e.code) {
			t.Errorf("retro.md missing project code, got:\n%s", md)
		}
		if !strings.Contains(md, "6800.00 CNY") {
			t.Errorf("retro.md missing quote price, got:\n%s", md)
		}
		if got := e.countEventType("retro.recorded"); got != 1 {
			t.Errorf("retro.recorded event count = %d, want 1", got)
		}
		if got := e.countEventType("project.archived"); got != 1 {
			t.Errorf("project.archived event count = %d, want 1", got)
		}
	})
	t.Run("archive failure after the hook removes the orphan retro.md", func(t *testing.T) {
		e := newTestEnv(t)
		e.seedQuotePrice("6800.00")
		e.driveToLastStage()
		// Inject: a SQLite trigger aborts the projects status UPDATE, so the
		// archive fails AFTER the hook wrote retro.md and appended
		// retro.recorded — the exact orphan window (file exists, tx rolls
		// back). No code seam needed: the failure is database-level.
		if _, err := e.db.Exec(
			"CREATE TRIGGER fail_archive_update BEFORE UPDATE ON projects " +
				"WHEN NEW.status = 'archived' BEGIN " +
				"SELECT RAISE(ABORT, 'injected archive failure'); END",
		); err != nil {
			t.Fatalf("create injection trigger: %v", err)
		}
		if err := e.smm.Advance(e.projectID, true); err == nil {
			t.Fatal("final advance succeeded despite injected archive failure, want error")
		}
		retroPath := filepath.Join(e.projectsRoot, e.code, "docs", "retro.md")
		if _, err := os.Stat(retroPath); !os.IsNotExist(err) {
			t.Fatalf("orphan retro.md still present at %s after failed archive (stat err: %v)", retroPath, err)
		}
		if got := e.status(); got != "active" {
			t.Fatalf("project status = %q, want active after failed archive", got)
		}
		if got := e.countEventType("retro.recorded"); got != 0 {
			t.Errorf("retro.recorded event count = %d, want 0 on failed archive", got)
		}
		// Retry with the injection removed: the O_EXCL write must be
		// unblocked and the archive must complete exactly once.
		if _, err := e.db.Exec("DROP TRIGGER fail_archive_update"); err != nil {
			t.Fatalf("drop injection trigger: %v", err)
		}
		if err := e.smm.Advance(e.projectID, true); err != nil {
			t.Fatalf("retry advance after orphan cleanup: %v", err)
		}
		if got := e.status(); got != "archived" {
			t.Fatalf("project status after retry = %q, want archived", got)
		}
		if _, err := os.Stat(retroPath); err != nil {
			t.Fatalf("retro.md missing after successful retry: %v", err)
		}
		if got := e.countEventType("retro.recorded"); got != 1 {
			t.Errorf("retro.recorded event count after retry = %d, want exactly 1", got)
		}
		if got := e.countEventType("project.archived"); got != 1 {
			t.Errorf("project.archived event count after retry = %d, want exactly 1", got)
		}
	})
	t.Run("retro write failure fails the archive closed", func(t *testing.T) {
		e := newTestEnv(t)
		e.driveToLastStage()
		docsDir := filepath.Join(e.projectsRoot, e.code, "docs")
		if err := os.Chmod(docsDir, 0o500); err != nil {
			t.Fatalf("chmod docs dir read-only: %v", err)
		}
		t.Cleanup(func() {
			if err := os.Chmod(docsDir, 0o755); err != nil {
				t.Errorf("restore docs dir perms: %v", err)
			}
		})
		if err := e.smm.Advance(e.projectID, true); err == nil {
			t.Fatal("final advance succeeded despite retro write failure, want fail-closed error")
		}
		if got := e.status(); got != "active" {
			t.Fatalf("project status = %q, want active (archive must not apply when the retro write fails)", got)
		}
		if got := e.countEventType("retro.recorded"); got != 0 {
			t.Errorf("retro.recorded event count = %d, want 0 on failed archive", got)
		}
		if got := e.countEventType("project.archived"); got != 0 {
			t.Errorf("project.archived event count = %d, want 0 on failed archive", got)
		}
	})
}
