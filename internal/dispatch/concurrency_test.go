package dispatch

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/sm"
	"github.com/dahai80/factory-ai/internal/studioclient"
)

// stubRunner installs the hermetic seams (register/add_task/run_member) on
// the service so a dispatch never dials a daemon: runs complete ok with a
// per-task summary.
func stubRunner(svc *Service, gate chan struct{}) {
	svc.registerFn = func(context.Context, map[string]any) error { return nil }
	svc.addTaskFn = func(context.Context, string, string, string, string) error { return nil }
	svc.runFn = func(_ context.Context, _, _, taskID string, _ map[string]any) (studioclient.RunResult, error) {
		if gate != nil {
			<-gate
		}
		return studioclient.RunResult{Status: "ok", Summary: "done for " + taskID, TokensSpent: 100}, nil
	}
}

// TestTwoProjectsDispatchConcurrentlyWithoutInterference pins the M3a W2
// concurrency contract: two projects dispatch through the same service, their
// member runs actually interleave in flight, and neither project's ledger
// rows or events ever reference the other. Event chain replay stays clean.
func TestTwoProjectsDispatchConcurrentlyWithoutInterference(t *testing.T) {
	f := newFixture(t)
	f.seedProject("proj-a", "active")
	f.seedProject("proj-b", "active")
	// The fixture seeds every project with code ai-0001; production codes
	// are unique per project (project.create allocates the next ai-XXXX), so
	// proj-b gets its own code to keep artifact paths disjoint here too.
	if _, err := f.st.DB().Exec("UPDATE projects SET code = 'ai-0002' WHERE id = 'proj-b'"); err != nil {
		t.Fatalf("set proj-b code: %v", err)
	}
	f.seedOpenStageRun("proj-a", "S0")
	f.seedOpenStageRun("proj-b", "S0")

	svc := f.newService("")
	started := make(chan string, 2)
	release := make(chan struct{})
	svc.registerFn = func(context.Context, map[string]any) error { return nil }
	svc.addTaskFn = func(context.Context, string, string, string, string) error { return nil }
	svc.runFn = func(_ context.Context, _, _, taskID string, _ map[string]any) (studioclient.RunResult, error) {
		started <- taskID
		<-release
		return studioclient.RunResult{Status: "ok", Summary: "done for " + taskID, TokensSpent: 100}, nil
	}

	resA, err := svc.Dispatch("proj-a", "S0")
	if err != nil {
		t.Fatalf("dispatch proj-a: %v", err)
	}
	resB, err := svc.Dispatch("proj-b", "S0")
	if err != nil {
		t.Fatalf("dispatch proj-b: %v", err)
	}
	runA := resA["run_id"].(string)
	runB := resB["run_id"].(string)
	if resA["task_id"] != "proj-a-S0" || resB["task_id"] != "proj-b-S0" {
		t.Fatalf("task ids must stay per-project, got %v / %v", resA["task_id"], resB["task_id"])
	}

	// Real interleaving: both runs must be in flight before either is
	// released, proving the goroutines overlap instead of serializing.
	inFlight := 0
	deadline := time.Now().Add(5 * time.Second)
	for inFlight < 2 {
		select {
		case taskID := <-started:
			if taskID != "proj-a-S0" && taskID != "proj-b-S0" {
				t.Errorf("unexpected in-flight task %q", taskID)
			}
			inFlight++
		case <-time.After(time.Until(deadline)):
			t.Fatalf("timed out waiting for both runs to be in flight (got %d)", inFlight)
		}
	}
	close(release)

	waitFor(t, "proj-a run to finish ok", func() bool {
		return f.runRow(t, runA)["status"] == "ok"
	})
	waitFor(t, "proj-b run to finish ok", func() bool {
		return f.runRow(t, runB)["status"] == "ok"
	})

	// Runs rows never cross projects: every row's project_id owns its task_id.
	rows, err := svc.List("")
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("want exactly 2 runs rows, got %d", len(rows))
	}
	for _, row := range rows {
		projectID, _ := row["project_id"].(string)
		taskID, _ := row["task_id"].(string)
		if !strings.HasPrefix(taskID, projectID+"-") {
			t.Errorf("runs row crosses projects: project_id=%s task_id=%s", projectID, taskID)
		}
		if row["status"] != "ok" {
			t.Errorf("run %v must finish ok, got %v", row["id"], row["status"])
		}
	}

	// Per-run events replay clean: each run's event payloads name only their
	// own project.
	for runID, wantProject := range map[string]string{runA: "proj-a", runB: "proj-b"} {
		evs, err := f.evlog.Query("run", runID)
		if err != nil {
			t.Fatalf("query events for %s: %v", runID, err)
		}
		if len(evs) == 0 {
			t.Fatalf("run %s has no events", runID)
		}
		for _, ev := range evs {
			var payload map[string]any
			if err := json.Unmarshal([]byte(ev.PayloadJSON), &payload); err != nil {
				t.Fatalf("decode payload of %s: %v", ev.Type, err)
			}
			if got, _ := payload["project_id"].(string); got != wantProject {
				t.Errorf("event %s of run %s references project %q, want %q", ev.Type, runID, got, wantProject)
			}
		}
	}

	// Costs rows stay per-project (one per run, ruling 7).
	for _, projectID := range []string{"proj-a", "proj-b"} {
		if n := countRows(t, f.st.DB(), "SELECT COUNT(*) FROM costs WHERE project_id = ?", projectID); n != 1 {
			t.Errorf("project %s must own exactly 1 costs row, got %d", projectID, n)
		}
	}

	// The full event chain still replays verified after the interleaving.
	if err := f.evlog.Verify(); err != nil {
		t.Errorf("event chain verify: %v", err)
	}
}

// TestCapTripBlocksOnlyOwnStage pins the M3a per-task budget pause (spec
// 6a.4): project A over cap is refused AND its open stage overlay flips to
// paused via the real PauseRun, while project B (under cap) dispatches fine;
// A's projects.status stays active. After an operator resume (and a raised
// cap, the operator's own lever) A dispatches again.
func TestCapTripBlocksOnlyOwnStage(t *testing.T) {
	f := newFixture(t)
	f.seedProject("proj-a", "active")
	f.seedProject("proj-b", "active")
	f.seedOpenStageRun("proj-a", "S0")
	f.seedOpenStageRun("proj-b", "S0")
	f.seedCostRow("proj-a", "S0", 300, 200)
	f.cfg.Budget = config.BudgetConfig{PerProjectTokens: 400}

	smm := sm.New(&f.cfg.Pipeline, f.st, f.evlog)
	svc := f.newService("")
	stubRunner(svc, nil)
	svc.SetPauseHook(smm.PauseRun)

	// A is over cap: refusal stays the authoritative fail-closed response and
	// no runs row is inserted.
	_, err := svc.Dispatch("proj-a", "S0")
	if err == nil {
		t.Fatal("dispatch over project cap must fail")
	}
	if !strings.Contains(err.Error(), "budget: project cap exceeded (spent 500 > cap 400)") {
		t.Errorf("error should carry the exact project-cap message, got: %v", err)
	}
	if n := countRows(t, f.st.DB(), "SELECT COUNT(*) FROM runs WHERE project_id = 'proj-a'"); n != 0 {
		t.Errorf("refused dispatch must not insert a runs row, got %d", n)
	}

	// A's overlay is paused via the real PauseRun; projects.status is never
	// touched (overlay only, spec 6a.4).
	stage, state, ok := openStageState(t, f.st.DB(), "proj-a")
	if !ok || stage != "S0" || state != "paused" {
		t.Errorf("cap trip must pause A's open stage overlay, got stage=%s state=%s ok=%t", stage, state, ok)
	}
	var status string
	if err := f.st.DB().QueryRow("SELECT status FROM projects WHERE id = 'proj-a'").Scan(&status); err != nil {
		t.Fatalf("read proj-a status: %v", err)
	}
	if status != "active" {
		t.Errorf("cap trip must leave projects.status active, got %q", status)
	}
	types := eventTypesFor(t, f, "proj-a")
	if !contains(types, "stage.paused") {
		t.Errorf("cap trip must append a stage.paused event for proj-a, got %v", types)
	}

	// B (no spend, under cap) dispatches fine through the same service.
	resB, err := svc.Dispatch("proj-b", "S0")
	if err != nil {
		t.Fatalf("project B under cap must dispatch fine, got: %v", err)
	}
	runB := resB["run_id"].(string)
	waitFor(t, "proj-b run to finish ok", func() bool {
		return f.runRow(t, runB)["status"] == "ok"
	})
	_, bState, bOK := openStageState(t, f.st.DB(), "proj-b")
	if !bOK || bState != "running" {
		t.Errorf("B's overlay must stay running through A's cap trip, got state=%s", bState)
	}

	// Operator resume clears the block only (overlay back to running); the
	// next dispatch stays operator-triggered and proceeds once the cap has
	// headroom again (the operator's raised cap).
	if err := smm.ResumeRun("proj-a"); err != nil {
		t.Fatalf("resume proj-a: %v", err)
	}
	_, aState, aOK := openStageState(t, f.st.DB(), "proj-a")
	if !aOK || aState != "running" {
		t.Fatalf("resume must clear the pause overlay, got state=%s", aState)
	}
	f.cfg.Budget.PerProjectTokens = 1000
	resA, err := svc.Dispatch("proj-a", "S0")
	if err != nil {
		t.Fatalf("dispatch after resume must proceed, got: %v", err)
	}
	runA := resA["run_id"].(string)
	waitFor(t, "proj-a post-resume run to finish ok", func() bool {
		return f.runRow(t, runA)["status"] == "ok"
	})
}

// eventTypesFor lists the event types recorded for one project's entity
// stream (helper local to the concurrency suite).
func eventTypesFor(t *testing.T, f *fixture, projectID string) []string {
	t.Helper()
	evs, err := f.evlog.Query("project", projectID)
	if err != nil {
		t.Fatalf("query project events for %s: %v", projectID, err)
	}
	out := make([]string, 0, len(evs))
	for _, ev := range evs {
		out = append(out, ev.Type)
	}
	return out
}

// openStageState reads the project's open stage run (finished_at IS NULL),
// most recent wins: stage id, overlay state, and whether one exists.
func openStageState(t *testing.T, db *sql.DB, projectID string) (string, string, bool) {
	t.Helper()
	var stage, state string
	err := db.QueryRow(
		"SELECT stage, state FROM stage_runs WHERE project_id = ? AND finished_at IS NULL ORDER BY rowid DESC LIMIT 1",
		projectID,
	).Scan(&stage, &state)
	if err == sql.ErrNoRows {
		return "", "", false
	}
	if err != nil {
		t.Fatalf("read open stage run %s: %v", projectID, err)
	}
	return stage, state, true
}

// contains reports whether want is in list (helper local to the suite).
func contains(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}
