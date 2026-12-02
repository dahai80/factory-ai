package sm

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/gates"
	"github.com/dahai80/factory-ai/internal/store"
)

// Overlay states on stage_runs.state (schema v1 carries no CHECK constraints,
// so this vocabulary is application-enforced). A closed run is identified by
// finished_at IS NOT NULL — the vocabulary deliberately has no "completed"
// value, so a gate-passed run keeps its last overlay state and finished_at
// marks the closure.
const (
	stateRunning = "running"
	statePaused  = "paused"
	stateError   = "error"
	stateBlocked = "blocked"
)

// Terminal project statuses. Terminals live on projects.status only and never
// mix with stage_runs.state overlays: pausing a run never touches
// projects.status, and terminal transitions close any open run with state
// error.
const (
	projectActive   = "active"
	projectArchived = "archived"
	projectRejected = "rejected"
	projectLostBid  = "lost_bid"
)

// Event types recorded in the same transaction as the transition they
// describe; entity is always "project" with the project id as entity_id.
const (
	entityProject     = "project"
	evStageStarted    = "stage.started"
	evStageCompleted  = "stage.completed"
	evGateFailed      = "gate.failed"
	evStagePaused     = "stage.paused"
	evStageResumed    = "stage.resumed"
	evProjectArchived = "project.archived"
	evProjectRejected = "project.rejected"
	evProjectLostBid  = "project.lost_bid"
)

// errNoOpenRun marks the expected absence of an open stage run so callers can
// distinguish it from a real read failure (fail-closed: everything else is an
// error that aborts the transition).
var errNoOpenRun = errors.New("sm: no open stage run")

// Machine walks a project through the configured stage list. Stage order is
// cfg.Stages declared order (S0..S5 linear in M0 — no graph, no parallel
// stages). Every mutation runs its row updates and event appends inside one
// transaction: commit on success, rollback on any error, so a failed
// transition leaves no partial rows. Unknown (state, operation) combinations
// fail closed with an error, never a silent no-op.
type Machine struct {
	stages []string
	db     *sql.DB
	log    *events.Log
	// archiveHook, when set, runs inside the archive transaction right before
	// the commit (M3a S5: the retro build+write+event). Any hook error rolls
	// the archive back — the project is NOT archived (fail-closed). The first
	// return value is the file path the hook wrote ("" when it wrote nothing
	// or already cleaned up after itself), so a failure AFTER the hook
	// (status update, project.archived append, commit) can remove the orphan
	// file the hook left behind — the file lives outside the transaction and
	// does not roll back with it.
	archiveHook func(tx *sql.Tx, projectID string) (string, error)
}

// SetArchiveHook registers the archive-transaction hook (retro.ArchiveHook in
// the deployed wiring). Safe to call before any transition; nil (the default)
// archives without the extra step.
func (m *Machine) SetArchiveHook(fn func(tx *sql.Tx, projectID string) (string, error)) {
	m.archiveHook = fn
	log.Printf("sm: archive hook registered")
}

// New returns a Machine driven by the declared stage order of cfg. A nil cfg
// or empty stage list leaves the machine empty: every transition fails closed
// until a real pipeline config is supplied.
func New(cfg *config.PipelineConfig, st *store.Store, evlog *events.Log) *Machine {
	m := &Machine{db: st.DB(), log: evlog}
	if cfg != nil {
		for _, s := range cfg.Stages {
			m.stages = append(m.stages, s.ID)
		}
	}
	log.Printf("sm: machine ready stages=%v", m.stages)
	return m
}

// runTx executes fn inside one transaction: commit on success, rollback on
// any error so a failed transition leaves no partial rows.
func (m *Machine) runTx(fn func(tx *sql.Tx) error) error {
	tx, err := m.db.Begin()
	if err != nil {
		return fmt.Errorf("sm: begin transaction: %w", err)
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sm: commit transaction: %w", err)
	}
	return nil
}

// projectStatus reads the project row's status. A missing project is an
// error: every transition fails closed on an unknown project.
func projectStatus(q events.DBTX, projectID string) (string, error) {
	var status string
	err := q.QueryRow("SELECT status FROM projects WHERE id = ?", projectID).Scan(&status)
	if err == sql.ErrNoRows {
		return "", fmt.Errorf("sm: project %s not found", projectID)
	}
	if err != nil {
		return "", fmt.Errorf("sm: read project %s status: %w", projectID, err)
	}
	return status, nil
}

// openRun reads the project's current open run (finished_at IS NULL). Most
// recent wins: the linear M0 pipeline has at most one open run per project,
// and the ORDER BY guard keeps the choice deterministic if data drifts.
func openRun(q events.DBTX, projectID string) (id, stage, state string, err error) {
	err = q.QueryRow(
		"SELECT id, stage, state FROM stage_runs WHERE project_id = ? AND finished_at IS NULL ORDER BY rowid DESC LIMIT 1",
		projectID,
	).Scan(&id, &stage, &state)
	if err == sql.ErrNoRows {
		return "", "", "", fmt.Errorf("sm: project %s has %w", projectID, errNoOpenRun)
	}
	if err != nil {
		return "", "", "", fmt.Errorf("sm: read open stage run project=%s: %w", projectID, err)
	}
	return id, stage, state, nil
}

// stageIndex returns the position of stage in the declared stage list; ok is
// false when the stage is not declared (fail-closed on config drift).
func (m *Machine) stageIndex(stage string) (int, bool) {
	for i, s := range m.stages {
		if s == stage {
			return i, true
		}
	}
	return 0, false
}

// nowTS returns the RFC-3339 UTC timestamp used for row and event timestamps.
func nowTS() string {
	return time.Now().UTC().Format(time.RFC3339)
}

// newRunID generates a fresh random stage run id (schema comment: "ids are
// set by application code").
func newRunID() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("sm: generate stage run id: %w", err)
	}
	return "run-" + hex.EncodeToString(buf), nil
}

// Start opens the first declared stage run for the project. Fail-closed: the
// project must exist with status active and must have no prior stage runs —
// a project starts exactly once, and any re-start (including after all runs
// closed) is an error, not a no-op.
func (m *Machine) Start(projectID string) error {
	if len(m.stages) == 0 {
		err := fmt.Errorf("sm: start project=%s: pipeline config declares no stages", projectID)
		log.Printf("sm: start rejected: %v", err)
		return err
	}
	first := m.stages[0]
	ts := nowTS()
	err := m.runTx(func(tx *sql.Tx) error {
		status, err := projectStatus(tx, projectID)
		if err != nil {
			return err
		}
		if status != projectActive {
			return fmt.Errorf("sm: start project=%s: status %q is not %q (terminals fail closed)", projectID, status, projectActive)
		}
		var n int
		if err := tx.QueryRow("SELECT COUNT(*) FROM stage_runs WHERE project_id = ?", projectID).Scan(&n); err != nil {
			return fmt.Errorf("sm: count stage runs project=%s: %w", projectID, err)
		}
		if n > 0 {
			return fmt.Errorf("sm: start project=%s: %d stage run(s) already exist (double-start)", projectID, n)
		}
		runID, err := newRunID()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(
			"INSERT INTO stage_runs (id, project_id, stage, state, started_at) VALUES (?, ?, ?, ?, ?)",
			runID, projectID, first, stateRunning, ts,
		); err != nil {
			return fmt.Errorf("sm: insert stage run project=%s stage=%s: %w", projectID, first, err)
		}
		if _, err := m.log.Append(tx, ts, evStageStarted, entityProject, projectID, map[string]any{
			"stage_id": first,
			"to_state": stateRunning,
		}); err != nil {
			return fmt.Errorf("sm: append %s event project=%s: %w", evStageStarted, projectID, err)
		}
		return nil
	})
	if err != nil {
		log.Printf("sm: start rejected project=%s: %v", projectID, err)
		return err
	}
	log.Printf("sm: started project=%s stage=%s state=%s", projectID, first, stateRunning)
	return nil
}

// AdvanceWithGate is Advance carrying the GateResult: on gateOK=false the
// gate.failed event payload names the gate (gate_id) and the evaluator
// reason, so the ledger records which gate blocked the stage and why.
// GateID/Reason are only read on the failure path.
func (m *Machine) AdvanceWithGate(projectID string, g gates.GateResult) error {
	return m.advance(projectID, g.Pass, g.GateID, g.Reason)
}

// Advance applies the gate decision on the project's current open run.
// gateOK=true closes the run (finished_at set; state keeps its last overlay
// value — the declared vocabulary has no "completed") and opens the next
// declared stage; on the last declared stage it archives the project instead
// (status=archived, archived_at set, no next run). gateOK=false blocks the
// current run: recoverable — a later gateOK=true advance proceeds from
// blocked, and a repeated gate failure stays blocked with a new gate.failed
// event (without gate_id/reason — use AdvanceWithGate to record them).
// Paused runs must be resumed first; every other unexpected source state
// fails closed.
func (m *Machine) Advance(projectID string, gateOK bool) error {
	return m.advance(projectID, gateOK, "", "")
}

func (m *Machine) advance(projectID string, gateOK bool, gateID, reason string) error {
	var closedStage, openedStage string
	var archived bool
	var hookFilePath string
	err := m.runTx(func(tx *sql.Tx) error {
		status, err := projectStatus(tx, projectID)
		if err != nil {
			return err
		}
		if status != projectActive {
			return fmt.Errorf("sm: advance project=%s: status %q is not %q", projectID, status, projectActive)
		}
		runID, stage, state, err := openRun(tx, projectID)
		if err != nil {
			return err
		}
		idx, ok := m.stageIndex(stage)
		if !ok {
			return fmt.Errorf("sm: advance project=%s: stage %q is not declared in the pipeline config", projectID, stage)
		}
		if state != stateRunning && state != stateBlocked {
			return fmt.Errorf("sm: advance project=%s stage=%s: no transition rule from state %q (paused runs must be resumed first)", projectID, stage, state)
		}
		ts := nowTS()
		if !gateOK {
			if _, err := tx.Exec(
				"UPDATE stage_runs SET state = ? WHERE id = ?",
				stateBlocked, runID,
			); err != nil {
				return fmt.Errorf("sm: block stage run project=%s stage=%s: %w", projectID, stage, err)
			}
			if _, err := m.log.Append(tx, ts, evGateFailed, entityProject, projectID, map[string]any{
				"stage_id":   stage,
				"from_state": state,
				"to_state":   stateBlocked,
				"gate_id":    gateID,
				"reason":     reason,
			}); err != nil {
				return fmt.Errorf("sm: append %s event project=%s: %w", evGateFailed, projectID, err)
			}
			closedStage = stage
			return nil
		}
		// gateOK=true: close the run — finished_at is the closure marker and
		// the state column keeps its last overlay value.
		if _, err := tx.Exec(
			"UPDATE stage_runs SET finished_at = ? WHERE id = ?",
			ts, runID,
		); err != nil {
			return fmt.Errorf("sm: close stage run project=%s stage=%s: %w", projectID, stage, err)
		}
		if _, err := m.log.Append(tx, ts, evStageCompleted, entityProject, projectID, map[string]any{
			"stage_id":   stage,
			"from_state": state,
		}); err != nil {
			return fmt.Errorf("sm: append %s event project=%s: %w", evStageCompleted, projectID, err)
		}
		closedStage = stage
		if idx == len(m.stages)-1 {
			// M3a S5: the retro is built and written inside this same
			// transaction, before the archive is applied and committed — a
			// retro write failure rolls the archive back entirely
			// (fail-closed, loud log below).
			if m.archiveHook != nil {
				wrote, err := m.archiveHook(tx, projectID)
				hookFilePath = wrote
				if err != nil {
					return fmt.Errorf("sm: archive retro failed project=%s (archive fails closed): %w", projectID, err)
				}
			}
			if _, err := tx.Exec(
				"UPDATE projects SET status = ?, archived_at = ? WHERE id = ?",
				projectArchived, ts, projectID,
			); err != nil {
				return fmt.Errorf("sm: archive project=%s: %w", projectID, err)
			}
			if _, err := m.log.Append(tx, ts, evProjectArchived, entityProject, projectID, map[string]any{
				"stage_id": stage,
			}); err != nil {
				return fmt.Errorf("sm: append %s event project=%s: %w", evProjectArchived, projectID, err)
			}
			archived = true
			return nil
		}
		next := m.stages[idx+1]
		nextID, err := newRunID()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(
			"INSERT INTO stage_runs (id, project_id, stage, state, started_at) VALUES (?, ?, ?, ?, ?)",
			nextID, projectID, next, stateRunning, ts,
		); err != nil {
			return fmt.Errorf("sm: insert stage run project=%s stage=%s: %w", projectID, next, err)
		}
		if _, err := m.log.Append(tx, ts, evStageStarted, entityProject, projectID, map[string]any{
			"stage_id": next,
			"to_state": stateRunning,
		}); err != nil {
			return fmt.Errorf("sm: append %s event project=%s: %w", evStageStarted, projectID, err)
		}
		openedStage = next
		return nil
	})
	if err != nil {
		// The hook's file lives outside the transaction: when the archive
		// failed after the hook wrote it (status update, project.archived
		// append, commit), the rolled-back tx leaves an orphan that would
		// block every archive retry behind "already exists". Remove it
		// best-effort — a removal failure is logged loudly but never masks
		// the original error. A hook error leg that self-cleans reports ""
		// (no remove attempted); a hook that wrote nothing reports "" too.
		if hookFilePath != "" {
			if rmErr := os.Remove(hookFilePath); rmErr != nil && !os.IsNotExist(rmErr) {
				log.Printf("sm: remove orphaned hook file %s after failed advance project=%s: %v", hookFilePath, projectID, rmErr)
			}
		}
		log.Printf("sm: advance rejected project=%s gate_ok=%t: %v", projectID, gateOK, err)
		return err
	}
	switch {
	case archived:
		log.Printf("sm: project=%s archived at stage=%s (last declared stage gate passed)", projectID, closedStage)
	case openedStage != "":
		log.Printf("sm: project=%s advanced stage=%s -> stage=%s (gate passed)", projectID, closedStage, openedStage)
	default:
		log.Printf("sm: project=%s stage=%s blocked (gate failed)", projectID, closedStage)
	}
	return nil
}

// PauseRun pauses the project's open run. Overlay only: stage_runs.state
// becomes paused and projects.status is never touched. Fail-closed: only a
// running run can pause.
func (m *Machine) PauseRun(projectID, reason string) error {
	var stage string
	err := m.runTx(func(tx *sql.Tx) error {
		status, err := projectStatus(tx, projectID)
		if err != nil {
			return err
		}
		if status != projectActive {
			return fmt.Errorf("sm: pause project=%s: status %q is not %q", projectID, status, projectActive)
		}
		runID, st, state, err := openRun(tx, projectID)
		if err != nil {
			return err
		}
		if state != stateRunning {
			return fmt.Errorf("sm: pause project=%s stage=%s: no transition rule from state %q (only running can pause)", projectID, st, state)
		}
		ts := nowTS()
		if _, err := tx.Exec(
			"UPDATE stage_runs SET state = ? WHERE id = ?",
			statePaused, runID,
		); err != nil {
			return fmt.Errorf("sm: pause stage run project=%s stage=%s: %w", projectID, st, err)
		}
		if _, err := m.log.Append(tx, ts, evStagePaused, entityProject, projectID, map[string]any{
			"stage_id":   st,
			"from_state": state,
			"to_state":   statePaused,
			"reason":     reason,
		}); err != nil {
			return fmt.Errorf("sm: append %s event project=%s: %w", evStagePaused, projectID, err)
		}
		stage = st
		return nil
	})
	if err != nil {
		log.Printf("sm: pause rejected project=%s: %v", projectID, err)
		return err
	}
	log.Printf("sm: paused project=%s stage=%s reason=%q", projectID, stage, reason)
	return nil
}

// ResumeRun resumes the project's paused run back to running (overlay only).
// Fail-closed: only a paused run can resume.
func (m *Machine) ResumeRun(projectID string) error {
	var stage string
	err := m.runTx(func(tx *sql.Tx) error {
		status, err := projectStatus(tx, projectID)
		if err != nil {
			return err
		}
		if status != projectActive {
			return fmt.Errorf("sm: resume project=%s: status %q is not %q", projectID, status, projectActive)
		}
		runID, st, state, err := openRun(tx, projectID)
		if err != nil {
			return err
		}
		if state != statePaused {
			return fmt.Errorf("sm: resume project=%s stage=%s: no transition rules from state %q (only paused can resume)", projectID, st, state)
		}
		ts := nowTS()
		if _, err := tx.Exec(
			"UPDATE stage_runs SET state = ? WHERE id = ?",
			stateRunning, runID,
		); err != nil {
			return fmt.Errorf("sm: resume stage run project=%s stage=%s: %w", projectID, st, err)
		}
		if _, err := m.log.Append(tx, ts, evStageResumed, entityProject, projectID, map[string]any{
			"stage_id":   st,
			"from_state": state,
			"to_state":   stateRunning,
		}); err != nil {
			return fmt.Errorf("sm: append %s event project=%s: %w", evStageResumed, projectID, err)
		}
		stage = st
		return nil
	})
	if err != nil {
		log.Printf("sm: resume rejected project=%s: %v", projectID, err)
		return err
	}
	log.Printf("sm: resumed project=%s stage=%s", projectID, stage)
	return nil
}

// terminate moves the project to a terminal status (rejected / lost_bid) and
// closes any open run with state=error: blocked means "gate failed,
// recoverable", which contradicts a terminal project, so error marks the run
// as abnormally terminated. A project with no open run terminates without a
// run closure. Fail-closed: only a project in status active can terminate.
func (m *Machine) terminate(projectID, status, evType, reason string) error {
	err := m.runTx(func(tx *sql.Tx) error {
		current, err := projectStatus(tx, projectID)
		if err != nil {
			return err
		}
		if current != projectActive {
			return fmt.Errorf("sm: %s project=%s: status %q is not %q (terminals fail closed)", evType, projectID, current, projectActive)
		}
		ts := nowTS()
		payload := map[string]any{"reason": reason}
		runID, stage, _, err := openRun(tx, projectID)
		hasRun := err == nil
		if err != nil && !errors.Is(err, errNoOpenRun) {
			return err
		}
		if hasRun {
			if _, err := tx.Exec(
				"UPDATE stage_runs SET state = ?, finished_at = ? WHERE id = ?",
				stateError, ts, runID,
			); err != nil {
				return fmt.Errorf("sm: close stage run project=%s stage=%s on %s: %w", projectID, stage, evType, err)
			}
			payload["stage_id"] = stage
		}
		if _, err := tx.Exec(
			"UPDATE projects SET status = ? WHERE id = ?",
			status, projectID,
		); err != nil {
			return fmt.Errorf("sm: set terminal status project=%s status=%s: %w", projectID, status, err)
		}
		if _, err := m.log.Append(tx, ts, evType, entityProject, projectID, payload); err != nil {
			return fmt.Errorf("sm: append %s event project=%s: %w", evType, projectID, err)
		}
		return nil
	})
	if err != nil {
		log.Printf("sm: %s rejected project=%s: %v", evType, projectID, err)
		return err
	}
	log.Printf("sm: project=%s terminal_status=%s reason=%q", projectID, status, reason)
	return nil
}

// Reject terminates the project as rejected and closes any open run with
// state error.
func (m *Machine) Reject(projectID, reason string) error {
	return m.terminate(projectID, projectRejected, evProjectRejected, reason)
}

// LoseBid terminates the project as lost bid and closes any open run with
// state error.
func (m *Machine) LoseBid(projectID, reason string) error {
	return m.terminate(projectID, projectLostBid, evProjectLostBid, reason)
}
