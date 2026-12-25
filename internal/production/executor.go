package production

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

type Service struct {
	st              *store.Store
	mu              sync.RWMutex
	executors       map[string]Executor
	approvedOrigins []string
}

func New(st *store.Store) *Service {
	return &Service{st: st, executors: make(map[string]Executor)}
}

func (s *Service) RegisterExecutor(name string, executor Executor) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.executors[name] = executor
}

func (s *Service) executor(name string) Executor {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.executors[name]
}

type correlationRecord struct {
	State          RunState
	Executor       string
	ExecutorRunID  string
	InputHash      string
	Cancelled      bool
	CancelAck      bool
	TerminalState  string
	FinalCostMinor int64
	EvidenceRef    string
}

func (s *Service) Start(ctx context.Context, req StartRequest) (RunRef, error) {
	key := req.Correlation()
	hash, err := startHash(req)
	if err != nil {
		return RunRef{}, err
	}
	// The registration gate runs before any correlation row is written so a
	// rejected start leaves no partial 'starting' record behind.
	if err := s.requireRegistration(ctx, req); err != nil {
		log.Printf("production: start gate tenant=%s run=%s failed: %v", req.TenantID, req.RunID, err)
		return RunRef{}, err
	}
	record, err := s.prepareStart(ctx, req, hash)
	if err != nil {
		log.Printf("production: prepare start tenant=%s run=%s failed: %v", req.TenantID, req.RunID, err)
		return RunRef{}, err
	}
	if record.ExecutorRunID != "" {
		return RunRef{ExecutorRunID: record.ExecutorRunID, Executor: record.Executor, Correlation: key}, nil
	}
	backend := s.executor(req.Executor)
	if backend == nil {
		return RunRef{}, ErrExecutorRequired
	}
	log.Printf("production: starting tenant=%s run=%s executor=%s", req.TenantID, req.RunID, req.Executor)
	ref, startErr := backend.Start(ctx, req)
	if startErr == nil && ref.ExecutorRunID == "" {
		startErr = errors.New("executor returned no run id")
	}
	state := RunStarted
	if startErr != nil {
		state = RunUnknown
	}
	if err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		result, err := tx.ExecContext(ctx, "UPDATE production_correlation SET state = CASE WHEN state = 'cancel_requested' THEN state ELSE ? END, executor_run_id = ?, updated_at = ? WHERE tenant_id = ? AND run_id = ? AND state IN ('starting', 'cancel_requested')", state, ref.ExecutorRunID, time.Now().UTC().Unix(), req.TenantID, req.RunID)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrStartUnknown
		}
		return nil
	}); err != nil {
		return RunRef{}, fmt.Errorf("%w: persist start result: %v", ErrStartUnknown, err)
	}
	if startErr != nil {
		return RunRef{}, fmt.Errorf("%w: %v", ErrStartUnknown, startErr)
	}
	if state == RunStarted {
		var cancelled int
		if err := s.st.ReadDB().QueryRowContext(ctx, "SELECT cancelled_tombstone FROM production_correlation WHERE tenant_id = ? AND run_id = ?", req.TenantID, req.RunID).Scan(&cancelled); err != nil {
			return RunRef{}, fmt.Errorf("%w: read cancellation after start: %v", ErrStartUnknown, err)
		}
		if cancelled != 0 {
			return RunRef{}, fmt.Errorf("%w: cancellation raced start; lookup and downstream cancellation required", ErrStartUnknown)
		}
	}
	ref.Correlation = key
	ref.Executor = req.Executor
	return ref, nil
}

func (s *Service) prepareStart(ctx context.Context, req StartRequest, hash string) (correlationRecord, error) {
	var record correlationRecord
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var milestone, inputHash string
		var contract, build int64
		err := tx.QueryRowContext(ctx, "SELECT milestone_id, contract_version, build_version, input_hash FROM production_run WHERE tenant_id = ? AND run_id = ?", req.TenantID, req.RunID).Scan(&milestone, &contract, &build, &inputHash)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrProductionMismatch
		}
		if err != nil {
			return err
		}
		if milestone != req.MilestoneID || contract != req.ContractVersion || build != req.BuildVersion || inputHash != req.InputHash {
			return ErrProductionMismatch
		}
		record, err = readCorrelation(ctx, tx, req.Correlation())
		if errors.Is(err, sql.ErrNoRows) {
			now := time.Now().UTC().Unix()
			if _, err := tx.ExecContext(ctx, "INSERT INTO production_correlation (tenant_id, run_id, input_hash, executor, budget_reservation_id, policy_binding_hash, state, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, 'starting', ?, ?)", req.TenantID, req.RunID, hash, req.Executor, req.BudgetReservationID, req.PolicyBindingHash, now, now); err != nil {
				return err
			}
			record = correlationRecord{State: "starting", Executor: req.Executor, InputHash: hash}
			return nil
		}
		if err != nil {
			return err
		}
		if record.Cancelled || record.State == "cancel_requested" {
			return ErrCancelled
		}
		if record.InputHash != hash {
			return ErrCorrelationConflict
		}
		if record.State == RunUnknown || record.State == RunStarted || record.State == "starting" {
			if record.ExecutorRunID != "" {
				return nil
			}
			return ErrStartUnknown
		}
		if record.State == RunTerminal {
			if record.ExecutorRunID != "" {
				return nil
			}
			return ErrStartUnknown
		}
		return ErrCorrelationConflict
	})
	return record, err
}

func readCorrelation(ctx context.Context, tx store.WriteTx, key CorrelationKey) (correlationRecord, error) {
	var record correlationRecord
	var cancelled, acknowledged int
	err := tx.QueryRowContext(ctx, "SELECT state, executor, COALESCE(executor_run_id, ''), input_hash, cancelled_tombstone, cancel_acknowledged, terminal_state, final_cost_minor, evidence_ref FROM production_correlation WHERE tenant_id = ? AND run_id = ?", key.TenantID, key.RunID).Scan(&record.State, &record.Executor, &record.ExecutorRunID, &record.InputHash, &cancelled, &acknowledged, &record.TerminalState, &record.FinalCostMinor, &record.EvidenceRef)
	record.Cancelled = cancelled != 0
	record.CancelAck = acknowledged != 0
	return record, err
}

func (s *Service) Lookup(ctx context.Context, key CorrelationKey) (RunFact, error) {
	fact := RunFact{Correlation: key, State: RunAbsent}
	var record correlationRecord
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var err error
		record, err = readCorrelation(ctx, tx, key)
		return err
	})
	if errors.Is(err, sql.ErrNoRows) {
		return fact, nil
	}
	if err != nil {
		return fact, err
	}
	fact = factFromRecord(key, record)
	if record.Cancelled || record.State == "cancel_requested" {
		if record.ExecutorRunID == "" {
			return fact, nil
		}
	}
	backend := s.executor(record.Executor)
	if backend == nil {
		fact.State = RunUnknown
		return fact, nil
	}
	observed, err := backend.Lookup(ctx, key)
	if err != nil {
		log.Printf("production: backend lookup failed tenant=%s run=%s executor=%s: %v", key.TenantID, key.RunID, record.Executor, err)
		fact.State = RunUnknown
		return fact, nil
	}
	if observed.State == RunAbsent && record.State != RunAbsent && record.State != RunRegistered {
		fact.State = RunUnknown
		return fact, nil
	}
	if observed.State == RunTerminal {
		err = s.st.WriteTx(ctx, func(tx store.WriteTx) error {
			_, err := tx.ExecContext(ctx, "UPDATE production_correlation SET state = ?, terminal_state = ?, final_cost_minor = ?, evidence_ref = ?, updated_at = ? WHERE tenant_id = ? AND run_id = ?", RunTerminal, observed.TerminalState, observed.FinalCostMinor, observed.EvidenceRef, time.Now().UTC().Unix(), key.TenantID, key.RunID)
			return err
		})
		if err != nil {
			return fact, err
		}
	}
	observed.Correlation = key
	observed.CancelRequested = record.Cancelled
	return observed, nil
}

func factFromRecord(key CorrelationKey, record correlationRecord) RunFact {
	return RunFact{Correlation: key, State: record.State, ExecutorRunID: record.ExecutorRunID, TerminalState: record.TerminalState, EvidenceRef: record.EvidenceRef, CancelRequested: record.Cancelled, FinalCostMinor: record.FinalCostMinor}
}

func (s *Service) Cancel(ctx context.Context, key CorrelationKey) (CancelFact, error) {
	fact := CancelFact{Correlation: key, Requested: true}
	var record correlationRecord
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var err error
		record, err = readCorrelation(ctx, tx, key)
		if errors.Is(err, sql.ErrNoRows) {
			now := time.Now().UTC().Unix()
			if _, err := tx.ExecContext(ctx, "INSERT INTO production_correlation (tenant_id, run_id, input_hash, executor, state, cancelled_tombstone, cancel_requested_at, created_at, updated_at) VALUES (?, ?, '', '', 'cancelled_tombstone', 1, ?, ?, ?)", key.TenantID, key.RunID, now, now, now); err != nil {
				return err
			}
			record = correlationRecord{State: "cancelled_tombstone", Cancelled: true}
			fact.Tombstoned = true
			return nil
		}
		if err != nil {
			return err
		}
		if record.State == "cancel_requested" || record.State == "cancelled_tombstone" {
			fact.Tombstoned = record.Cancelled
			fact.Acknowledged = record.CancelAck
			fact.FinalCostMinor = record.FinalCostMinor
			fact.EvidenceRef = record.EvidenceRef
			return nil
		}
		_, err = tx.ExecContext(ctx, "UPDATE production_correlation SET state = 'cancel_requested', cancelled_tombstone = 1, cancel_requested_at = COALESCE(cancel_requested_at, ?), updated_at = ? WHERE tenant_id = ? AND run_id = ?", time.Now().UTC().Unix(), time.Now().UTC().Unix(), key.TenantID, key.RunID)
		record.Cancelled = true
		return err
	})
	if err != nil {
		return fact, err
	}
	if fact.Tombstoned && record.State == "cancelled_tombstone" || record.State == "cancel_requested" && (fact.Acknowledged || record.CancelAck) {
		return fact, nil
	}
	backend := s.executor(record.Executor)
	if backend == nil {
		return fact, nil
	}
	observed, err := backend.Cancel(ctx, key)
	if err != nil {
		return fact, err
	}
	fact.Acknowledged = observed.Acknowledged
	fact.Terminal = observed.Terminal
	fact.FinalCostMinor = observed.FinalCostMinor
	fact.EvidenceRef = observed.EvidenceRef
	terminalState := ""
	if observed.Terminal {
		terminalState = "cancelled"
	}
	log.Printf("production: cancel acknowledged tenant=%s run=%s executor=%s acknowledged=%t terminal=%t", key.TenantID, key.RunID, record.Executor, observed.Acknowledged, observed.Terminal)
	err = s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		_, err := tx.ExecContext(ctx, "UPDATE production_correlation SET cancel_acknowledged = ?, terminal_state = CASE WHEN terminal_state = '' THEN ? ELSE terminal_state END, final_cost_minor = CASE WHEN final_cost_minor = 0 THEN ? ELSE final_cost_minor END, evidence_ref = CASE WHEN evidence_ref = '' THEN ? ELSE evidence_ref END, updated_at = ? WHERE tenant_id = ? AND run_id = ?", observed.Acknowledged, terminalState, observed.FinalCostMinor, observed.EvidenceRef, time.Now().UTC().Unix(), key.TenantID, key.RunID)
		return err
	})
	return fact, err
}

func startHash(req StartRequest) (string, error) {
	encoded, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}
