package production

import (
	"context"
	"errors"
	"time"
)

var (
	ErrCorrelationConflict = errors.New("production correlation key has different input")
	ErrCancelled           = errors.New("production correlation is cancelled")
	ErrStartUnknown        = errors.New("production start outcome is unknown; correlation lookup required")
	ErrProductionMismatch  = errors.New("production registration does not match start request")
	ErrExecutorRequired    = errors.New("production executor is not registered")
)

type RunState string

const (
	RunAbsent     RunState = "absent"
	RunRegistered RunState = "registered"
	RunStarted    RunState = "started"
	RunTerminal   RunState = "terminal"
	RunUnknown    RunState = "unknown"
)

type CorrelationKey struct {
	TenantID string `json:"tenant_id"`
	RunID    string `json:"run_id"`
}

type StartRequest struct {
	TenantID            string `json:"tenant_id"`
	RunID               string `json:"run_id"`
	ContractVersion     int64  `json:"contract_version"`
	MilestoneID         string `json:"milestone_id"`
	BuildVersion        int64  `json:"build_version"`
	Executor            string `json:"executor"`
	BudgetReservationID string `json:"budget_reservation_id"`
	InputHash           string `json:"input_hash"`
	PolicyBindingHash   string `json:"policy_binding_hash"`
}

func (r StartRequest) Correlation() CorrelationKey {
	return CorrelationKey{TenantID: r.TenantID, RunID: r.RunID}
}

type RunRef struct {
	ExecutorRunID string         `json:"executor_run_id,omitempty"`
	Executor      string         `json:"executor"`
	Correlation   CorrelationKey `json:"correlation"`
}

type RunFact struct {
	Correlation     CorrelationKey `json:"correlation"`
	State           RunState       `json:"state"`
	ExecutorRunID   string         `json:"executor_run_id,omitempty"`
	TerminalState   string         `json:"terminal_state,omitempty"`
	EvidenceRef     string         `json:"evidence_ref,omitempty"`
	CancelRequested bool           `json:"cancel_requested"`
	FinalCostMinor  int64          `json:"final_cost_minor"`
	ObservedAt      time.Time      `json:"observed_at"`
}

type CancelFact struct {
	Correlation    CorrelationKey `json:"correlation"`
	Requested      bool           `json:"requested"`
	Acknowledged   bool           `json:"acknowledged"`
	Terminal       bool           `json:"terminal"`
	Tombstoned     bool           `json:"tombstoned"`
	FinalCostMinor int64          `json:"final_cost_minor"`
	EvidenceRef    string         `json:"evidence_ref,omitempty"`
}

type Executor interface {
	Start(context.Context, StartRequest) (RunRef, error)
	Lookup(context.Context, CorrelationKey) (RunFact, error)
	Cancel(context.Context, CorrelationKey) (CancelFact, error)
}
