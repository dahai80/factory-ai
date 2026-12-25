package commercial

import (
	"errors"
	"time"

	"github.com/dahai80/factory-ai/internal/accesspolicy"
	"github.com/dahai80/factory-ai/internal/store"
)

var (
	ErrVersionConflict     = errors.New("commercial aggregate version conflict")
	ErrActiveIntent        = errors.New("commercial intent already occupies exclusive slot")
	ErrIdempotencyConflict = errors.New("commercial idempotency key has different input")
	ErrPriorIntentRequired = errors.New("reopening requires a terminal prior intent")
	ErrAcceptedImmutable   = errors.New("accepted delivery is immutable")
	ErrPendingOperation    = errors.New("commercial intent has a live operation")
	ErrEvidenceRequired    = errors.New("commercial transition requires evidence")
	ErrFrozen              = errors.New("commercial aggregate is frozen")
	ErrProductionExists    = errors.New("production identity is already registered")
	ErrInvalidTransition   = errors.New("commercial state transition is not allowed")
	ErrMutationRequired    = errors.New("commercial mutation metadata is required")
)

type Mutation struct {
	TenantID       string    `json:"tenant_id"`
	Actor          string    `json:"actor"`
	EvidenceRef    string    `json:"evidence_ref"`
	IdempotencyKey string    `json:"idempotency_key"`
	Now            time.Time `json:"now"`
}

type Intent struct {
	Kind          string `json:"kind"`
	ID            string `json:"id"`
	TenantID      string `json:"tenant_id"`
	OpportunityID string `json:"opportunity_id,omitempty"`
	AccountID     string `json:"account_id,omitempty"`
	MilestoneID   string `json:"milestone_id,omitempty"`
	Round         int64  `json:"delivery_round,omitempty"`
	TargetRef     string `json:"target_ref,omitempty"`
	ActionType    string `json:"action_type,omitempty"`
	State         string `json:"state"`
	Version       int64  `json:"version"`
	Frozen        bool   `json:"frozen"`
	PriorIntentID string `json:"prior_intent_id,omitempty"`
}

type BidRequest struct {
	Mutation
	ID            string                 `json:"id"`
	OpportunityID string                 `json:"opportunity_id"`
	AccountID     string                 `json:"account_id"`
	Platform      string                 `json:"platform"`
	PriorIntentID string                 `json:"prior_intent_id,omitempty"`
	ReopenPolicy  accesspolicy.PolicyKey `json:"reopen_policy,omitempty"`
}

type DeliveryRequest struct {
	Mutation
	ID          string `json:"id"`
	MilestoneID string `json:"milestone_id"`
	Round       int64  `json:"delivery_round"`
}

type ExternalActionRequest struct {
	Mutation
	ID         string `json:"id"`
	TargetRef  string `json:"target_ref"`
	ActionType string `json:"action_type"`
}

type TransitionRequest struct {
	Mutation
	Kind            string `json:"kind"`
	ID              string `json:"id"`
	State           string `json:"state"`
	ExpectedVersion int64  `json:"expected_version"`
}

type FreezeRequest struct {
	Mutation
	Kind            string `json:"kind"`
	ID              string `json:"id"`
	ExpectedVersion int64  `json:"expected_version"`
	Reason          string `json:"reason"`
}

type ProductionRequest struct {
	Mutation
	RunID           string `json:"run_id"`
	MilestoneID     string `json:"milestone_id"`
	ContractVersion int64  `json:"contract_version"`
	BuildVersion    int64  `json:"build_version"`
	InputHash       string `json:"input_hash"`
}

type ProductionRegistration struct {
	RunID           string `json:"run_id"`
	TenantID        string `json:"tenant_id"`
	MilestoneID     string `json:"milestone_id"`
	ContractVersion int64  `json:"contract_version"`
	BuildVersion    int64  `json:"build_version"`
	InputHash       string `json:"input_hash"`
}

type operationRequest struct {
	Mutation
	ID       string
	Kind     string
	IntentID string
	Action   string
}

// OperationRequest is the exported view of the operation placeholder request;
// the operations service composes it inside its own write transaction.
type OperationRequest = operationRequest

type Service struct {
	st       *store.Store
	policies *accesspolicy.Service
}

func New(st *store.Store, policies *accesspolicy.Service) *Service {
	return &Service{st: st, policies: policies}
}
