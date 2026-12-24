package operations

import (
	"errors"
	"time"

	"github.com/dahai80/factory-ai/internal/commercial"
)

const (
	ChannelMachine = "machine"
	ChannelManual  = "manual"

	StateReserved                = "reserved"
	StatePreflightCheck          = "preflight_check"
	StateAwaitingManualSubmit    = "awaiting_manual_submit"
	StateManualHandoffInProgress = "manual_handoff_in_progress"
	StateDispatchStarted         = "dispatch_started"
	StateManualVerify            = "manual_verify"
	StateAbortedPreflight        = "aborted_preflight"
	StateConfirmedNotSent        = "confirmed_not_sent"
	StateSucceeded               = "succeeded"

	LegCurrency = "currency"
	LegQuota    = "quota"
	LegToken    = "token"

	VerdictPass   = "pass"
	VerdictBlock  = "block"
	VerdictReview = "review"

	PreviewViewed = "viewed"
	PreviewCopied = "copied"
	PreviewOpened = "opened"

	OutcomeSucceeded        = "succeeded"
	OutcomeConfirmedNotSent = "confirmed_not_sent"

	// Contract 04 guidance: approval review cap 2 hours, machine receipt
	// wait 120 seconds, manual handoff reconcile window matches the review cap.
	ReceiptWaitSeconds     = 120
	ReviewWindowSeconds    = 7200
	ReconcileWindowSeconds = 7200
)

var (
	ErrPendingOperation            = commercial.ErrPendingOperation
	ErrEffectKeyTaken              = errors.New("operations effect key already retained by a terminal operation")
	ErrApprovalConsumed            = errors.New("operations approval already consumed by another operation")
	ErrApprovalRequired            = errors.New("operations requires an approved human approval with matching subject")
	ErrAbandonNotConfirmed         = errors.New("operations abandon requires explicit not-operated confirmation")
	ErrAbandonContraryEvidence     = errors.New("operations abandon blocked by contrary evidence")
	ErrMachineStopEvidenceRequired = errors.New("confirmed_not_sent requires machine endpoint stop evidence")
	ErrStateTransition             = errors.New("operations state transition not allowed")
	ErrBindingRequired             = errors.New("operations requires a valid passing preflight binding")
	ErrChannelMismatch             = errors.New("operations channel is immutable and does not match the request")
	ErrNotFound                    = errors.New("operations record not found")
	ErrInvalidRequest              = errors.New("operations request is invalid")
	ErrComplianceRequired          = errors.New("operations requires a valid compliance pass for the presented payload")
)

type Mutation = commercial.Mutation

type ReservationLeg struct {
	LegKind          string `json:"leg_kind"`
	Asset            string `json:"asset"`
	Units            int64  `json:"units"`
	OrigAmountMinor  int64  `json:"orig_amount_minor,omitempty"`
	OrigCurrency     string `json:"orig_currency,omitempty"`
	ReservedUSDMinor int64  `json:"reserved_usd_minor,omitempty"`
	FXSnapshotID     string `json:"fx_snapshot_id,omitempty"`
}

type ReservationRequest struct {
	Mutation
	OperationID string           `json:"operation_id"`
	Legs        []ReservationLeg `json:"legs"`
}

type ReservationResult struct {
	ReservationIDs []string `json:"reservation_ids"`
}

type ReserveRequest struct {
	Mutation
	OperationID         string                            `json:"operation_id"`
	Channel             string                            `json:"channel"`
	Action              string                            `json:"action"`
	Target              string                            `json:"target,omitempty"`
	PayloadHash         string                            `json:"payload_hash,omitempty"`
	ApprovalRowID       int64                             `json:"approval_rowid"`
	ApprovalSubjectHash string                            `json:"approval_subject_hash,omitempty"`
	Owner               string                            `json:"owner,omitempty"`
	Bid                 *commercial.BidRequest            `json:"bid,omitempty"`
	Delivery            *commercial.DeliveryRequest       `json:"delivery,omitempty"`
	External            *commercial.ExternalActionRequest `json:"external,omitempty"`
	Legs                []ReservationLeg                  `json:"legs,omitempty"`
}

type Operation struct {
	ID             string `json:"id"`
	TenantID       string `json:"tenant_id"`
	Kind           string `json:"kind"`
	IntentID       string `json:"intent_id"`
	ActionKey      string `json:"action_key"`
	Action         string `json:"action"`
	State          string `json:"state"`
	Channel        string `json:"channel"`
	Owner          string `json:"owner,omitempty"`
	Target         string `json:"target,omitempty"`
	PayloadHash    string `json:"payload_hash,omitempty"`
	ApprovalRef    string `json:"approval_ref,omitempty"`
	ApprovalRowID  int64  `json:"approval_rowid"`
	Epoch          int64  `json:"epoch"`
	NoRedispatch   bool   `json:"no_redispatch"`
	ReviewDueAt    int64  `json:"review_due_at,omitempty"`
	ReceiptDueAt   int64  `json:"receipt_due_at,omitempty"`
	ReconcileDueAt int64  `json:"reconcile_due_at,omitempty"`
	CreatedAt      int64  `json:"created_at"`
	UpdatedAt      int64  `json:"updated_at"`
}

type PreflightRequest struct {
	TenantID        string    `json:"tenant_id"`
	OperationID     string    `json:"operation_id"`
	Actor           string    `json:"actor"`
	Channel         string    `json:"channel"`
	LeaseID         string    `json:"lease_id,omitempty"`
	Target          string    `json:"target"`
	PayloadHash     string    `json:"payload_hash"`
	PolicyVersion   string    `json:"policy_version"`
	RulesVersion    string    `json:"rules_version"`
	ContractVersion int64     `json:"contract_version"`
	ExpectedVersion int64     `json:"expected_version"`
	Verdict         string    `json:"verdict"`
	ValidUntil      time.Time `json:"valid_until"`
	Now             time.Time `json:"now"`
	EvidenceRef     string    `json:"evidence_ref,omitempty"`
	// OperatorSessionEvidence records the verified logged-in self session the
	// operator presented on the manual channel (contract 04).
	OperatorSessionEvidence string `json:"operator_session_evidence,omitempty"`
}

type PreflightBinding struct {
	TenantID        string `json:"tenant_id"`
	OperationID     string `json:"operation_id"`
	Channel         string `json:"channel"`
	Target          string `json:"target"`
	PayloadHash     string `json:"payload_hash"`
	ApprovalRef     string `json:"approval_ref,omitempty"`
	ApprovalRowID   int64  `json:"approval_rowid"`
	PolicyVersion   string `json:"policy_version"`
	RulesVersion    string `json:"rules_version"`
	ContractVersion int64  `json:"contract_version"`
	ExpectedVersion int64  `json:"expected_version"`
	Epoch           int64  `json:"epoch"`
	Verdict         string `json:"verdict"`
	ValidUntil      int64  `json:"valid_until"`
	LeaseID         string `json:"lease_id,omitempty"`
	RecordedAt      int64  `json:"recorded_at"`
}

type DispatchRequest struct {
	TenantID        string    `json:"tenant_id"`
	OperationID     string    `json:"operation_id"`
	Actor           string    `json:"actor"`
	Now             time.Time `json:"now"`
	ForceRedispatch bool      `json:"force_redispatch,omitempty"`
	// Executor identity forms the capability tuple checked before dispatch.
	Executor        string `json:"executor"`
	ExecutorVersion string `json:"executor_version"`
	Environment     string `json:"environment"`
}

type DispatchResult struct {
	Winner bool   `json:"winner"`
	State  string `json:"state"`
}

type LostRequest struct {
	TenantID    string    `json:"tenant_id"`
	OperationID string    `json:"operation_id"`
	Actor       string    `json:"actor"`
	Reason      string    `json:"reason"`
	EvidenceRef string    `json:"evidence_ref"`
	Now         time.Time `json:"now"`
}

type PreviewRequest struct {
	TenantID    string    `json:"tenant_id"`
	OperationID string    `json:"operation_id"`
	Kind        string    `json:"kind"`
	Now         time.Time `json:"now"`
}

type AbandonRequest struct {
	TenantID           string    `json:"tenant_id"`
	OperationID        string    `json:"operation_id"`
	Actor              string    `json:"actor"`
	ConfirmNotOperated bool      `json:"confirm_not_operated"`
	Now                time.Time `json:"now"`
}

type HandoffRequest struct {
	TenantID    string    `json:"tenant_id"`
	OperationID string    `json:"operation_id"`
	Actor       string    `json:"actor"`
	Now         time.Time `json:"now"`
	// OperatorSessionEvidence records the verified logged-in self session.
	OperatorSessionEvidence string `json:"operator_session_evidence,omitempty"`
}

type HandoffResult struct {
	Winner bool   `json:"winner"`
	State  string `json:"state"`
}

type ReconcileRequest struct {
	TenantID            string    `json:"tenant_id"`
	OperationID         string    `json:"operation_id"`
	Actor               string    `json:"actor"`
	Outcome             string    `json:"outcome"`
	EvidenceRef         string    `json:"evidence_ref"`
	MachineStopEvidence bool      `json:"machine_stop_evidence"`
	Now                 time.Time `json:"now"`
}

type ReconcileResult struct {
	Settled bool   `json:"settled"`
	State   string `json:"state"`
}

type ExpireRequest struct {
	Now time.Time `json:"now"`
}

type Escalation struct {
	EscalationID string `json:"escalation_id"`
	TenantID     string `json:"tenant_id"`
	OperationID  string `json:"operation_id"`
	Kind         string `json:"kind"`
	Acknowledged bool   `json:"acknowledged"`
	CreatedAt    int64  `json:"created_at"`
}
