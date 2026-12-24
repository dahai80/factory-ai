// Package ownership implements shared-resource ownership and cutover
// (V2.2.1 contract 07): one active holder per resource, monotonic epochs
// with an independent persisted floor, atomic declaration snapshots, and a
// journaled cutover state machine. Fail-closed authorization is reusable by
// Console and CLI guards.
package ownership

import (
	"errors"
	"time"
)

const (
	TypeAccount    = "account"
	TypeDesktop    = "desktop"
	TypeCollection = "collection"

	// After cutover exactly one publisher is eligible.
	PublisherFactoryAI = "factory-ai"
	// Legacy manual publisher: supported only before cutover, 7-day lease.
	PublisherLegacy = "legacy"

	StatusActive      = "active"
	StatusDraining    = "draining"
	StatusUnowned     = "unowned"
	StatusQuarantined = "quarantined"

	DefaultRenewSeconds   = 30
	DefaultLeaseSeconds   = 90
	LegacyLeaseMaxSeconds = 7 * 24 * 3600
)

// Cutover steps (contract 07 §3): every step must be journaled before the
// new generation is issued.
const (
	StepInventory          = "inventory"
	StepBackupReconcile    = "backup_reconcile"
	StepShadowMatch        = "shadow_match"
	StepAcquisitionStop    = "acquisition_stop"
	StepDrainTasks         = "drain_tasks"
	StepSchedulesDisabled  = "schedules_disabled"
	StepOldRevoked         = "old_revoked"
	StepCredentialIsolated = "credential_isolated"
	StepNegativeControls   = "negative_controls"
)

var RequiredSteps = []string{
	StepInventory, StepBackupReconcile, StepShadowMatch, StepAcquisitionStop,
	StepDrainTasks, StepSchedulesDisabled, StepOldRevoked, StepCredentialIsolated,
	StepNegativeControls,
}

var (
	ErrNotOwner            = errors.New("ownership: caller is not the active holder")
	ErrLeaseExpired        = errors.New("ownership: lease expired")
	ErrEpochBelowFloor     = errors.New("ownership: epoch at or below persisted floor")
	ErrPublisherDenied     = errors.New("ownership: publisher not eligible for this resource")
	ErrStatusDenied        = errors.New("ownership: resource status forbids the operation")
	ErrDeclarationMissing  = errors.New("ownership: declaration snapshot missing")
	ErrDeclarationMismatch = errors.New("ownership: declaration does not match database")
	ErrCutoverIncomplete   = errors.New("ownership: cutover steps missing")
	ErrNotFound            = errors.New("ownership: resource not found")
	ErrInvalidRequest      = errors.New("ownership: request invalid")
)

// Resource is the authoritative ownership row.
type Resource struct {
	Type       string `json:"resource_type"`
	Key        string `json:"resource_key"`
	Owner      string `json:"owner"`
	Publisher  string `json:"publisher"`
	Status     string `json:"status"`
	Epoch      int64  `json:"epoch"`
	LeaseUntil int64  `json:"lease_until"`
}

// Snapshot is the published read-only declaration for one generation.
// Authorization compares it field-by-field against the database.
type Snapshot struct {
	Type       string `json:"resource_type"`
	Key        string `json:"resource_key"`
	Owner      string `json:"owner"`
	Publisher  string `json:"publisher"`
	Status     string `json:"status"`
	Epoch      int64  `json:"epoch"`
	LeaseUntil int64  `json:"lease_until"`
	DeclaredAt int64  `json:"declared_at"`
}

type IssueRequest struct {
	TenantID     string    `json:"tenant_id"`
	Type         string    `json:"resource_type"`
	Key          string    `json:"resource_key"`
	Owner        string    `json:"owner"`
	Publisher    string    `json:"publisher"`
	Epoch        int64     `json:"epoch"`
	LeaseSeconds int64     `json:"lease_seconds"`
	Now          time.Time `json:"now"`
}

type RenewRequest struct {
	TenantID     string    `json:"tenant_id"`
	Type         string    `json:"resource_type"`
	Key          string    `json:"resource_key"`
	Owner        string    `json:"owner"`
	Epoch        int64     `json:"epoch"`
	LeaseSeconds int64     `json:"lease_seconds"`
	Now          time.Time `json:"now"`
}

type RevokeRequest struct {
	TenantID string    `json:"tenant_id"`
	Type     string    `json:"resource_type"`
	Key      string    `json:"resource_key"`
	Actor    string    `json:"actor"`
	Reason   string    `json:"reason"`
	Now      time.Time `json:"now"`
}

type QuarantineRequest struct {
	TenantID string    `json:"tenant_id"`
	Type     string    `json:"resource_type"`
	Key      string    `json:"resource_key"`
	Actor    string    `json:"actor"`
	Reason   string    `json:"reason"`
	Now      time.Time `json:"now"`
}

type DrainRequest struct {
	TenantID string    `json:"tenant_id"`
	Type     string    `json:"resource_type"`
	Key      string    `json:"resource_key"`
	Actor    string    `json:"actor"`
	Now      time.Time `json:"now"`
}

type ResetRequest struct {
	TenantID string    `json:"tenant_id"`
	Type     string    `json:"resource_type"`
	Key      string    `json:"resource_key"`
	Actor    string    `json:"actor"`
	Now      time.Time `json:"now"`
}

type AuthorizeRequest struct {
	TenantID string    `json:"tenant_id"`
	Snapshot Snapshot  `json:"snapshot"`
	Now      time.Time `json:"now"`
}

type CutoverRequest struct {
	TenantID string    `json:"tenant_id"`
	Type     string    `json:"resource_type"`
	Key      string    `json:"resource_key"`
	Now      time.Time `json:"now"`
}

type RollbackRequest struct {
	TenantID         string    `json:"tenant_id"`
	Type             string    `json:"resource_type"`
	Key              string    `json:"resource_key"`
	Actor            string    `json:"actor"`
	Reason           string    `json:"reason"`
	NewEndpointOwner string    `json:"new_endpoint_owner"`
	Epoch            int64     `json:"epoch"`
	Now              time.Time `json:"now"`
}
