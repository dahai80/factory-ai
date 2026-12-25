package accesspolicy

import (
	"errors"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

var (
	ErrPolicyNotFound       = errors.New("access policy not found")
	ErrPolicyExpired        = errors.New("access policy expired")
	ErrPolicyRevoked        = errors.New("access policy revoked")
	ErrVersionConflict      = errors.New("access policy version conflict")
	ErrSensitiveWriteUnsafe = errors.New("sensitive write requires secure_delete=ON")
	ErrGatewayUnverified    = errors.New("model use blocked: gateway enforcement unverified")
	ErrUnknownCapability    = errors.New("model backend capability unknown or unverified")
	ErrRetentionNotDue      = errors.New("retention minimum not reached")
	ErrRetentionHeld        = errors.New("retention reference is held")
	ErrRetentionConflict    = errors.New("retention hold conflicts with mandatory deletion deadline")
	ErrRetentionPurged      = errors.New("retention reference has already been purged")
	ErrPurgeEvidenceMissing = errors.New("purge requires complete owner checkpoint, backup, and restore evidence")
)

type PolicyKey struct {
	TenantID  string `json:"tenant_id"`
	Platform  string `json:"platform"`
	AccountID string `json:"account_id"`
	Channel   string `json:"channel"`
	Action    string `json:"action"`
	Version   int64  `json:"version"`
}

type Backend struct {
	ID              string   `json:"id"`
	URL             string   `json:"url"`
	Capabilities    []string `json:"capabilities"`
	Verified        bool     `json:"verified"`
	CapabilitiesSet bool     `json:"capabilities_set"`
}

type ModelScope struct {
	NoLLM            bool      `json:"no_llm"`
	LocalOnly        bool      `json:"local_only"`
	RequireLoopback  bool      `json:"require_loopback"`
	NoCache          bool      `json:"no_cache"`
	AllowedBackends  []Backend `json:"allowed_backends"`
	GatewayProofRef  string    `json:"gateway_proof_ref"`
	GatewayExpiresAt int64     `json:"gateway_expires_at"`
}

type Policy struct {
	PolicyKey
	Mode           string           `json:"mode"`
	AllowedOrigins []string         `json:"allowed_origins"`
	AllowedFields  []string         `json:"allowed_fields"`
	RetentionDays  int64            `json:"retention_days"`
	ModelScope     ModelScope       `json:"model_scope"`
	Quota          map[string]int64 `json:"quota"`
	EvidenceRef    string           `json:"evidence_ref"`
	ReviewedBy     string           `json:"reviewed_by"`
	ReviewedAt     int64            `json:"reviewed_at"`
	ExpiresAt      int64            `json:"expires_at"`
	RevokedAt      *int64           `json:"revoked_at"`
}

type RetentionReference struct {
	TenantID          string `json:"tenant_id"`
	ReferenceID       string `json:"reference_id"`
	ParentReferenceID string `json:"parent_reference_id,omitempty"`
	OriginalSHA256    string `json:"original_sha256"`
	FieldName         string `json:"field_name"`
	Purpose           string `json:"purpose"`
	PolicyKey
	CreatedAt             int64  `json:"created_at"`
	RetentionDays         int64  `json:"retention_days"`
	MinimumRetentionUntil int64  `json:"minimum_retention_until"`
	MandatoryDeleteAt     *int64 `json:"mandatory_delete_at"`
	DeletedAt             *int64 `json:"deleted_at"`
}

type Hold struct {
	ID          string `json:"id"`
	TenantID    string `json:"tenant_id"`
	ReferenceID string `json:"reference_id"`
	HoldType    string `json:"hold_type"`
	BasisRef    string `json:"basis_ref"`
	Owner       string `json:"owner"`
	ReviewAt    int64  `json:"review_at"`
	ExpiresAt   int64  `json:"expires_at"`
}

type PurgeRequest struct {
	TenantID                 string    `json:"tenant_id"`
	ReferenceID              string    `json:"reference_id"`
	OriginalSHA256           string    `json:"original_sha256"`
	PolicyVersion            int64     `json:"policy_version"`
	PurgeReason              string    `json:"purge_reason"`
	Now                      time.Time `json:"now"`
	CheckpointComplete       bool      `json:"checkpoint_complete"`
	WALTruncated             bool      `json:"wal_truncated"`
	BackupExpiryEvidenceRef  string    `json:"backup_expiry_evidence_ref"`
	SnapshotEvidenceRef      string    `json:"snapshot_evidence_ref"`
	RestoreReplayRef         string    `json:"restore_replay_ref"`
	ArtifactPurgeEvidenceRef string    `json:"artifact_purge_evidence_ref"`
}

type PurgeReceipt struct {
	PendingID     string `json:"pending_id"`
	TombstoneHash string `json:"tombstone_hash"`
	Completed     bool   `json:"completed"`
}

type Service struct {
	st *store.Store
}

func New(st *store.Store) *Service {
	return &Service{st: st}
}
