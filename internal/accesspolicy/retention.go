package accesspolicy

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strconv"
	"strings"

	"github.com/dahai80/factory-ai/internal/store"
)

var sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

type purgeBinding struct {
	TenantID       string
	ReferenceID    string
	OriginalSHA256 string
	PolicyVersion  int64
	PurgeReason    string
}

type pendingPurge struct {
	purgeBinding
	RequestedAt              int64
	CheckpointComplete       bool
	WALTruncated             bool
	BackupExpiryEvidenceRef  string
	SnapshotEvidenceRef      string
	RestoreReplayRef         string
	ArtifactPurgeEvidenceRef string
	TombstoneHash            string
	Completed                bool
}

func (s *Service) RegisterReference(ctx context.Context, reference RetentionReference) (RetentionReference, error) {
	if reference.TenantID == "" || reference.ReferenceID == "" || reference.FieldName == "" || reference.Purpose == "" || !sha256Pattern.MatchString(reference.OriginalSHA256) || reference.CreatedAt <= 0 {
		return RetentionReference{}, fmt.Errorf("retention reference requires tenant, opaque reference, field, purpose, digest, and creation time")
	}
	if reference.TenantID != reference.PolicyKey.TenantID {
		return RetentionReference{}, fmt.Errorf("retention reference tenant does not match policy tenant")
	}
	if reference.ParentReferenceID == reference.ReferenceID {
		return RetentionReference{}, fmt.Errorf("retention reference cannot be its own parent")
	}
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		if err := verifySensitiveWrite(ctx, tx); err != nil {
			return err
		}
		var policyRetention int64
		err := tx.QueryRowContext(ctx, `SELECT retention_days FROM access_policy WHERE tenant_id = ? AND platform = ? AND account_id = ? AND channel = ? AND action = ? AND version = ?`, reference.PolicyKey.TenantID, reference.PolicyKey.Platform, reference.PolicyKey.AccountID, reference.PolicyKey.Channel, reference.PolicyKey.Action, reference.PolicyKey.Version).Scan(&policyRetention)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrPolicyNotFound
		}
		if err != nil {
			return fmt.Errorf("read policy retention: %w", err)
		}
		if reference.RetentionDays < policyRetention {
			return fmt.Errorf("retention period %d is shorter than policy minimum %d", reference.RetentionDays, policyRetention)
		}
		if reference.MinimumRetentionUntil == 0 {
			reference.MinimumRetentionUntil = reference.CreatedAt + reference.RetentionDays*86400
		} else if reference.MinimumRetentionUntil < reference.CreatedAt+reference.RetentionDays*86400 {
			return fmt.Errorf("retention deadline is shorter than field and purpose minimum")
		}
		var deletedAt sql.NullInt64
		err = tx.QueryRowContext(ctx, `SELECT deleted_at FROM retention_reference WHERE tenant_id = ? AND original_sha256 = ? LIMIT 1`, reference.TenantID, reference.OriginalSHA256).Scan(&deletedAt)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check shared retention purge state: %w", err)
		}
		if deletedAt.Valid {
			return ErrRetentionPurged
		}
		if reference.ParentReferenceID != "" {
			var parentDigest string
			var parentDeletedAt sql.NullInt64
			err := tx.QueryRowContext(ctx, `SELECT original_sha256, deleted_at FROM retention_reference WHERE tenant_id = ? AND reference_id = ?`, reference.TenantID, reference.ParentReferenceID).Scan(&parentDigest, &parentDeletedAt)
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("retention parent reference not found")
			}
			if err != nil {
				return fmt.Errorf("read retention parent: %w", err)
			}
			if parentDeletedAt.Valid {
				return ErrRetentionPurged
			}
			if parentDigest != reference.OriginalSHA256 {
				return fmt.Errorf("retention parent and derived content digests differ")
			}
		}
		if reference.MandatoryDeleteAt != nil && *reference.MandatoryDeleteAt < reference.MinimumRetentionUntil {
			log.Printf("accesspolicy: retention deadlines require authorized resolution tenant=%s reference=%s deadline=%d minimum_until=%d", reference.TenantID, reference.ReferenceID, *reference.MandatoryDeleteAt, reference.MinimumRetentionUntil)
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO retention_reference (tenant_id, reference_id, parent_reference_id, original_sha256, field_name, purpose, policy_tenant_id, policy_platform, policy_account_id, policy_channel, policy_action, policy_version, created_at, minimum_retention_until, mandatory_delete_at, deleted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, reference.TenantID, reference.ReferenceID, nullableString(reference.ParentReferenceID), reference.OriginalSHA256, reference.FieldName, reference.Purpose, reference.PolicyKey.TenantID, reference.PolicyKey.Platform, reference.PolicyKey.AccountID, reference.PolicyKey.Channel, reference.PolicyKey.Action, reference.PolicyKey.Version, reference.CreatedAt, reference.MinimumRetentionUntil, reference.MandatoryDeleteAt, reference.DeletedAt)
		if err != nil {
			return fmt.Errorf("register retention reference: %w", err)
		}
		return nil
	})
	if err != nil {
		return RetentionReference{}, err
	}
	log.Printf("accesspolicy: registered retention reference tenant=%s reference=%s digest_prefix=%s minimum_until=%d", reference.TenantID, reference.ReferenceID, reference.OriginalSHA256[:12], reference.MinimumRetentionUntil)
	return reference, nil
}

func verifySensitiveWrite(ctx context.Context, tx store.WriteTx) error {
	var secureDelete int
	if err := tx.QueryRowContext(ctx, "PRAGMA secure_delete").Scan(&secureDelete); err != nil {
		return fmt.Errorf("verify secure_delete before sensitive write: %w", err)
	}
	if secureDelete != 1 {
		return ErrSensitiveWriteUnsafe
	}
	return nil
}

func (s *Service) HoldReference(ctx context.Context, hold Hold) (Hold, error) {
	if hold.ID == "" || hold.TenantID == "" || hold.ReferenceID == "" || hold.HoldType == "" || hold.BasisRef == "" || hold.Owner == "" || hold.ReviewAt <= 0 || hold.ExpiresAt <= hold.ReviewAt {
		return Hold{}, fmt.Errorf("retention hold requires scope, type, basis, owner, review, and later expiry")
	}
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		if err := verifySensitiveWrite(ctx, tx); err != nil {
			return err
		}
		var mandatoryDeleteAt sql.NullInt64
		var deletedAt sql.NullInt64
		err := tx.QueryRowContext(ctx, `SELECT mandatory_delete_at, deleted_at FROM retention_reference WHERE tenant_id = ? AND reference_id = ?`, hold.TenantID, hold.ReferenceID).Scan(&mandatoryDeleteAt, &deletedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("retention hold scope does not match a registered reference")
		}
		if err != nil {
			return fmt.Errorf("read retention hold scope: %w", err)
		}
		if deletedAt.Valid {
			return ErrRetentionPurged
		}
		if mandatoryDeleteAt.Valid && hold.ExpiresAt >= mandatoryDeleteAt.Int64 {
			log.Printf("accesspolicy: hold conflicts with mandatory deletion tenant=%s reference=%s hold=%s deadline=%d", hold.TenantID, hold.ReferenceID, hold.ID, mandatoryDeleteAt.Int64)
			return ErrRetentionConflict
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO retention_hold (id, tenant_id, reference_id, hold_type, basis_ref, owner, review_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, hold.ID, hold.TenantID, hold.ReferenceID, hold.HoldType, hold.BasisRef, hold.Owner, hold.ReviewAt, hold.ExpiresAt)
		if err != nil {
			return fmt.Errorf("register retention hold: %w", err)
		}
		return nil
	})
	if err != nil {
		return Hold{}, err
	}
	log.Printf("accesspolicy: registered scoped hold id=%s tenant=%s reference=%s basis_ref=%s owner=%s review_at=%d expires_at=%d", hold.ID, hold.TenantID, hold.ReferenceID, hold.BasisRef, hold.Owner, hold.ReviewAt, hold.ExpiresAt)
	return hold, nil
}

func (s *Service) Purge(ctx context.Context, request PurgeRequest) (PurgeReceipt, error) {
	if request.TenantID == "" || request.ReferenceID == "" || request.PolicyVersion < 1 || request.PurgeReason == "" || !sha256Pattern.MatchString(request.OriginalSHA256) {
		return PurgeReceipt{}, fmt.Errorf("purge request requires opaque reference, digest, policy version, and reason")
	}
	now := request.Now.UTC().Unix()
	if now <= 0 {
		return PurgeReceipt{}, fmt.Errorf("purge request requires current UTC time")
	}
	binding := purgeBinding{TenantID: request.TenantID, ReferenceID: request.ReferenceID, OriginalSHA256: request.OriginalSHA256, PolicyVersion: request.PolicyVersion, PurgeReason: request.PurgeReason}
	pendingID := purgePendingID(binding)
	receipt := PurgeReceipt{PendingID: pendingID}
	var pending pendingPurge
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		if err := verifySensitiveWrite(ctx, tx); err != nil {
			return err
		}
		existing, err := loadPendingPurge(ctx, tx, binding)
		if err != nil {
			return err
		}
		if existing != nil {
			pending = *existing
			receipt.TombstoneHash = pending.TombstoneHash
			receipt.Completed = pending.Completed
			return nil
		}
		if err := checkPurgeEligibility(ctx, tx, binding, now, true); err != nil {
			return err
		}
		if err := validatePurgeEvidence(request); err != nil {
			return err
		}
		pending = pendingPurge{
			purgeBinding:             binding,
			RequestedAt:              now,
			CheckpointComplete:       request.CheckpointComplete,
			WALTruncated:             request.WALTruncated,
			BackupExpiryEvidenceRef:  request.BackupExpiryEvidenceRef,
			SnapshotEvidenceRef:      request.SnapshotEvidenceRef,
			RestoreReplayRef:         request.RestoreReplayRef,
			ArtifactPurgeEvidenceRef: request.ArtifactPurgeEvidenceRef,
			TombstoneHash:            purgeTombstoneHash(binding, now),
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO pending_purge (id, tenant_id, reference_id, original_sha256, policy_version, purge_reason, requested_at, checkpoint_complete, wal_truncated, backup_expiry_evidence_ref, snapshot_evidence_ref, restore_replay_ref, artifact_purge_evidence_ref, completed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)`, pendingID, binding.TenantID, binding.ReferenceID, binding.OriginalSHA256, binding.PolicyVersion, binding.PurgeReason, pending.RequestedAt, pending.CheckpointComplete, pending.WALTruncated, pending.BackupExpiryEvidenceRef, pending.SnapshotEvidenceRef, pending.RestoreReplayRef, pending.ArtifactPurgeEvidenceRef)
		if err != nil {
			return fmt.Errorf("register pending purge: %w", err)
		}
		receipt.TombstoneHash = pending.TombstoneHash
		log.Printf("accesspolicy: pending purge registered id=%s tenant=%s reference=%s digest_prefix=%s", pendingID, binding.TenantID, binding.ReferenceID, binding.OriginalSHA256[:12])
		return nil
	})
	if err != nil || receipt.Completed {
		return receipt, err
	}
	err = s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		if err := verifySensitiveWrite(ctx, tx); err != nil {
			return err
		}
		current, err := loadPendingPurge(ctx, tx, binding)
		if err != nil {
			return err
		}
		if current == nil || current.TombstoneHash != pending.TombstoneHash || current.RequestedAt != pending.RequestedAt {
			return fmt.Errorf("pending purge changed before completion")
		}
		if current.Completed {
			receipt.Completed = true
			return nil
		}
		if err := checkPurgeEligibility(ctx, tx, binding, current.RequestedAt, false); err != nil {
			return err
		}
		if err := validatePurgeEvidence(PurgeRequest{
			CheckpointComplete:       current.CheckpointComplete,
			WALTruncated:             current.WALTruncated,
			BackupExpiryEvidenceRef:  current.BackupExpiryEvidenceRef,
			SnapshotEvidenceRef:      current.SnapshotEvidenceRef,
			RestoreReplayRef:         current.RestoreReplayRef,
			ArtifactPurgeEvidenceRef: current.ArtifactPurgeEvidenceRef,
		}); err != nil {
			return ErrPurgeEvidenceMissing
		}
		result, err := tx.ExecContext(ctx, `UPDATE retention_reference SET deleted_at = ? WHERE tenant_id = ? AND original_sha256 = ? AND deleted_at IS NULL`, current.RequestedAt, binding.TenantID, binding.OriginalSHA256)
		if err != nil {
			return fmt.Errorf("tombstone original and derived retention references: %w", err)
		}
		count, err := result.RowsAffected()
		if err != nil || count < 1 {
			return fmt.Errorf("purge references update affected an invalid row count")
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO purge_tombstone (tenant_id, original_sha256, policy_version, purge_reason, purged_at, tombstone_hash, pending_id) VALUES (?, ?, ?, ?, ?, ?, ?)`, binding.TenantID, binding.OriginalSHA256, binding.PolicyVersion, binding.PurgeReason, current.RequestedAt, current.TombstoneHash, pendingID); err != nil {
			return fmt.Errorf("write purge tombstone: %w", err)
		}
		result, err = tx.ExecContext(ctx, `UPDATE pending_purge SET completed_at = ? WHERE id = ? AND completed_at IS NULL`, current.RequestedAt, pendingID)
		if err != nil {
			return fmt.Errorf("complete pending purge: %w", err)
		}
		if count, err := result.RowsAffected(); err != nil || count != 1 {
			return fmt.Errorf("pending purge completion conflict")
		}
		log.Printf("accesspolicy: purge metadata completed id=%s tenant=%s reference=%s references=%d owner_evidence=%s physical_erasure_claimed=false", pendingID, binding.TenantID, binding.ReferenceID, count, current.ArtifactPurgeEvidenceRef)
		receipt.Completed = true
		return nil
	})
	if err != nil {
		log.Printf("accesspolicy: purge incomplete id=%s tenant=%s reference=%s error=%v", pendingID, binding.TenantID, binding.ReferenceID, err)
		return receipt, err
	}
	return receipt, nil
}

func loadPendingPurge(ctx context.Context, tx store.WriteTx, binding purgeBinding) (*pendingPurge, error) {
	var pending pendingPurge
	var requestedAt, completedAt sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT tenant_id, reference_id, original_sha256, policy_version, purge_reason, requested_at, checkpoint_complete, wal_truncated, backup_expiry_evidence_ref, snapshot_evidence_ref, restore_replay_ref, artifact_purge_evidence_ref, completed_at FROM pending_purge WHERE tenant_id = ? AND original_sha256 = ?`, binding.TenantID, binding.OriginalSHA256).Scan(&pending.TenantID, &pending.ReferenceID, &pending.OriginalSHA256, &pending.PolicyVersion, &pending.PurgeReason, &requestedAt, &pending.CheckpointComplete, &pending.WALTruncated, &pending.BackupExpiryEvidenceRef, &pending.SnapshotEvidenceRef, &pending.RestoreReplayRef, &pending.ArtifactPurgeEvidenceRef, &completedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read pending purge: %w", err)
	}
	if !requestedAt.Valid {
		return nil, fmt.Errorf("pending purge is missing immutable request time")
	}
	var storedBinding = pending.purgeBinding
	if storedBinding != binding {
		return nil, fmt.Errorf("pending purge request conflicts with immutable binding")
	}
	pending.purgeBinding = storedBinding
	pending.RequestedAt = requestedAt.Int64
	pending.TombstoneHash = purgeTombstoneHash(storedBinding, pending.RequestedAt)
	pending.Completed = completedAt.Valid
	if pending.Completed {
		var storedHash string
		if err := tx.QueryRowContext(ctx, `SELECT tombstone_hash FROM purge_tombstone WHERE pending_id = ?`, purgePendingID(binding)).Scan(&storedHash); err != nil {
			return nil, fmt.Errorf("read completed purge tombstone: %w", err)
		}
		if storedHash != pending.TombstoneHash {
			return nil, fmt.Errorf("completed purge tombstone does not match immutable binding")
		}
	}
	return &pending, nil
}

func checkPurgeEligibility(ctx context.Context, tx store.WriteTx, binding purgeBinding, now int64, requireRequestedBinding bool) error {
	var minimumUntil int64
	var mandatoryDeleteAt sql.NullInt64
	var deletedAt sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT minimum_retention_until, mandatory_delete_at, deleted_at FROM retention_reference WHERE tenant_id = ? AND reference_id = ? AND original_sha256 = ? AND policy_version = ?`, binding.TenantID, binding.ReferenceID, binding.OriginalSHA256, binding.PolicyVersion).Scan(&minimumUntil, &mandatoryDeleteAt, &deletedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("purge reference and policy binding not found")
	}
	if err != nil {
		return fmt.Errorf("read purge reference: %w", err)
	}
	if deletedAt.Valid {
		if requireRequestedBinding {
			return ErrRetentionPurged
		}
		return nil
	}
	if mandatoryDeleteAt.Valid {
		var conflictingHold string
		err := tx.QueryRowContext(ctx, `SELECT id FROM retention_hold WHERE tenant_id = ? AND reference_id = ? AND expires_at >= ? LIMIT 1`, binding.TenantID, binding.ReferenceID, mandatoryDeleteAt.Int64).Scan(&conflictingHold)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("read mandatory-deadline hold conflict: %w", err)
		}
		if err == nil || now >= mandatoryDeleteAt.Int64 || mandatoryDeleteAt.Int64 <= minimumUntil {
			log.Printf("accesspolicy: automatic purge stopped for authorized resolution tenant=%s reference=%s deadline=%d", binding.TenantID, binding.ReferenceID, mandatoryDeleteAt.Int64)
			return ErrRetentionConflict
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT reference_id, mandatory_delete_at FROM retention_reference WHERE tenant_id = ? AND original_sha256 = ? AND deleted_at IS NULL ORDER BY reference_id`, binding.TenantID, binding.OriginalSHA256)
	if err != nil {
		return fmt.Errorf("read original and derived retention references: %w", err)
	}
	type retentionDeadline struct {
		referenceID string
		deadline    sql.NullInt64
	}
	var deadlines []retentionDeadline
	for rows.Next() {
		var deadline retentionDeadline
		if err := rows.Scan(&deadline.referenceID, &deadline.deadline); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan retention reference: %w", err)
		}
		deadlines = append(deadlines, deadline)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close retention references: %w", err)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read retention references: %w", err)
	}
	for _, row := range deadlines {
		var activeHold string
		err := tx.QueryRowContext(ctx, `SELECT id FROM retention_hold WHERE tenant_id = ? AND reference_id = ? AND expires_at >= ? ORDER BY id LIMIT 1`, binding.TenantID, row.referenceID, now).Scan(&activeHold)
		if err == nil {
			return ErrRetentionHeld
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("read active retention holds: %w", err)
		}
		if row.deadline.Valid {
			var conflictingHold string
			err := tx.QueryRowContext(ctx, `SELECT id FROM retention_hold WHERE tenant_id = ? AND reference_id = ? AND expires_at >= ? LIMIT 1`, binding.TenantID, row.referenceID, row.deadline.Int64).Scan(&conflictingHold)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("read mandatory-deadline hold conflict: %w", err)
			}
			if err == nil || now >= row.deadline.Int64 {
				log.Printf("accesspolicy: automatic purge stopped for authorized resolution tenant=%s reference=%s deadline=%d", binding.TenantID, row.referenceID, row.deadline.Int64)
				return ErrRetentionConflict
			}
		}
	}
	var retainedReference string
	err = tx.QueryRowContext(ctx, `SELECT reference_id FROM retention_reference WHERE tenant_id = ? AND original_sha256 = ? AND deleted_at IS NULL AND minimum_retention_until >= ? ORDER BY reference_id LIMIT 1`, binding.TenantID, binding.OriginalSHA256, now).Scan(&retainedReference)
	if err == nil {
		return ErrRetentionNotDue
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read shared retention deadlines: %w", err)
	}
	return nil
}

func validatePurgeEvidence(request PurgeRequest) error {
	if !request.CheckpointComplete || !request.WALTruncated {
		return ErrPurgeEvidenceMissing
	}
	for _, reference := range []string{request.BackupExpiryEvidenceRef, request.SnapshotEvidenceRef, request.RestoreReplayRef, request.ArtifactPurgeEvidenceRef} {
		if strings.TrimSpace(reference) == "" || strings.ContainsAny(reference, "\x00\r\n") {
			return ErrPurgeEvidenceMissing
		}
	}
	return nil
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func purgePendingID(binding purgeBinding) string {
	identity := strings.Join([]string{binding.TenantID, binding.ReferenceID, binding.OriginalSHA256, strconv.FormatInt(binding.PolicyVersion, 10), binding.PurgeReason}, "\x00")
	digest := sha256.Sum256([]byte(identity))
	return "purge-" + hex.EncodeToString(digest[:])
}

func purgeTombstoneHash(binding purgeBinding, requestedAt int64) string {
	tombstone, _ := json.Marshal(struct {
		TenantID       string `json:"tenant_id"`
		OriginalSHA256 string `json:"original_sha256"`
		PolicyVersion  int64  `json:"policy_version"`
		PurgeReason    string `json:"purge_reason"`
		PurgedAt       int64  `json:"purged_at"`
	}{binding.TenantID, binding.OriginalSHA256, binding.PolicyVersion, binding.PurgeReason, requestedAt})
	digest := sha256.Sum256(tombstone)
	return hex.EncodeToString(digest[:])
}
