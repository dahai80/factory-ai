package ownership

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

// RecordStep journals one cutover precondition as completed. Idempotent per
// (tenant, resource, step).
func (s *Service) RecordStep(ctx context.Context, req CutoverRequest, step string) error {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	valid := false
	for _, want := range RequiredSteps {
		if want == step {
			valid = true
			break
		}
	}
	if !valid {
		return fmt.Errorf("%w: unknown step %q", ErrInvalidRequest, step)
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var cur Resource
		if err := s.getTx(ctx, tx, req.TenantID, req.Type, req.Key, &cur); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO ownership_cutover_step (tenant_id, resource_type, resource_key, step, completed_at) VALUES (?, ?, ?, ?, ?)", req.TenantID, req.Type, req.Key, step, now.Unix()); err != nil {
			return fmt.Errorf("ownership: record step: %w", err)
		}
		log.Printf("ownership: cutover step tenant=%s %s/%s step=%s actor-ok", req.TenantID, req.Type, req.Key, step)
		return nil
	})
}

// CompleteCutover requires every journaled precondition, then revokes the
// old generation: status unowned, floor raised past the old epoch, and the
// legacy publisher permanently disqualified on this resource. The new
// generation is issued afterwards through Issue with PublisherFactoryAI.
func (s *Service) CompleteCutover(ctx context.Context, req CutoverRequest) (Resource, error) {
	var res Resource
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var cur Resource
		if err := s.getTx(ctx, tx, req.TenantID, req.Type, req.Key, &cur); err != nil {
			return err
		}
		if cur.Status == StatusQuarantined {
			return fmt.Errorf("%w: quarantined resource requires operator reset before cutover", ErrStatusDenied)
		}
		for _, step := range RequiredSteps {
			var done int
			err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM ownership_cutover_step WHERE tenant_id = ? AND resource_type = ? AND resource_key = ? AND step = ?", req.TenantID, req.Type, req.Key, step).Scan(&done)
			if err != nil {
				return err
			}
			if done == 0 {
				return fmt.Errorf("%w: step %s missing", ErrCutoverIncomplete, step)
			}
		}
		if _, err := tx.ExecContext(ctx, "UPDATE ownership_resource SET status = ?, owner = '', lease_until = 0, updated_at = ? WHERE tenant_id = ? AND resource_type = ? AND resource_key = ?", StatusUnowned, now.Unix(), req.TenantID, req.Type, req.Key); err != nil {
			return err
		}
		if err := s.raiseFloor(ctx, tx, req.TenantID, req.Type, req.Key, cur.Epoch, true, now); err != nil {
			return err
		}
		res = cur
		res.Status = StatusUnowned
		res.Owner = ""
		res.LeaseUntil = 0
		log.Printf("ownership: cutover completed tenant=%s %s/%s old epoch=%d legacy disqualified", req.TenantID, req.Type, req.Key, cur.Epoch)
		return nil
	})
	return res, err
}

// CompareShadow is the read-only reconciliation step: the candidate snapshot
// must match the database exactly. It mutates nothing and records nothing.
func (s *Service) CompareShadow(ctx context.Context, req CutoverRequest, snap Snapshot) error {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	var cur Resource
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		return s.getTx(ctx, tx, req.TenantID, req.Type, req.Key, &cur)
	})
	if err != nil {
		return err
	}
	if cur.Type != snap.Type || cur.Key != snap.Key || cur.Owner != snap.Owner ||
		cur.Publisher != snap.Publisher || cur.Status != snap.Status ||
		cur.Epoch != snap.Epoch || cur.LeaseUntil != snap.LeaseUntil {
		return fmt.Errorf("%w: shadow snapshot differs from database (read-only compare)", ErrDeclarationMismatch)
	}
	return nil
}

// Rollback stops the new endpoint on exactly one resource: status unowned,
// floor raised past the new endpoint's epoch so it cannot re-acquire, and
// the legacy publisher stays disqualified (contract: no global rollback, no
// snapshot replay; shared mailboxes and budgets keep their single owner).
// Restoring service happens through an explicit new Issue.
func (s *Service) Rollback(ctx context.Context, req RollbackRequest) error {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	if req.Epoch <= 0 {
		return fmt.Errorf("%w: rollback requires the failed endpoint epoch", ErrInvalidRequest)
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var cur Resource
		if err := s.getTx(ctx, tx, req.TenantID, req.Type, req.Key, &cur); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE ownership_resource SET status = ?, owner = '', lease_until = 0, updated_at = ? WHERE tenant_id = ? AND resource_type = ? AND resource_key = ?", StatusUnowned, now.Unix(), req.TenantID, req.Type, req.Key); err != nil {
			return err
		}
		// Floor covers both the old generation and the failed new endpoint
		// epoch; neither can come back with the same epoch.
		cover := req.Epoch
		if cur.Epoch > cover {
			cover = cur.Epoch
		}
		if err := s.raiseFloor(ctx, tx, req.TenantID, req.Type, req.Key, cover, true, now); err != nil {
			return err
		}
		log.Printf("ownership: rollback tenant=%s %s/%s actor=%s reason=%s new endpoint epoch=%d", req.TenantID, req.Type, req.Key, req.Actor, req.Reason, req.Epoch)
		return nil
	})
}
