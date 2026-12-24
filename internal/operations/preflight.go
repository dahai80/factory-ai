package operations

import (
	"context"
	"fmt"
	"log"

	"github.com/dahai80/factory-ai/internal/store"
)

// PreflightCheck is read-only verification except for the binding record and
// the state advance it owns. It never uploads, saves drafts, mutates skills,
// or touches any external system.
func (s *Service) PreflightCheck(ctx context.Context, req PreflightRequest) (PreflightBinding, error) {
	var binding PreflightBinding
	if req.Verdict != VerdictPass && req.Verdict != VerdictBlock && req.Verdict != VerdictReview {
		return binding, fmt.Errorf("%w: verdict %q", ErrInvalidRequest, req.Verdict)
	}
	if req.Channel != ChannelMachine && req.Channel != ChannelManual {
		return binding, fmt.Errorf("%w: channel %q", ErrInvalidRequest, req.Channel)
	}
	if req.Verdict == VerdictPass && (req.Target == "" || req.PayloadHash == "") {
		return binding, fmt.Errorf("%w: passing preflight requires target and payload hash", ErrInvalidRequest)
	}
	if req.Verdict == VerdictPass && req.Channel == ChannelManual && req.OperatorSessionEvidence == "" {
		return binding, fmt.Errorf("%w: manual preflight requires operator self-session evidence", ErrInvalidRequest)
	}
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var op Operation
		if err := s.loadTx(ctx, tx, req.TenantID, req.OperationID, &op); err != nil {
			return err
		}
		if op.Channel != req.Channel {
			return ErrChannelMismatch
		}
		binding = PreflightBinding{
			TenantID: op.TenantID, OperationID: op.ID, Channel: req.Channel,
			Target: req.Target, PayloadHash: req.PayloadHash,
			ApprovalRef: op.ApprovalRef, ApprovalRowID: op.ApprovalRowID,
			PolicyVersion: req.PolicyVersion, RulesVersion: req.RulesVersion,
			ContractVersion: req.ContractVersion, ExpectedVersion: req.ExpectedVersion,
			Epoch: op.Epoch + 1, Verdict: req.Verdict,
			ValidUntil: req.ValidUntil.UTC().Unix(), LeaseID: req.LeaseID,
			RecordedAt: req.Now.UTC().Unix(),
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO preflight_binding (tenant_id, operation_id, channel, target, payload_hash, approval_ref, approval_rowid, policy_version, rules_version, contract_version, expected_version, epoch, verdict, valid_until, lease_id, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", binding.TenantID, binding.OperationID, binding.Channel, binding.Target, binding.PayloadHash, binding.ApprovalRef, binding.ApprovalRowID, binding.PolicyVersion, binding.RulesVersion, binding.ContractVersion, binding.ExpectedVersion, binding.Epoch, binding.Verdict, binding.ValidUntil, binding.LeaseID, binding.RecordedAt); err != nil {
			return fmt.Errorf("record preflight binding: %w", err)
		}
		now := req.Now.UTC().Unix()
		if req.Verdict == VerdictPass {
			if req.Channel == ChannelManual {
				update, err := tx.ExecContext(ctx, "UPDATE operation SET state = ?, epoch = ?, target = ?, payload_hash = ?, review_due_at = COALESCE(review_due_at, ?), updated_at = ? WHERE tenant_id = ? AND id = ? AND state IN (?, ?)", StateAwaitingManualSubmit, binding.Epoch, req.Target, req.PayloadHash, now+ReviewWindowSeconds, now, req.TenantID, req.OperationID, StateReserved, StatePreflightCheck)
				if err != nil {
					return err
				}
				if n, _ := update.RowsAffected(); n != 1 {
					return fmt.Errorf("%w: %s -> %s from %s", ErrStateTransition, StateReserved, StateAwaitingManualSubmit, op.State)
				}
			} else {
				update, err := tx.ExecContext(ctx, "UPDATE operation SET state = ?, epoch = ?, target = ?, payload_hash = ?, review_due_at = COALESCE(review_due_at, ?), updated_at = ? WHERE tenant_id = ? AND id = ? AND state IN (?, ?)", StatePreflightCheck, binding.Epoch, req.Target, req.PayloadHash, now+ReviewWindowSeconds, now, req.TenantID, req.OperationID, StateReserved, StatePreflightCheck)
				if err != nil {
					return err
				}
				if n, _ := update.RowsAffected(); n != 1 {
					return fmt.Errorf("%w: preflight pass from %s", ErrStateTransition, op.State)
				}
			}
		} else {
			update, err := tx.ExecContext(ctx, "UPDATE operation SET epoch = ?, target = ?, payload_hash = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state = ?", binding.Epoch, req.Target, req.PayloadHash, now, req.TenantID, req.OperationID, StateReserved)
			if err != nil {
				return err
			}
			if n, _ := update.RowsAffected(); n != 1 {
				return fmt.Errorf("%w: preflight rerun from %s", ErrStateTransition, op.State)
			}
		}
		if err := appendEvent(ctx, tx, req.Now, "operation.preflight", "operation", op.ID, map[string]any{"tenant_id": req.TenantID, "verdict": req.Verdict, "epoch": binding.Epoch, "channel": req.Channel, "actor": req.Actor, "operator_session_evidence": req.OperatorSessionEvidence}); err != nil {
			return err
		}
		log.Printf("operations: preflight tenant=%s operation=%s verdict=%s epoch=%d channel=%s", req.TenantID, req.OperationID, req.Verdict, binding.Epoch, req.Channel)
		return nil
	})
	return binding, err
}
