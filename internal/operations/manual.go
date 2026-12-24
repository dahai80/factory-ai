package operations

import (
	"context"
	"fmt"
	"log"

	"github.com/dahai80/factory-ai/internal/store"
)

// RecordPreview stores a viewed/copied/opened fact while the operation stays
// awaiting_manual_submit. Previews are never machine sends and never start a
// machine receipt timer.
func (s *Service) RecordPreview(ctx context.Context, req PreviewRequest) error {
	if req.Kind != PreviewViewed && req.Kind != PreviewCopied && req.Kind != PreviewOpened {
		return fmt.Errorf("%w: preview kind %q", ErrInvalidRequest, req.Kind)
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var op Operation
		if err := s.loadTx(ctx, tx, req.TenantID, req.OperationID, &op); err != nil {
			return err
		}
		if op.State != StateAwaitingManualSubmit {
			return fmt.Errorf("%w: preview from %s", ErrStateTransition, op.State)
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO operation_preview (tenant_id, operation_id, kind, recorded_at) VALUES (?, ?, ?, ?)", req.TenantID, req.OperationID, req.Kind, req.Now.UTC().Unix()); err != nil {
			return fmt.Errorf("record preview: %w", err)
		}
		return appendEvent(ctx, tx, req.Now, "operation.preview", "operation", req.OperationID, map[string]any{"tenant_id": req.TenantID, "kind": req.Kind})
	})
}

// AbandonPreview aborts a preflight-stage operation only on the operator's
// explicit not-operated confirmation and with no contrary evidence.
func (s *Service) AbandonPreview(ctx context.Context, req AbandonRequest) error {
	if !req.ConfirmNotOperated {
		return ErrAbandonNotConfirmed
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var op Operation
		if err := s.loadTx(ctx, tx, req.TenantID, req.OperationID, &op); err != nil {
			return err
		}
		if op.State != StateAwaitingManualSubmit && op.State != StateReserved && op.State != StatePreflightCheck {
			return fmt.Errorf("%w: abandon from %s", ErrStateTransition, op.State)
		}
		var contrary int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM operation_preview WHERE tenant_id = ? AND operation_id = ? AND kind IN (?, ?)", req.TenantID, req.OperationID, PreviewCopied, PreviewOpened).Scan(&contrary); err != nil {
			return err
		}
		if contrary > 0 {
			return ErrAbandonContraryEvidence
		}
		now := req.Now.UTC().Unix()
		update, err := tx.ExecContext(ctx, "UPDATE operation SET state = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state IN (?, ?, ?)", StateAbortedPreflight, now, req.TenantID, req.OperationID, StateAwaitingManualSubmit, StateReserved, StatePreflightCheck)
		if err != nil {
			return err
		}
		if n, _ := update.RowsAffected(); n != 1 {
			return fmt.Errorf("%w: abandon from %s", ErrStateTransition, op.State)
		}
		if err := releaseReservations(ctx, tx, req.TenantID, req.OperationID, "released", now); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, req.Now, "operation.aborted", "operation", req.OperationID, map[string]any{"tenant_id": req.TenantID, "actor": req.Actor}); err != nil {
			return err
		}
		log.Printf("operations: abandoned preflight tenant=%s operation=%s actor=%s", req.TenantID, req.OperationID, req.Actor)
		return nil
	})
}

// BeginManualHandoff reruns the final checks and conditionally enters
// manual_handoff_in_progress. A double click yields exactly one winner; the
// handoff never grants machine send rights.
func (s *Service) BeginManualHandoff(ctx context.Context, req HandoffRequest) (HandoffResult, error) {
	var result HandoffResult
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var op Operation
		if err := s.loadTx(ctx, tx, req.TenantID, req.OperationID, &op); err != nil {
			return err
		}
		if op.Channel != ChannelManual {
			return ErrChannelMismatch
		}
		if req.OperatorSessionEvidence == "" {
			return fmt.Errorf("%w: manual handoff requires operator self-session evidence", ErrInvalidRequest)
		}
		binding, err := latestBindingTx(ctx, tx, req.TenantID, req.OperationID)
		if err != nil {
			return err
		}
		if err := s.requireCompliancePass(ctx, complianceAction(op), binding); err != nil {
			return err
		}
		if binding.Verdict != VerdictPass || binding.ValidUntil < req.Now.UTC().Unix() {
			return fmt.Errorf("%w: handoff binding verdict=%s valid_until=%d", ErrBindingRequired, binding.Verdict, binding.ValidUntil)
		}
		now := req.Now.UTC().Unix()
		update, err := tx.ExecContext(ctx, "UPDATE operation SET state = ?, reconcile_due_at = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state = ?", StateManualHandoffInProgress, now+ReconcileWindowSeconds, now, req.TenantID, req.OperationID, StateAwaitingManualSubmit)
		if err != nil {
			return err
		}
		n, _ := update.RowsAffected()
		if n == 1 {
			result.Winner = true
			result.State = StateManualHandoffInProgress
		} else {
			var current Operation
			if err := s.loadTx(ctx, tx, req.TenantID, req.OperationID, &current); err != nil {
				return err
			}
			result.State = current.State
			if current.State != StateManualHandoffInProgress {
				return fmt.Errorf("%w: handoff from %s", ErrStateTransition, current.State)
			}
		}
		if err := appendEvent(ctx, tx, req.Now, "operation.manual_handoff", "operation", req.OperationID, map[string]any{"tenant_id": req.TenantID, "winner": result.Winner, "actor": req.Actor, "operator_session_evidence": req.OperatorSessionEvidence}); err != nil {
			return err
		}
		log.Printf("operations: manual handoff tenant=%s operation=%s winner=%t actor=%s", req.TenantID, req.OperationID, result.Winner, req.Actor)
		return nil
	})
	return result, err
}
