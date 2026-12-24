package operations

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/dahai80/factory-ai/internal/production"
	"github.com/dahai80/factory-ai/internal/store"
)

var ErrRedispatchForbidden = errors.New("operations redispatch is forbidden after dispatch_started")

// BeginDispatch conditionally moves exactly one caller from preflight_check to
// dispatch_started and marks no-redispatch. Only the winner may execute once;
// duplicate callers receive the current state without any transport retry.
func (s *Service) BeginDispatch(ctx context.Context, req DispatchRequest) (DispatchResult, error) {
	var result DispatchResult
	if req.ForceRedispatch {
		return result, ErrRedispatchForbidden
	}
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var op Operation
		if err := s.loadTx(ctx, tx, req.TenantID, req.OperationID, &op); err != nil {
			return err
		}
		if op.Channel != ChannelMachine {
			return ErrChannelMismatch
		}
		if op.State == StatePreflightCheck {
			// Capability gate applies to the transitioning caller only, so a
			// duplicate caller still receives the current state without it.
			if s.production == nil {
				return fmt.Errorf("%w: production capability service unavailable", production.ErrCapabilityUnverified)
			}
			if req.Executor == "" || req.ExecutorVersion == "" || req.Environment == "" {
				return fmt.Errorf("%w: dispatch requires executor, executor version and environment", ErrInvalidRequest)
			}
			if err := s.production.RequireCapability(ctx, production.Capability{
				TenantID: req.TenantID, Executor: req.Executor, ExecutorVersion: req.ExecutorVersion,
				Environment: req.Environment, Action: op.ActionKey,
			}); err != nil {
				return err
			}
			binding, err := latestBindingTx(ctx, tx, req.TenantID, req.OperationID)
			if err != nil {
				return err
			}
			if err := s.requireCompliancePass(ctx, complianceAction(op), binding); err != nil {
				return err
			}
		}
		binding, err := latestBindingTx(ctx, tx, req.TenantID, req.OperationID)
		if err != nil {
			return err
		}
		if binding.Verdict != VerdictPass || binding.ValidUntil < req.Now.UTC().Unix() || binding.LeaseID == "" {
			return fmt.Errorf("%w: dispatch binding verdict=%s lease=%q", ErrBindingRequired, binding.Verdict, binding.LeaseID)
		}
		now := req.Now.UTC().Unix()
		update, err := tx.ExecContext(ctx, "UPDATE operation SET state = ?, no_redispatch = 1, receipt_due_at = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state = ? AND no_redispatch = 0", StateDispatchStarted, now+ReceiptWaitSeconds, now, req.TenantID, req.OperationID, StatePreflightCheck)
		if err != nil {
			return err
		}
		n, _ := update.RowsAffected()
		if n == 1 {
			result.Winner = true
			result.State = StateDispatchStarted
		} else {
			var current Operation
			if err := s.loadTx(ctx, tx, req.TenantID, req.OperationID, &current); err != nil {
				return err
			}
			result.State = current.State
			if current.State != StateDispatchStarted {
				return fmt.Errorf("%w: dispatch from %s", ErrStateTransition, current.State)
			}
		}
		if err := appendEvent(ctx, tx, req.Now, "operation.dispatch_started", "operation", req.OperationID, map[string]any{"tenant_id": req.TenantID, "winner": result.Winner, "actor": req.Actor}); err != nil {
			return err
		}
		log.Printf("operations: dispatch tenant=%s operation=%s winner=%t actor=%s", req.TenantID, req.OperationID, result.Winner, req.Actor)
		return nil
	})
	return result, err
}

// MarkDispatchLost records crash, network loss, empty receipt, timeout, or
// lease loss after dispatch_started (or an unknown manual handoff outcome) as
// manual_verify. No blind resend and no channel switch happen here.
func (s *Service) MarkDispatchLost(ctx context.Context, req LostRequest) error {
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		now := req.Now.UTC().Unix()
		update, err := tx.ExecContext(ctx, "UPDATE operation SET state = ?, reconcile_due_at = COALESCE(reconcile_due_at, ?), updated_at = ? WHERE tenant_id = ? AND id = ? AND state IN (?, ?)", StateManualVerify, now+ReconcileWindowSeconds, now, req.TenantID, req.OperationID, StateDispatchStarted, StateManualHandoffInProgress)
		if err != nil {
			return err
		}
		if n, _ := update.RowsAffected(); n != 1 {
			var current Operation
			if err := s.loadTx(ctx, tx, req.TenantID, req.OperationID, &current); err != nil {
				return err
			}
			return fmt.Errorf("%w: lost marking from %s", ErrStateTransition, current.State)
		}
		if err := appendEvent(ctx, tx, req.Now, "operation.manual_verify", "operation", req.OperationID, map[string]any{"tenant_id": req.TenantID, "reason": req.Reason, "evidence_ref": req.EvidenceRef, "actor": req.Actor}); err != nil {
			return err
		}
		log.Printf("operations: dispatch lost tenant=%s operation=%s reason=%s", req.TenantID, req.OperationID, req.Reason)
		return nil
	})
}
