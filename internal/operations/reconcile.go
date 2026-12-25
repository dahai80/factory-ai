package operations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"

	"github.com/dahai80/factory-ai/internal/store"
)

// Reconcile settles a manual_verify (or in-flight) operation exactly once.
// Success settles the reserved legs; confirmed_not_sent requires machine
// endpoint stop evidence and no contrary effect, and releases unused legs.
// Reattempt always requires a new approval and a new operation id.
func (s *Service) Reconcile(ctx context.Context, req ReconcileRequest) (ReconcileResult, error) {
	var result ReconcileResult
	if req.Outcome != OutcomeSucceeded && req.Outcome != OutcomeConfirmedNotSent {
		return result, fmt.Errorf("%w: outcome %q", ErrInvalidRequest, req.Outcome)
	}
	if req.EvidenceRef == "" {
		return result, fmt.Errorf("%w: reconcile requires evidence", ErrInvalidRequest)
	}
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		now := req.Now.UTC().Unix()
		switch req.Outcome {
		case OutcomeSucceeded:
			update, err := tx.ExecContext(ctx, "UPDATE operation SET state = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state IN (?, ?, ?, ?)", StateSucceeded, now, req.TenantID, req.OperationID, StateDispatchStarted, StateManualVerify, StateManualHandoffInProgress, StateAwaitingManualSubmit)
			if err != nil {
				return err
			}
			if n, _ := update.RowsAffected(); n == 1 {
				if err := releaseReservations(ctx, tx, req.TenantID, req.OperationID, "settled", now); err != nil {
					return err
				}
				result.Settled = true
				if err := appendEvent(ctx, tx, req.Now, "operation.succeeded", "operation", req.OperationID, map[string]any{"tenant_id": req.TenantID, "evidence_ref": req.EvidenceRef, "actor": req.Actor}); err != nil {
					return err
				}
				log.Printf("operations: succeeded tenant=%s operation=%s evidence=%s", req.TenantID, req.OperationID, req.EvidenceRef)
			} else {
				var current Operation
				if err := s.loadTx(ctx, tx, req.TenantID, req.OperationID, &current); err != nil {
					return err
				}
				if current.State != StateSucceeded {
					return fmt.Errorf("%w: succeed from %s", ErrStateTransition, current.State)
				}
			}
			result.State = StateSucceeded
		case OutcomeConfirmedNotSent:
			if !req.MachineStopEvidence {
				return ErrMachineStopEvidenceRequired
			}
			var op Operation
			if err := s.loadTx(ctx, tx, req.TenantID, req.OperationID, &op); err != nil {
				return err
			}
			if op.State != StateManualVerify {
				return fmt.Errorf("%w: confirm not sent from %s", ErrStateTransition, op.State)
			}
			var contrary int
			if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM operation_preview WHERE tenant_id = ? AND operation_id = ? AND kind IN (?, ?)", req.TenantID, req.OperationID, PreviewCopied, PreviewOpened).Scan(&contrary); err != nil {
				return err
			}
			if contrary > 0 {
				return ErrAbandonContraryEvidence
			}
			update, err := tx.ExecContext(ctx, "UPDATE operation SET state = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state = ?", StateConfirmedNotSent, now, req.TenantID, req.OperationID, StateManualVerify)
			if err != nil {
				return err
			}
			if n, _ := update.RowsAffected(); n != 1 {
				return fmt.Errorf("%w: confirm not sent race", ErrStateTransition)
			}
			if err := releaseReservations(ctx, tx, req.TenantID, req.OperationID, "released", now); err != nil {
				return err
			}
			result.State = StateConfirmedNotSent
			if err := appendEvent(ctx, tx, req.Now, "operation.confirmed_not_sent", "operation", req.OperationID, map[string]any{"tenant_id": req.TenantID, "evidence_ref": req.EvidenceRef, "actor": req.Actor}); err != nil {
				return err
			}
			log.Printf("operations: confirmed not sent tenant=%s operation=%s evidence=%s", req.TenantID, req.OperationID, req.EvidenceRef)
		}
		return nil
	})
	return result, err
}

// ExpireReviews enforces the persisted deadlines: receipt overdue and
// reconcile overdue become manual_verify; review overdue raises an unread
// escalation. Expiry never infers a terminal remote outcome.
func (s *Service) ExpireReviews(ctx context.Context, req ExpireRequest) ([]Escalation, error) {
	var escalations []Escalation
	now := req.Now.UTC().Unix()
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		type expiredReview struct {
			operationID string
			tenantID    string
			kind        string
			transition  bool
		}
		var expired []expiredReview
		rows, err := tx.QueryContext(ctx, "SELECT tenant_id, id, 'receipt_overdue', 1 FROM operation WHERE state = ? AND receipt_due_at IS NOT NULL AND receipt_due_at < ? UNION ALL SELECT tenant_id, id, 'reconcile_overdue', 1 FROM operation WHERE state = ? AND reconcile_due_at IS NOT NULL AND reconcile_due_at < ? UNION ALL SELECT tenant_id, id, 'reconcile_overdue', 0 FROM operation WHERE state = ? AND reconcile_due_at IS NOT NULL AND reconcile_due_at < ? UNION ALL SELECT tenant_id, id, 'review_overdue', 0 FROM operation WHERE state IN (?, ?) AND review_due_at IS NOT NULL AND review_due_at < ?", StateDispatchStarted, now, StateManualHandoffInProgress, now, StateManualVerify, now, StatePreflightCheck, StateAwaitingManualSubmit, now)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var e expiredReview
			var transition int
			if err := rows.Scan(&e.tenantID, &e.operationID, &e.kind, &transition); err != nil {
				return err
			}
			e.transition = transition == 1
			expired = append(expired, e)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		for _, e := range expired {
			if e.transition {
				update, err := tx.ExecContext(ctx, "UPDATE operation SET state = ?, reconcile_due_at = COALESCE(reconcile_due_at, ?), updated_at = ? WHERE tenant_id = ? AND id = ? AND state IN (?, ?)", StateManualVerify, now+ReconcileWindowSeconds, now, e.tenantID, e.operationID, StateDispatchStarted, StateManualHandoffInProgress)
				if err != nil {
					return err
				}
				if n, _ := update.RowsAffected(); n == 1 {
					if err := appendEvent(ctx, tx, req.Now, "operation.manual_verify", "operation", e.operationID, map[string]any{"tenant_id": e.tenantID, "reason": e.kind}); err != nil {
						return err
					}
				}
			}
			escID := e.tenantID + ":" + e.operationID + ":" + e.kind
			var acknowledged int
			err := tx.QueryRowContext(ctx, "SELECT acknowledged FROM operation_escalation WHERE escalation_id = ?", escID).Scan(&acknowledged)
			switch {
			case errors.Is(err, sql.ErrNoRows):
				if _, err := tx.ExecContext(ctx, "INSERT INTO operation_escalation (escalation_id, tenant_id, operation_id, kind, acknowledged, created_at) VALUES (?, ?, ?, ?, 0, ?)", escID, e.tenantID, e.operationID, e.kind, now); err != nil {
					return fmt.Errorf("insert escalation: %w", err)
				}
				escalations = append(escalations, Escalation{EscalationID: escID, TenantID: e.tenantID, OperationID: e.operationID, Kind: e.kind, CreatedAt: now})
			case err != nil:
				return err
			case acknowledged == 0:
				escalations = append(escalations, Escalation{EscalationID: escID, TenantID: e.tenantID, OperationID: e.operationID, Kind: e.kind, CreatedAt: now})
			}
		}
		if len(escalations) > 0 {
			log.Printf("operations: expired reviews count=%d now=%d", len(escalations), now)
		}
		return nil
	})
	return escalations, err
}
