package commercial

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"

	"github.com/dahai80/factory-ai/internal/store"
)

var bidTerminal = map[string]bool{"rejected": true, "expired": true, "lost": true, "withdrawn": true, "abandoned": true}

var bidTransitions = map[string]map[string]bool{
	"approved":  {"submitted": true, "rejected": true, "expired": true, "lost": true, "withdrawn": true, "abandoned": true},
	"submitted": {"awarded": true, "rejected": true, "expired": true, "lost": true, "withdrawn": true, "abandoned": true},
}

var deliveryTransitions = map[string]map[string]bool{
	"draft":              {"awaiting_delivery": true, "rejected": true, "withdrawn": true},
	"awaiting_delivery":  {"artifact_uploaded": true, "rejected": true, "withdrawn": true},
	"artifact_uploaded":  {"pending_acceptance": true, "change_review": true, "rejected": true, "withdrawn": true},
	"pending_acceptance": {"client_accepted": true, "change_review": true, "rejected": true, "withdrawn": true},
	"change_review":      {"rejected": true, "withdrawn": true},
}

var externalTransitions = map[string]map[string]bool{
	"approved": {"completed": true, "abandoned": true},
}

func intentTable(kind string) (string, error) {
	switch kind {
	case "bid":
		return "bid_intent", nil
	case "delivery":
		return "delivery_intent", nil
	case "external":
		return "external_action_intent", nil
	default:
		return "", fmt.Errorf("unknown commercial aggregate kind %q", kind)
	}
}

func (s *Service) Transition(ctx context.Context, req TransitionRequest) (Intent, error) {
	var result Intent
	table, err := intentTable(req.Kind)
	if err != nil {
		return result, err
	}
	err = s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		prior, hash, err := loadMutation(ctx, tx, req.Mutation, req)
		if err != nil {
			return err
		}
		if prior != nil {
			return s.loadIntentTx(ctx, tx, req.Kind, prior.id, &result)
		}
		var current Intent
		var frozenAt sql.NullInt64
		if err := tx.QueryRowContext(ctx, "SELECT state, aggregate_version, frozen_at FROM "+table+" WHERE tenant_id = ? AND id = ?", req.TenantID, req.ID).Scan(&current.State, &current.Version, &frozenAt); err != nil {
			return fmt.Errorf("load commercial aggregate: %w", err)
		}
		if frozenAt.Valid {
			return ErrFrozen
		}
		if current.Version != req.ExpectedVersion {
			return ErrVersionConflict
		}
		if req.Kind == "delivery" && current.State == "client_accepted" {
			return ErrAcceptedImmutable
		}
		if req.EvidenceRef == "" && (req.State == "rejected" || req.State == "abandoned" || req.State == "client_accepted") {
			return ErrEvidenceRequired
		}
		if !allowedTransition(req.Kind, current.State, req.State) {
			return ErrInvalidTransition
		}
		if req.State == "abandoned" || req.State == "rejected" || req.State == "withdrawn" {
			if err := requireNoLiveOperation(ctx, tx, req.TenantID, req.ID); err != nil {
				return err
			}
		}
		nextVersion := current.Version + 1
		eventID, err := appendCommercialEvent(ctx, tx, req.Mutation, req.Kind, req.ID, nextVersion, req.Kind+"."+req.State, "")
		if err != nil {
			return err
		}
		update, err := tx.ExecContext(ctx, "UPDATE "+table+" SET state = ?, aggregate_version = ?, evidence_ref = ?, actor = ?, updated_at = ?, last_event_id = ? WHERE tenant_id = ? AND id = ? AND aggregate_version = ?", req.State, nextVersion, req.EvidenceRef, req.Actor, req.Now.UTC().Unix(), eventID, req.TenantID, req.ID, req.ExpectedVersion)
		if err != nil {
			return err
		}
		if err := requireOneRow(update); err != nil {
			return ErrVersionConflict
		}
		if err := recordMutation(ctx, tx, req.Mutation, hash, mutationResult{kind: req.Kind, id: req.ID}); err != nil {
			return err
		}
		if err := s.loadIntentTx(ctx, tx, req.Kind, req.ID, &result); err != nil {
			return err
		}
		log.Printf("commercial: transition kind=%s id=%s version=%d state=%s", req.Kind, req.ID, nextVersion, req.State)
		return nil
	})
	return result, err
}

func allowedTransition(kind, current, next string) bool {
	if current == next {
		return false
	}
	var transitions map[string]map[string]bool
	switch kind {
	case "bid":
		transitions = bidTransitions
	case "delivery":
		transitions = deliveryTransitions
	case "external":
		transitions = externalTransitions
	}
	return transitions[current][next]
}

func (s *Service) Freeze(ctx context.Context, req FreezeRequest) (Intent, error) {
	var result Intent
	table, err := intentTable(req.Kind)
	if err != nil {
		return result, err
	}
	if req.EvidenceRef == "" || req.Reason == "" {
		return result, ErrEvidenceRequired
	}
	err = s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		prior, hash, err := loadMutation(ctx, tx, req.Mutation, req)
		if err != nil {
			return err
		}
		if prior != nil {
			return s.loadIntentTx(ctx, tx, req.Kind, prior.id, &result)
		}
		var state string
		var version int64
		if err := tx.QueryRowContext(ctx, "SELECT state, aggregate_version FROM "+table+" WHERE tenant_id = ? AND id = ?", req.TenantID, req.ID).Scan(&state, &version); err != nil {
			return err
		}
		if version != req.ExpectedVersion {
			return ErrVersionConflict
		}
		if req.Kind == "delivery" && state == "client_accepted" {
			return ErrAcceptedImmutable
		}
		nextVersion := version + 1
		eventID, err := appendCommercialEvent(ctx, tx, req.Mutation, req.Kind, req.ID, nextVersion, req.Kind+".frozen", "")
		if err != nil {
			return err
		}
		update, err := tx.ExecContext(ctx, "UPDATE "+table+" SET aggregate_version = ?, frozen_at = ?, freeze_reason = ?, actor = ?, evidence_ref = ?, updated_at = ?, last_event_id = ? WHERE tenant_id = ? AND id = ? AND aggregate_version = ? AND frozen_at IS NULL", nextVersion, req.Now.UTC().Unix(), req.Reason, req.Actor, req.EvidenceRef, req.Now.UTC().Unix(), eventID, req.TenantID, req.ID, req.ExpectedVersion)
		if err != nil {
			return err
		}
		if err := requireOneRow(update); err != nil {
			return ErrVersionConflict
		}
		if err := recordMutation(ctx, tx, req.Mutation, hash, mutationResult{kind: req.Kind, id: req.ID}); err != nil {
			return err
		}
		return s.loadIntentTx(ctx, tx, req.Kind, req.ID, &result)
	})
	return result, err
}

func (s *Service) createOperationPlaceholder(ctx context.Context, req operationRequest) error {
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		return CreateOperationInTx(ctx, tx, req)
	})
}

// CreateOperationInTx creates or idempotently replays the operation placeholder
// inside a caller-owned write transaction.
func CreateOperationInTx(ctx context.Context, tx store.WriteTx, req operationRequest) error {
	if req.EvidenceRef == "" {
		return ErrEvidenceRequired
	}
	table, err := intentTable(req.Kind)
	if err != nil {
		return err
	}
	prior, hash, err := loadMutation(ctx, tx, req.Mutation, req)
	if err != nil {
		return err
	}
	if prior != nil {
		if prior.kind != "operation" || prior.id != req.ID {
			return ErrIdempotencyConflict
		}
		return nil
	}
	var state string
	if err := tx.QueryRowContext(ctx, "SELECT state FROM "+table+" WHERE tenant_id = ? AND id = ?", req.TenantID, req.IntentID).Scan(&state); err != nil {
		return err
	}
	if req.Kind == "delivery" && state == "client_accepted" {
		return ErrAcceptedImmutable
	}
	eventID, err := appendCommercialEvent(ctx, tx, req.Mutation, "operation", req.ID, 0, "operation.reserved", req.ID)
	if err != nil {
		return err
	}
	actionKey := req.Kind + ":" + req.IntentID + ":" + req.Action
	var bidID, deliveryID, externalID any
	switch req.Kind {
	case "bid":
		bidID = req.IntentID
	case "delivery":
		deliveryID = req.IntentID
	case "external":
		externalID = req.IntentID
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO operation (id, tenant_id, bid_id, delivery_id, external_id, action_key, state, evidence_ref, actor, created_at, updated_at, last_event_id) VALUES (?, ?, ?, ?, ?, ?, 'reserved', ?, ?, ?, ?, ?)", req.ID, req.TenantID, bidID, deliveryID, externalID, actionKey, req.EvidenceRef, req.Actor, req.Now.UTC().Unix(), req.Now.UTC().Unix(), eventID)
	if err != nil {
		return translateUnique(err, ErrPendingOperation)
	}
	return recordMutation(ctx, tx, req.Mutation, hash, mutationResult{kind: "operation", id: req.ID})
}

func requireNoLiveOperation(ctx context.Context, tx store.WriteTx, tenantID, intentID string) error {
	var id string
	err := tx.QueryRowContext(ctx, "SELECT id FROM operation WHERE tenant_id = ? AND coalesce(bid_id, delivery_id, external_id) = ? AND state NOT IN ('aborted_preflight', 'confirmed_not_sent', 'succeeded') LIMIT 1", tenantID, intentID).Scan(&id)
	if err == nil {
		return ErrPendingOperation
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	return nil
}

func requireOneRow(result sql.Result) error {
	count, err := result.RowsAffected()
	if err != nil || count != 1 {
		return fmt.Errorf("commercial update affected %d rows, error=%v", count, err)
	}
	return nil
}

func (s *Service) loadIntentTx(ctx context.Context, tx store.WriteTx, kind, id string, result *Intent) error {
	table, err := intentTable(kind)
	if err != nil {
		return err
	}
	result.Kind = kind
	var frozenAt sql.NullInt64
	var priorID sql.NullString
	switch kind {
	case "bid":
		err = tx.QueryRowContext(ctx, "SELECT id, tenant_id, opportunity_id, account_id, state, aggregate_version, frozen_at, prior_intent_id FROM "+table+" WHERE id = ?", id).Scan(&result.ID, &result.TenantID, &result.OpportunityID, &result.AccountID, &result.State, &result.Version, &frozenAt, &priorID)
	case "delivery":
		err = tx.QueryRowContext(ctx, "SELECT id, tenant_id, milestone_id, delivery_round, state, aggregate_version, frozen_at FROM "+table+" WHERE id = ?", id).Scan(&result.ID, &result.TenantID, &result.MilestoneID, &result.Round, &result.State, &result.Version, &frozenAt)
	case "external":
		err = tx.QueryRowContext(ctx, "SELECT id, tenant_id, target_ref, action_type, state, aggregate_version, frozen_at FROM "+table+" WHERE id = ?", id).Scan(&result.ID, &result.TenantID, &result.TargetRef, &result.ActionType, &result.State, &result.Version, &frozenAt)
	}
	if err != nil {
		return fmt.Errorf("load commercial intent: %w", err)
	}
	result.Frozen = frozenAt.Valid
	result.PriorIntentID = priorID.String
	return nil
}
