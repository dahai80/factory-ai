package commercial

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/store"
)

type mutationResult struct {
	kind string
	id   string
}

func validateMutation(m Mutation) error {
	if m.TenantID == "" || m.Actor == "" || m.IdempotencyKey == "" || m.Now.UTC().Unix() <= 0 {
		return ErrMutationRequired
	}
	return nil
}

func requestHash(request any) (string, error) {
	encoded, err := json.Marshal(request)
	if err != nil {
		return "", fmt.Errorf("encode commercial mutation: %w", err)
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

func loadMutation(ctx context.Context, tx store.WriteTx, m Mutation, request any) (*mutationResult, string, error) {
	if err := validateMutation(m); err != nil {
		return nil, "", err
	}
	hash, err := requestHash(request)
	if err != nil {
		return nil, "", err
	}
	var storedHash, kind, id string
	err = tx.QueryRowContext(ctx, "SELECT request_hash, result_kind, result_id FROM commercial_mutation WHERE tenant_id = ? AND idempotency_key = ?", m.TenantID, m.IdempotencyKey).Scan(&storedHash, &kind, &id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, hash, nil
	}
	if err != nil {
		return nil, "", fmt.Errorf("read commercial mutation: %w", err)
	}
	if storedHash != hash {
		return nil, "", ErrIdempotencyConflict
	}
	return &mutationResult{kind: kind, id: id}, hash, nil
}

func recordMutation(ctx context.Context, tx store.WriteTx, m Mutation, hash string, result mutationResult) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO commercial_mutation (tenant_id, idempotency_key, request_hash, result_kind, result_id, created_at) VALUES (?, ?, ?, ?, ?, ?)", m.TenantID, m.IdempotencyKey, hash, result.kind, result.id, m.Now.UTC().Unix())
	if err != nil {
		return fmt.Errorf("record commercial mutation: %w", err)
	}
	return nil
}

func appendCommercialEvent(ctx context.Context, tx store.WriteTx, m Mutation, kind, id string, version int64, eventType, operationID string) (string, error) {
	seq, err := events.New(nil).Append(storeEventTx{tx}, m.Now.UTC().Format(time.RFC3339), eventType, kind, id, map[string]any{"tenant_id": m.TenantID, "version": version, "evidence_ref": m.EvidenceRef, "actor": m.Actor})
	if err != nil {
		return "", err
	}
	var eventID string
	if err := tx.QueryRowContext(ctx, "SELECT id FROM events WHERE rowid = ?", seq).Scan(&eventID); err != nil {
		return "", fmt.Errorf("read commercial event id: %w", err)
	}
	var nullableOperation any
	if operationID != "" {
		nullableOperation = operationID
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO commercial_event (event_id, tenant_id, aggregate_kind, aggregate_id, aggregate_version, operation_id, event_type, occurred_at, evidence_ref, actor) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", eventID, m.TenantID, kind, id, version, nullableOperation, eventType, m.Now.UTC().Unix(), m.EvidenceRef, m.Actor); err != nil {
		return "", fmt.Errorf("record commercial aggregate event: %w", err)
	}
	return eventID, nil
}

type storeEventTx struct {
	store.WriteTx
}

func (tx storeEventTx) Exec(query string, args ...any) (sql.Result, error) {
	return tx.ExecContext(context.Background(), query, args...)
}

func (tx storeEventTx) Query(query string, args ...any) (*sql.Rows, error) {
	return tx.QueryContext(context.Background(), query, args...)
}

func (tx storeEventTx) QueryRow(query string, args ...any) *sql.Row {
	return tx.QueryRowContext(context.Background(), query, args...)
}

func (s *Service) CreateBid(ctx context.Context, req BidRequest) (Intent, error) {
	var result Intent
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		return s.CreateBidInTx(ctx, tx, req, &result)
	})
	return result, err
}

// CreateBidInTx creates or idempotently replays a bid intent inside a
// caller-owned write transaction.
func (s *Service) CreateBidInTx(ctx context.Context, tx store.WriteTx, req BidRequest, result *Intent) error {
	prior, hash, err := loadMutation(ctx, tx, req.Mutation, req)
	if err != nil {
		return err
	}
	if prior != nil {
		return s.loadIntentTx(ctx, tx, "bid", prior.id, result)
	}
	if req.ID == "" || req.OpportunityID == "" || req.AccountID == "" || req.Platform == "" {
		return ErrMutationRequired
	}
	var activeID string
	err = tx.QueryRowContext(ctx, "SELECT id FROM bid_intent WHERE tenant_id = ? AND opportunity_id = ? AND state NOT IN ('rejected', 'expired', 'lost', 'withdrawn', 'abandoned') LIMIT 1", req.TenantID, req.OpportunityID).Scan(&activeID)
	if err == nil {
		return ErrActiveIntent
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read active bid intent: %w", err)
	}
	var existingBids int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM bid_intent WHERE tenant_id = ? AND opportunity_id = ?", req.TenantID, req.OpportunityID).Scan(&existingBids); err != nil {
		return fmt.Errorf("read prior bid intents: %w", err)
	}
	if existingBids > 0 && req.PriorIntentID == "" {
		return ErrPriorIntentRequired
	}
	if req.PriorIntentID != "" {
		var latestID string
		if err := tx.QueryRowContext(ctx, "SELECT id FROM bid_intent WHERE tenant_id = ? AND opportunity_id = ? ORDER BY created_at DESC, rowid DESC LIMIT 1", req.TenantID, req.OpportunityID).Scan(&latestID); err != nil {
			return ErrPriorIntentRequired
		}
		if latestID != req.PriorIntentID {
			return ErrPriorIntentRequired
		}
		if err := requireNoLiveOperation(ctx, tx, req.TenantID, req.PriorIntentID); err != nil {
			return err
		}
		var state, opportunity string
		err := tx.QueryRowContext(ctx, "SELECT state, opportunity_id FROM bid_intent WHERE tenant_id = ? AND id = ?", req.TenantID, req.PriorIntentID).Scan(&state, &opportunity)
		if err != nil {
			return ErrPriorIntentRequired
		}
		if opportunity != req.OpportunityID || !bidTerminal[state] {
			return ErrPriorIntentRequired
		}
		if s.policies == nil {
			return fmt.Errorf("bid reopen policy verifier unavailable")
		}
		policy, err := s.policies.Authorize(ctx, req.ReopenPolicy, req.Now)
		if err != nil {
			return fmt.Errorf("authorize bid reopen: %w", err)
		}
		if policy.TenantID != req.TenantID || policy.Mode != "execute" || policy.Platform != req.Platform || policy.AccountID != req.AccountID || policy.Action != "bid" {
			return fmt.Errorf("bid reopen policy does not authorize exact platform action")
		}
	}
	eventID, err := appendCommercialEvent(ctx, tx, req.Mutation, "bid", req.ID, 0, "bid.created", "")
	if err != nil {
		return err
	}
	var priorID any
	if req.PriorIntentID != "" {
		priorID = req.PriorIntentID
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO bid_intent (id, tenant_id, opportunity_id, account_id, platform, prior_intent_id, state, aggregate_version, evidence_ref, actor, created_at, updated_at, last_event_id) VALUES (?, ?, ?, ?, ?, ?, 'approved', 0, ?, ?, ?, ?, ?)", req.ID, req.TenantID, req.OpportunityID, req.AccountID, req.Platform, priorID, req.EvidenceRef, req.Actor, req.Now.UTC().Unix(), req.Now.UTC().Unix(), eventID)
	if err != nil {
		return translateUnique(err, ErrActiveIntent)
	}
	if err := recordMutation(ctx, tx, req.Mutation, hash, mutationResult{kind: "bid", id: req.ID}); err != nil {
		return err
	}
	return s.loadIntentTx(ctx, tx, "bid", req.ID, result)
}

func (s *Service) CreateDelivery(ctx context.Context, req DeliveryRequest) (Intent, error) {
	var result Intent
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		return s.CreateDeliveryInTx(ctx, tx, req, &result)
	})
	return result, err
}

// CreateDeliveryInTx creates or idempotently replays a delivery intent inside a
// caller-owned write transaction.
func (s *Service) CreateDeliveryInTx(ctx context.Context, tx store.WriteTx, req DeliveryRequest, result *Intent) error {
	prior, hash, err := loadMutation(ctx, tx, req.Mutation, req)
	if err != nil {
		return err
	}
	if prior != nil {
		return s.loadIntentTx(ctx, tx, "delivery", prior.id, result)
	}
	if req.ID == "" || req.MilestoneID == "" || req.Round < 1 {
		return ErrMutationRequired
	}
	eventID, err := appendCommercialEvent(ctx, tx, req.Mutation, "delivery", req.ID, 0, "delivery.created", "")
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO delivery_intent (id, tenant_id, milestone_id, delivery_round, state, aggregate_version, evidence_ref, actor, created_at, updated_at, last_event_id) VALUES (?, ?, ?, ?, 'draft', 0, ?, ?, ?, ?, ?)", req.ID, req.TenantID, req.MilestoneID, req.Round, req.EvidenceRef, req.Actor, req.Now.UTC().Unix(), req.Now.UTC().Unix(), eventID)
	if err != nil {
		return translateUnique(err, ErrActiveIntent)
	}
	if err := recordMutation(ctx, tx, req.Mutation, hash, mutationResult{kind: "delivery", id: req.ID}); err != nil {
		return err
	}
	return s.loadIntentTx(ctx, tx, "delivery", req.ID, result)
}

func normalizeTarget(raw string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
		return "", fmt.Errorf("external action target must be an absolute URL without userinfo or fragment")
	}
	parsed.Scheme = strings.ToLower(parsed.Scheme)
	parsed.Host = strings.ToLower(parsed.Host)
	return parsed.String(), nil
}

func (s *Service) CreateExternalAction(ctx context.Context, req ExternalActionRequest) (Intent, error) {
	var result Intent
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		return s.CreateExternalActionInTx(ctx, tx, req, &result)
	})
	return result, err
}

// CreateExternalActionInTx creates or idempotently replays an external action
// intent inside a caller-owned write transaction.
func (s *Service) CreateExternalActionInTx(ctx context.Context, tx store.WriteTx, req ExternalActionRequest, result *Intent) error {
	target, err := normalizeTarget(req.TargetRef)
	if err != nil {
		return err
	}
	req.TargetRef = target
	prior, hash, err := loadMutation(ctx, tx, req.Mutation, req)
	if err != nil {
		return err
	}
	if prior != nil {
		return s.loadIntentTx(ctx, tx, "external", prior.id, result)
	}
	if req.ID == "" || req.ActionType == "" {
		return ErrMutationRequired
	}
	eventID, err := appendCommercialEvent(ctx, tx, req.Mutation, "external", req.ID, 0, "external.created", "")
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO external_action_intent (id, tenant_id, target_ref, action_type, state, aggregate_version, evidence_ref, actor, created_at, updated_at, last_event_id) VALUES (?, ?, ?, ?, 'approved', 0, ?, ?, ?, ?, ?)", req.ID, req.TenantID, req.TargetRef, req.ActionType, req.EvidenceRef, req.Actor, req.Now.UTC().Unix(), req.Now.UTC().Unix(), eventID)
	if err != nil {
		return translateUnique(err, ErrActiveIntent)
	}
	if err := recordMutation(ctx, tx, req.Mutation, hash, mutationResult{kind: "external", id: req.ID}); err != nil {
		return err
	}
	return s.loadIntentTx(ctx, tx, "external", req.ID, result)
}

func (s *Service) RegisterProduction(ctx context.Context, req ProductionRequest) (ProductionRegistration, error) {
	result := ProductionRegistration{}
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		prior, hash, err := loadMutation(ctx, tx, req.Mutation, req)
		if err != nil {
			return err
		}
		if prior != nil {
			return s.loadProductionTx(ctx, tx, req.TenantID, prior.id, &result)
		}
		if req.RunID == "" || req.MilestoneID == "" || req.ContractVersion < 1 || req.BuildVersion < 1 || len(req.InputHash) != 64 {
			return ErrMutationRequired
		}
		eventID, err := appendCommercialEvent(ctx, tx, req.Mutation, "production", req.RunID, 0, "production.registered", "")
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO production_run (run_id, tenant_id, milestone_id, contract_version, build_version, input_hash, evidence_ref, actor, created_at, last_event_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", req.RunID, req.TenantID, req.MilestoneID, req.ContractVersion, req.BuildVersion, req.InputHash, req.EvidenceRef, req.Actor, req.Now.UTC().Unix(), eventID)
		if err != nil {
			return translateUnique(err, ErrProductionExists)
		}
		if err := recordMutation(ctx, tx, req.Mutation, hash, mutationResult{kind: "production", id: req.RunID}); err != nil {
			return err
		}
		return s.loadProductionTx(ctx, tx, req.TenantID, req.RunID, &result)
	})
	return result, err
}

func (s *Service) loadProductionTx(ctx context.Context, tx store.WriteTx, tenantID, runID string, result *ProductionRegistration) error {
	return tx.QueryRowContext(ctx, "SELECT run_id, tenant_id, milestone_id, contract_version, build_version, input_hash FROM production_run WHERE tenant_id = ? AND run_id = ?", tenantID, runID).Scan(&result.RunID, &result.TenantID, &result.MilestoneID, &result.ContractVersion, &result.BuildVersion, &result.InputHash)
}

func translateUnique(err error, target error) error {
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "unique") {
		return fmt.Errorf("%w: %v", target, err)
	}
	return err
}
