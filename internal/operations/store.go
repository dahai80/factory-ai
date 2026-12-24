package operations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/commercial"
	"github.com/dahai80/factory-ai/internal/compliance"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/production"
	"github.com/dahai80/factory-ai/internal/store"
)

type Service struct {
	st         *store.Store
	commercial *commercial.Service
	production *production.Service
	guard      compliance.Guard
}

func New(st *store.Store, comm *commercial.Service, prod *production.Service, guard compliance.Guard) *Service {
	return &Service{st: st, commercial: comm, production: prod, guard: guard}
}

// requireCompliancePass verifies the latest outbound-compliance pass still
// covers the presented payload (contract 05: any byte replaced after the
// pass invalidates it). Nil guard or checker error fails closed.
func (s *Service) requireCompliancePass(ctx context.Context, actionKey string, binding PreflightBinding) error {
	if s.guard == nil {
		return fmt.Errorf("%w: compliance guard not configured", ErrComplianceRequired)
	}
	if err := s.guard.LatestPass(ctx, binding.TenantID, actionKey, binding.Target, binding.PayloadHash, binding.PolicyVersion, binding.RulesVersion, time.Now()); err != nil {
		return fmt.Errorf("%w: %v", ErrComplianceRequired, err)
	}
	return nil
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

func appendEvent(ctx context.Context, tx store.WriteTx, now time.Time, eventType, entity, entityID string, payload map[string]any) error {
	_, err := events.New(nil).Append(storeEventTx{tx}, now.UTC().Format(time.RFC3339), eventType, entity, entityID, payload)
	return err
}

func intentKindOf(req ReserveRequest) (string, error) {
	count := 0
	kind := ""
	if req.Bid != nil {
		count++
		kind = "bid"
	}
	if req.Delivery != nil {
		count++
		kind = "delivery"
	}
	if req.External != nil {
		count++
		kind = "external"
	}
	if count != 1 {
		return "", fmt.Errorf("%w: exactly one intent request is required", ErrInvalidRequest)
	}
	return kind, nil
}

// Reserve creates or idempotently reuses the business intent, consumes one
// human approval, creates the operation placeholder, and reserves all asset
// legs atomically. Channel is immutable once written.
func (s *Service) Reserve(ctx context.Context, req ReserveRequest) (Operation, error) {
	var op Operation
	kind, err := intentKindOf(req)
	if err != nil {
		return op, err
	}
	if req.OperationID == "" || req.Action == "" {
		return op, fmt.Errorf("%w: operation id and action are required", ErrInvalidRequest)
	}
	if req.Channel != ChannelMachine && req.Channel != ChannelManual {
		return op, fmt.Errorf("%w: channel must be machine or manual", ErrInvalidRequest)
	}
	if req.Mutation.EvidenceRef == "" {
		return op, commercial.ErrEvidenceRequired
	}
	err = s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		// Idempotent replay: an existing operation with this id returns its
		// stored state without consuming anything again.
		var replayID string
		err := tx.QueryRowContext(ctx, "SELECT id FROM operation WHERE tenant_id = ? AND id = ?", req.TenantID, req.OperationID).Scan(&replayID)
		if err == nil {
			log.Printf("operations: reserve replay tenant=%s operation=%s", req.TenantID, req.OperationID)
			return s.loadTx(ctx, tx, req.TenantID, req.OperationID, &op)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("probe operation replay: %w", err)
		}
		intent, err := loadOrCreateIntent(ctx, tx, s.commercial, kind, req)
		if err != nil {
			return err
		}
		if err := consumeApproval(ctx, tx, req); err != nil {
			return err
		}
		var effectHolder string
		err = tx.QueryRowContext(ctx, "SELECT id FROM operation WHERE tenant_id = ? AND action_key = ? AND state NOT IN ('aborted_preflight', 'confirmed_not_sent') LIMIT 1", req.TenantID, kind+":"+intent.ID+":"+req.Action).Scan(&effectHolder)
		if err == nil {
			return ErrEffectKeyTaken
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check effect key: %w", err)
		}
		opReq := commercial.OperationRequest{Mutation: req.Mutation, ID: req.OperationID, Kind: kind, IntentID: intent.ID, Action: req.Action}
		if err := commercial.CreateOperationInTx(ctx, tx, opReq); err != nil {
			return err
		}
		now := req.Mutation.Now.UTC().Unix()
		update, err := tx.ExecContext(ctx, "UPDATE operation SET channel = ?, action = ?, approval_ref = ?, approval_rowid = ?, owner = ?, target = ?, payload_hash = ?, review_due_at = COALESCE(review_due_at, ?), updated_at = ? WHERE tenant_id = ? AND id = ?", req.Channel, req.Action, req.ApprovalRef(), req.ApprovalRowID, req.Owner, req.Target, req.PayloadHash, now+ReviewWindowSeconds, now, req.TenantID, req.OperationID)
		if err != nil {
			if isUniqueErr(err) {
				return ErrApprovalConsumed
			}
			return fmt.Errorf("extend operation row: %w", err)
		}
		if n, _ := update.RowsAffected(); n != 1 {
			return ErrNotFound
		}
		if err := reserveLegs(ctx, tx, req, now); err != nil {
			return err
		}
		log.Printf("operations: reserved tenant=%s operation=%s intent=%s/%s channel=%s action=%s legs=%d", req.TenantID, req.OperationID, kind, intent.ID, req.Channel, req.Action, len(req.Legs))
		return s.loadTx(ctx, tx, req.TenantID, req.OperationID, &op)
	})
	return op, err
}

func (r ReserveRequest) ApprovalRef() string {
	return "approval-" + strconv.FormatInt(r.ApprovalRowID, 10)
}

// loadOrCreateIntent reuses an existing intent id for this tenant or creates
// it through the commercial service inside the caller's transaction. A reused
// intent keeps its state; terminal checks stay owned by the operation
// placeholder path.
func loadOrCreateIntent(ctx context.Context, tx store.WriteTx, comm *commercial.Service, kind string, req ReserveRequest) (commercial.Intent, error) {
	var intentID string
	switch kind {
	case "bid":
		intentID = req.Bid.ID
	case "delivery":
		intentID = req.Delivery.ID
	case "external":
		intentID = req.External.ID
	}
	if intentID == "" {
		return commercial.Intent{}, commercial.ErrMutationRequired
	}
	var state string
	err := tx.QueryRowContext(ctx, "SELECT state FROM "+intentTable(kind)+" WHERE tenant_id = ? AND id = ?", req.TenantID, intentID).Scan(&state)
	if err == nil {
		return commercial.Intent{Kind: kind, ID: intentID, TenantID: req.TenantID, State: state}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return commercial.Intent{}, fmt.Errorf("probe intent: %w", err)
	}
	var intent commercial.Intent
	switch kind {
	case "bid":
		err = comm.CreateBidInTx(ctx, tx, *req.Bid, &intent)
	case "delivery":
		err = comm.CreateDeliveryInTx(ctx, tx, *req.Delivery, &intent)
	case "external":
		err = comm.CreateExternalActionInTx(ctx, tx, *req.External, &intent)
	}
	return intent, err
}

func intentTable(kind string) string {
	switch kind {
	case "bid":
		return "bid_intent"
	case "delivery":
		return "delivery_intent"
	default:
		return "external_action_intent"
	}
}

func consumeApproval(ctx context.Context, tx store.WriteTx, req ReserveRequest) error {
	if req.ApprovalRowID == 0 {
		return ErrApprovalRequired
	}
	var status, subjectHash string
	err := tx.QueryRowContext(ctx, "SELECT status, subject_hash FROM approvals WHERE rowid = ?", req.ApprovalRowID).Scan(&status, &subjectHash)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrApprovalRequired
	}
	if err != nil {
		return fmt.Errorf("read approval: %w", err)
	}
	if status != "approved" {
		return ErrApprovalRequired
	}
	if req.ApprovalSubjectHash == "" {
		return fmt.Errorf("%w: approval subject hash is required", ErrApprovalRequired)
	}
	if req.ApprovalSubjectHash != "" && subjectHash != req.ApprovalSubjectHash {
		return ErrApprovalRequired
	}
	var existingID string
	err = tx.QueryRowContext(ctx, "SELECT id FROM operation WHERE tenant_id = ? AND approval_rowid = ? AND id <> ?", req.TenantID, req.ApprovalRowID, req.OperationID).Scan(&existingID)
	if err == nil {
		return ErrApprovalConsumed
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("check approval consumption: %w", err)
	}
	return nil
}

func reserveLegs(ctx context.Context, tx store.WriteTx, req ReserveRequest, now int64) error {
	if len(req.Legs) == 0 {
		return nil
	}
	var existing int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM operation_reservation WHERE tenant_id = ? AND operation_id = ?", req.TenantID, req.OperationID).Scan(&existing); err != nil {
		return fmt.Errorf("read existing reservations: %w", err)
	}
	if existing == len(req.Legs) {
		return nil
	}
	if existing != 0 {
		return fmt.Errorf("%w: operation has %d of %d reservation legs", ErrInvalidRequest, existing, len(req.Legs))
	}
	for i, leg := range req.Legs {
		if leg.LegKind != LegCurrency && leg.LegKind != LegQuota && leg.LegKind != LegToken {
			return fmt.Errorf("%w: leg kind %q", ErrInvalidRequest, leg.LegKind)
		}
		if leg.Asset == "" || leg.Units < 0 {
			return fmt.Errorf("%w: leg asset/units", ErrInvalidRequest)
		}
		rid := req.Mutation.IdempotencyKey + "/leg/" + strconv.Itoa(i)
		var origAmount, usdMinor sql.NullInt64
		if leg.LegKind == LegCurrency {
			if leg.OrigAmountMinor == 0 || leg.OrigCurrency == "" {
				return fmt.Errorf("%w: currency leg requires amount and currency", ErrInvalidRequest)
			}
			origAmount = sql.NullInt64{Int64: leg.OrigAmountMinor, Valid: true}
			usdMinor = sql.NullInt64{Int64: leg.ReservedUSDMinor, Valid: true}
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO operation_reservation (reservation_id, tenant_id, operation_id, leg_kind, asset, reserved_units, orig_amount_minor, orig_currency, reserved_usd_minor, fx_snapshot_id, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'reserved', ?, ?)", rid, req.TenantID, req.OperationID, leg.LegKind, leg.Asset, leg.Units, origAmount, leg.OrigCurrency, usdMinor, leg.FXSnapshotID, now, now); err != nil {
			return fmt.Errorf("insert reservation leg: %w", err)
		}
	}
	return nil
}

func isUniqueErr(err error) bool {
	return err != nil && containsFold(err.Error(), "unique")
}

func containsFold(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if equalFold(s[i:i+len(sub)], sub) {
			return true
		}
	}
	return false
}

func equalFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if 'A' <= ca && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if 'A' <= cb && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func (s *Service) loadTx(ctx context.Context, tx store.WriteTx, tenantID, operationID string, op *Operation) error {
	var bidID, deliveryID, externalID sql.NullString
	var reviewDue, receiptDue, reconcileDue sql.NullInt64
	var noRedispatch int
	err := tx.QueryRowContext(ctx, "SELECT id, tenant_id, bid_id, delivery_id, external_id, action_key, action, state, channel, owner, target, payload_hash, approval_ref, approval_rowid, epoch, no_redispatch, review_due_at, receipt_due_at, reconcile_due_at, created_at, updated_at FROM operation WHERE tenant_id = ? AND id = ?", tenantID, operationID).Scan(&op.ID, &op.TenantID, &bidID, &deliveryID, &externalID, &op.ActionKey, &op.Action, &op.State, &op.Channel, &op.Owner, &op.Target, &op.PayloadHash, &op.ApprovalRef, &op.ApprovalRowID, &op.Epoch, &noRedispatch, &reviewDue, &receiptDue, &reconcileDue, &op.CreatedAt, &op.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("load operation: %w", err)
	}
	switch {
	case bidID.Valid:
		op.Kind = "bid"
		op.IntentID = bidID.String
	case deliveryID.Valid:
		op.Kind = "delivery"
		op.IntentID = deliveryID.String
	case externalID.Valid:
		op.Kind = "external"
		op.IntentID = externalID.String
	}
	op.NoRedispatch = noRedispatch != 0
	op.ReviewDueAt = reviewDue.Int64
	op.ReceiptDueAt = receiptDue.Int64
	op.ReconcileDueAt = reconcileDue.Int64
	return nil
}

func (s *Service) Get(ctx context.Context, tenantID, operationID string) (Operation, error) {
	var op Operation
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		return s.loadTx(ctx, tx, tenantID, operationID, &op)
	})
	return op, err
}

func releaseReservations(ctx context.Context, tx store.WriteTx, tenantID, operationID, status string, now int64) error {
	_, err := tx.ExecContext(ctx, "UPDATE operation_reservation SET status = ?, updated_at = ? WHERE tenant_id = ? AND operation_id = ? AND status = 'reserved'", status, now, tenantID, operationID)
	return err
}

func latestBindingTx(ctx context.Context, tx store.WriteTx, tenantID, operationID string) (PreflightBinding, error) {
	var b PreflightBinding
	err := tx.QueryRowContext(ctx, "SELECT tenant_id, operation_id, channel, target, payload_hash, approval_ref, approval_rowid, policy_version, rules_version, contract_version, expected_version, epoch, verdict, valid_until, lease_id, recorded_at FROM preflight_binding WHERE tenant_id = ? AND operation_id = ? ORDER BY epoch DESC LIMIT 1", tenantID, operationID).Scan(&b.TenantID, &b.OperationID, &b.Channel, &b.Target, &b.PayloadHash, &b.ApprovalRef, &b.ApprovalRowID, &b.PolicyVersion, &b.RulesVersion, &b.ContractVersion, &b.ExpectedVersion, &b.Epoch, &b.Verdict, &b.ValidUntil, &b.LeaseID, &b.RecordedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrBindingRequired
	}
	return b, err
}

// complianceAction returns the plain policy action the operation was reserved
// under. Legacy rows (before migration 0020) derive it from the intent-keyed
// action_key ("kind:intent-id:action").
func complianceAction(op Operation) string {
	if op.Action != "" {
		return op.Action
	}
	parts := strings.SplitN(op.ActionKey, ":", 3)
	if len(parts) == 3 {
		return parts[2]
	}
	return op.ActionKey
}
