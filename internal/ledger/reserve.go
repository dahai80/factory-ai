package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

// Ledger is the commercial budget authority over the SQLite store.
type Ledger struct {
	st *store.Store
}

// New returns a ledger over st.
func New(st *store.Store) *Ledger { return &Ledger{st: st} }

// DB exposes the underlying store for read-side queries in other packages.
func (l *Ledger) DB() *sql.DB { return l.st.DB() }

// EnsurePool creates the pool row if missing; the limit of an existing pool
// is never silently changed by a reserve path.
func (l *Ledger) EnsurePool(ctx context.Context, ref PoolRef, now time.Time) error {
	if ref.Kind != PoolAcquisition && ref.Kind != PoolFulfillment {
		return fmt.Errorf("%w: pool kind %q", ErrInvalidInput, ref.Kind)
	}
	if ref.Asset == "" || ref.PeriodID == "" {
		return fmt.Errorf("%w: pool asset and period required", ErrInvalidInput)
	}
	ts := now
	if ts.IsZero() {
		ts = time.Now()
	}
	_, err := l.st.DB().ExecContext(ctx, "INSERT OR IGNORE INTO ledger_pool (tenant_id, kind, asset, period_id, limit_usd_minor, created_at) VALUES (?, ?, ?, ?, ?, ?)", "", ref.Kind, ref.Asset, ref.PeriodID, ref.LimitUSDMinor, ts.Unix())
	if err != nil {
		return fmt.Errorf("ledger: ensure pool: %w", err)
	}
	return nil
}

// Reserve books all legs or none. A pool whose available balance is negative
// trips new reservations; cost recording and payment facts stay accepted.
func (l *Ledger) Reserve(ctx context.Context, legs []ReservationLeg, req ReserveRequest) (Reservation, error) {
	var res Reservation
	if req.TenantID == "" || req.OperationID == "" {
		return res, fmt.Errorf("%w: tenant and operation required", ErrInvalidInput)
	}
	if req.Pool.Asset == "" || req.Pool.PeriodID == "" {
		return res, fmt.Errorf("%w: reservation pool required", ErrInvalidInput)
	}
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	var totalUSD, quota int64
	for _, leg := range legs {
		switch leg.UnitKind {
		case UnitUSD:
			if leg.ReservedUnits < 0 {
				return res, fmt.Errorf("%w: negative usd leg", ErrInvalidInput)
			}
			totalUSD += leg.ReservedUnits
		case UnitQuota:
			if leg.ReservedUnits < 0 {
				return res, fmt.Errorf("%w: negative quota leg", ErrInvalidInput)
			}
			quota += leg.ReservedUnits
		default:
			return res, fmt.Errorf("%w: unit kind %q", ErrInvalidInput, leg.UnitKind)
		}
	}
	resID := fmt.Sprintf("res-%d-%s", now.UnixNano(), req.OperationID)
	err := l.st.WriteTx(ctx, func(tx store.WriteTx) error {
		// Idempotent replay: one live reservation per operation.
		var existing string
		err := tx.QueryRowContext(ctx, "SELECT reservation_id FROM ledger_reservation WHERE tenant_id = ? AND operation_id = ?", req.TenantID, req.OperationID).Scan(&existing)
		if err == nil {
			res = Reservation{ID: existing, TenantID: req.TenantID, OperationID: req.OperationID, Pool: req.Pool}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		// Availability check: signed sum of pool-charged entries.
		var charged sql.NullInt64
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(SUM(amount_minor), 0) FROM ledger_entry WHERE tenant_id = ? AND pool_kind = ? AND pool_asset = ? AND pool_period = ?", req.TenantID, req.Pool.Kind, req.Pool.Asset, req.Pool.PeriodID).Scan(&charged); err != nil {
			return err
		}
		var limit int64
		err = tx.QueryRowContext(ctx, "SELECT limit_usd_minor FROM ledger_pool WHERE kind = ? AND asset = ? AND period_id = ?", req.Pool.Kind, req.Pool.Asset, req.Pool.PeriodID).Scan(&limit)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: pool %s/%s not provisioned", ErrInvalidInput, req.Pool.Asset, req.Pool.PeriodID)
		}
		if err != nil {
			return err
		}
		if limit-charged.Int64-totalUSD < 0 {
			return fmt.Errorf("%w: pool %s/%s available=%d requested=%d", ErrBudgetExhausted, req.Pool.Asset, req.Pool.PeriodID, limit-charged.Int64, totalUSD)
		}
		// One reservation row (usd leg + quota leg) and one pool-charged
		// reservation entry, in the same transaction: all legs or none.
		if _, err := tx.ExecContext(ctx, `INSERT INTO ledger_reservation (reservation_id, tenant_id, operation_id, pool_kind, pool_asset, pool_period, reserved_usd_minor, settled_usd_minor, released_usd_minor, quota_reserved, quota_consumed, orig_amount_minor, orig_currency, fx_snapshot_id, state, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, ?, 0, ?, ?, ?, 'reserved', ?, ?)`,
			resID, req.TenantID, req.OperationID, req.Pool.Kind, req.Pool.Asset, req.Pool.PeriodID, totalUSD, quota, legOrig(legs), legCurrency(legs), legFX(legs), now.Unix(), now.Unix()); err != nil {
			return fmt.Errorf("ledger: reservation insert: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO ledger_entry (tenant_id, entry_type, pool_kind, pool_asset, pool_period, reservation_id, amount_minor, asset, idempotency_key, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			req.TenantID, EntryReservation, req.Pool.Kind, req.Pool.Asset, req.Pool.PeriodID, resID, totalUSD, req.Pool.Asset, "reserve:"+req.TenantID+":"+req.OperationID, now.Unix()); err != nil {
			return fmt.Errorf("ledger: reservation entry: %w", err)
		}
		res = Reservation{ID: resID, TenantID: req.TenantID, OperationID: req.OperationID, Pool: req.Pool}
		log.Printf("ledger: reserved tenant=%s op=%s pool=%s/%s usd=%d quota=%d", req.TenantID, req.OperationID, req.Pool.Asset, req.Pool.PeriodID, totalUSD, quota)
		return nil
	})
	return res, err
}

func legOrig(legs []ReservationLeg) int64 {
	for _, l := range legs {
		if l.UnitKind == UnitUSD && l.OrigAmountMinor != 0 {
			return l.OrigAmountMinor
		}
	}
	return 0
}

func legCurrency(legs []ReservationLeg) string {
	for _, l := range legs {
		if l.UnitKind == UnitUSD && l.OrigCurrency != "" {
			return l.OrigCurrency
		}
	}
	return ""
}

func legFX(legs []ReservationLeg) string {
	for _, l := range legs {
		if l.UnitKind == UnitUSD && l.FxSnapshotID != "" {
			return l.FxSnapshotID
		}
	}
	return ""
}

// Available returns the pool's available balance: limit minus all signed
// charges. Negative means overspent; cost is never dropped.
func (l *Ledger) Available(ctx context.Context, tenantID string, ref PoolRef) (int64, error) {
	var charged sql.NullInt64
	var limit int64
	err := l.st.DB().QueryRowContext(ctx, `SELECT p.limit_usd_minor,
(SELECT COALESCE(SUM(amount_minor), 0) FROM ledger_entry e WHERE e.tenant_id = ? AND e.pool_kind = p.kind AND e.pool_asset = p.asset AND e.pool_period = p.period_id)
FROM ledger_pool p WHERE p.kind = ? AND p.asset = ? AND p.period_id = ?`, tenantID, ref.Kind, ref.Asset, ref.PeriodID).Scan(&limit, &charged)
	if err != nil {
		return 0, fmt.Errorf("ledger: availability %s/%s: %w", ref.Asset, ref.PeriodID, err)
	}
	return limit - charged.Int64, nil
}
