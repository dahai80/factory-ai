package ledger

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

// Settle closes a reservation against actual spend at the locked rate: the
// frozen balance transfers to settlement on the original pool, the
// confirmed-unused balance releases at close, and the excess splits into
// fx_adjustment (declared signed FX difference) and overrun_debit (real
// overspend). The replay check runs inside the write transaction so
// concurrent settles with one key produce exactly one charge; a replay
// returns the first receipt.
func (l *Ledger) Settle(ctx context.Context, s Settlement) (SettlementReceipt, error) {
	var receipt SettlementReceipt
	if s.TenantID == "" || s.ReservationID == "" || s.IdempotencyKey == "" {
		return receipt, fmt.Errorf("%w: tenant, reservation and idempotency key required", ErrInvalidInput)
	}
	if s.ActualUSDMinor < 0 {
		return receipt, fmt.Errorf("%w: negative settlement amounts", ErrInvalidInput)
	}
	now := s.Now
	if now.IsZero() {
		now = time.Now()
	}
	err := l.st.WriteTx(ctx, func(tx store.WriteTx) error {
		// Replay: return the persisted receipt of the first settlement.
		var meta sql.NullString
		err := tx.QueryRowContext(ctx, "SELECT meta_json FROM ledger_entry WHERE tenant_id = ? AND idempotency_key = ? AND entry_type = ?", s.TenantID, s.IdempotencyKey, EntrySettlement).Scan(&meta)
		if err == nil {
			if err := json.Unmarshal([]byte(meta.String), &receipt); err != nil {
				return fmt.Errorf("ledger: corrupt settlement receipt: %w", err)
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var poolKind, poolAsset, poolPeriod, state, fxID string
		var reserved, settled, released, quotaReserved, quotaConsumed int64
		err = tx.QueryRowContext(ctx, `SELECT pool_kind, pool_asset, pool_period, state, reserved_usd_minor, settled_usd_minor, released_usd_minor, quota_reserved, quota_consumed, fx_snapshot_id FROM ledger_reservation WHERE tenant_id = ? AND reservation_id = ?`,
			s.TenantID, s.ReservationID).Scan(&poolKind, &poolAsset, &poolPeriod, &state, &reserved, &settled, &released, &quotaReserved, &quotaConsumed, &fxID)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: reservation %s", ErrInvalidInput, s.ReservationID)
		}
		if err != nil {
			return err
		}
		if state == "settled" || state == "released" {
			return fmt.Errorf("%w: reservation %s already %s", ErrInvalidInput, s.ReservationID, state)
		}
		frozen := reserved - settled - released
		if frozen < 0 {
			frozen = 0
		}
		settleAmount := frozen
		if s.ActualUSDMinor < settleAmount {
			settleAmount = s.ActualUSDMinor
		}
		unused := frozen - settleAmount
		overrun := s.ActualUSDMinor - frozen - s.FxDeltaMinor
		if overrun < 0 {
			overrun = 0
		}
		receipt = SettlementReceipt{OriginalPoolCharge: settleAmount, ReleasedUnused: unused, OverrunDebit: overrun, FxAdjustment: -s.FxDeltaMinor, QuotaConsumed: s.QuotaConsumed, ReservationID: s.ReservationID}
		raw, err := json.Marshal(receipt)
		if err != nil {
			return err
		}
		insEntry := func(entryType string, amount int64, pool bool, key, metaJSON string) error {
			k, a, p := "", "", ""
			if pool {
				k, a, p = poolKind, poolAsset, poolPeriod
			}
			_, err := tx.ExecContext(ctx, `INSERT INTO ledger_entry (tenant_id, entry_type, pool_kind, pool_asset, pool_period, reservation_id, amount_minor, asset, fx_snapshot_id, idempotency_key, meta_json, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				s.TenantID, entryType, k, a, p, s.ReservationID, amount, poolAsset, fxID, key, metaJSON, now.Unix())
			return err
		}
		// Main settlement entry carries the receipt for replay.
		if err := insEntry(EntrySettlement, settleAmount, true, s.IdempotencyKey, string(raw)); err != nil {
			return fmt.Errorf("ledger: settlement entry: %w", err)
		}
		if err := insEntry(EntryRelease, -settleAmount, true, s.IdempotencyKey+":release", ""); err != nil {
			return fmt.Errorf("ledger: settlement release entry: %w", err)
		}
		// Confirmed-unused balance releases back to the pool at close.
		if unused > 0 {
			if err := insEntry(EntryRelease, -unused, true, s.IdempotencyKey+":unused", ""); err != nil {
				return fmt.Errorf("ledger: unused release entry: %w", err)
			}
		}
		if overrun > 0 {
			if err := insEntry(EntryOverrun, overrun, true, s.IdempotencyKey+":overrun", ""); err != nil {
				return fmt.Errorf("ledger: overrun entry: %w", err)
			}
		}
		if s.FxDeltaMinor != 0 {
			if err := insEntry(EntryFX, -s.FxDeltaMinor, false, s.IdempotencyKey+":fx", ""); err != nil {
				return fmt.Errorf("ledger: fx entry: %w", err)
			}
		}
		if s.QuotaConsumed > 0 {
			if err := insEntry(EntryQuota, s.QuotaConsumed, false, s.IdempotencyKey+":quota", ""); err != nil {
				return fmt.Errorf("ledger: quota entry: %w", err)
			}
		}
		newSettled := settled + settleAmount
		newReleased := released + unused
		newQuota := quotaConsumed + s.QuotaConsumed
		if _, err := tx.ExecContext(ctx, "UPDATE ledger_reservation SET settled_usd_minor = ?, released_usd_minor = ?, quota_consumed = ?, state = 'settled', updated_at = ? WHERE tenant_id = ? AND reservation_id = ?",
			newSettled, newReleased, newQuota, now.Unix(), s.TenantID, s.ReservationID); err != nil {
			return err
		}
		log.Printf("ledger: settled tenant=%s res=%s actual=%d frozen=%d unused=%d overrun=%d fx=%d quota=%d", s.TenantID, s.ReservationID, s.ActualUSDMinor, frozen, unused, overrun, s.FxDeltaMinor, s.QuotaConsumed)
		return nil
	})
	if err != nil {
		return SettlementReceipt{}, err
	}
	return receipt, nil
}

// Release returns a confirmed-never-executed reservation's frozen budget to
// its pool. No FX entries. Consumed quota never releases: once every unit
// is settled or consumed there is nothing to release and the request is
// denied (a lost bid does not resurrect its spent quota).
func (l *Ledger) Release(ctx context.Context, r ReleaseRequest) error {
	if r.TenantID == "" || r.ReservationID == "" || r.IdempotencyKey == "" {
		return fmt.Errorf("%w: tenant, reservation and idempotency key required", ErrInvalidInput)
	}
	now := r.Now
	if now.IsZero() {
		now = time.Now()
	}
	return l.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var poolKind, poolAsset, poolPeriod, state string
		var reserved, settled, released, quotaReserved, quotaConsumed int64
		err := tx.QueryRowContext(ctx, `SELECT pool_kind, pool_asset, pool_period, state, reserved_usd_minor, settled_usd_minor, released_usd_minor, quota_reserved, quota_consumed FROM ledger_reservation WHERE tenant_id = ? AND reservation_id = ?`,
			r.TenantID, r.ReservationID).Scan(&poolKind, &poolAsset, &poolPeriod, &state, &reserved, &settled, &released, &quotaReserved, &quotaConsumed)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: reservation %s", ErrInvalidInput, r.ReservationID)
		}
		if err != nil {
			return err
		}
		if state == "released" {
			return nil
		}
		frozen := reserved - settled - released
		quotaFrozen := quotaReserved - quotaConsumed
		if frozen <= 0 && quotaFrozen <= 0 {
			return fmt.Errorf("%w: reservation %s has no frozen units to release", ErrInvalidInput, r.ReservationID)
		}
		_ = quotaFrozen
		var dup string
		err = tx.QueryRowContext(ctx, "SELECT reservation_id FROM ledger_entry WHERE tenant_id = ? AND idempotency_key = ? AND entry_type = ?", r.TenantID, r.IdempotencyKey, EntryRelease).Scan(&dup)
		if err == nil {
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO ledger_entry (tenant_id, entry_type, pool_kind, pool_asset, pool_period, reservation_id, amount_minor, asset, idempotency_key, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			r.TenantID, EntryRelease, poolKind, poolAsset, poolPeriod, r.ReservationID, -frozen, poolAsset, r.IdempotencyKey, now.Unix()); err != nil {
			return fmt.Errorf("ledger: release entry: %w", err)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE ledger_reservation SET released_usd_minor = released_usd_minor + ?, state = 'released', updated_at = ? WHERE tenant_id = ? AND reservation_id = ?",
			frozen, now.Unix(), r.TenantID, r.ReservationID); err != nil {
			return err
		}
		log.Printf("ledger: released tenant=%s res=%s usd=%d quota_frozen=%d", r.TenantID, r.ReservationID, frozen, quotaFrozen)
		return nil
	})
}
