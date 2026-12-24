package ledger

import (
	"context"
	"fmt"
	"log"
	"time"
)

// RecordExternalFact appends a payment fact. Idempotent per (tenant,
// idempotency key): duplicates book nothing; a different key appends without
// overwriting. Payment facts never reject on budget state.
func (l *Ledger) RecordExternalFact(ctx context.Context, f ExternalFact) error {
	if f.TenantID == "" || f.IdempotencyKey == "" || !validEntryType(f.EntryType) {
		return fmt.Errorf("%w: tenant, idempotency key and a payment fact type required", ErrInvalidInput)
	}
	now := f.Now
	if now.IsZero() {
		now = time.Now()
	}
	res, err := l.DB().ExecContext(ctx, `INSERT INTO ledger_entry (tenant_id, entry_type, amount_minor, asset, idempotency_key, created_at)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`, f.TenantID, f.EntryType, f.AmountMinor, f.Asset, f.IdempotencyKey, now.Unix())
	if err != nil {
		return fmt.Errorf("ledger: external fact: %w", err)
	}
	// Key collision with a different entry type must fail visible: an
	// append-only payment fact silently dropped is the worst failure mode.
	if n, _ := res.RowsAffected(); n == 0 {
		var existingType string
		if err := l.DB().QueryRowContext(ctx, "SELECT entry_type FROM ledger_entry WHERE tenant_id = ? AND idempotency_key = ?", f.TenantID, f.IdempotencyKey).Scan(&existingType); err != nil {
			return fmt.Errorf("ledger: external fact replay lookup: %w", err)
		}
		if existingType != f.EntryType {
			return fmt.Errorf("%w: idempotency key %q already used by entry type %s", ErrInvalidInput, f.IdempotencyKey, existingType)
		}
	}
	log.Printf("ledger: external fact tenant=%s type=%s amount=%d key=%s", f.TenantID, f.EntryType, f.AmountMinor, f.IdempotencyKey)
	return nil
}
