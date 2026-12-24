package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"time"
)

// RecordFX persists one quote. Sources: fresh (live provider), cache
// (policy-allowed reuse), operator (G1-confirmed snapshot with declared
// expiry).
func (l *Ledger) RecordFX(ctx context.Context, snap FXSnapshot) error {
	if snap.ID == "" || snap.TenantID == "" || snap.Base == "" || snap.Quote == "" || snap.RateMicros <= 0 {
		return fmt.Errorf("%w: fx id, tenant, pair and positive rate required", ErrInvalidInput)
	}
	switch snap.Source {
	case FXFresh, FXCache, FXOperator:
	default:
		return fmt.Errorf("%w: fx source %q", ErrInvalidInput, snap.Source)
	}
	provisional := 0
	if snap.Provisional {
		provisional = 1
	}
	_, err := l.st.DB().ExecContext(ctx, `INSERT INTO fx_snapshot (fx_snapshot_id, tenant_id, base_currency, quote_currency, rate_micros, source, provisional, quoted_at, expires_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (fx_snapshot_id) DO UPDATE SET rate_micros = excluded.rate_micros, quoted_at = excluded.quoted_at, expires_at = excluded.expires_at, provisional = excluded.provisional`,
		snap.ID, snap.TenantID, snap.Base, snap.Quote, snap.RateMicros, snap.Source, provisional, snap.QuotedAt, snap.ExpiresAt)
	if err != nil {
		return fmt.Errorf("ledger: fx record: %w", err)
	}
	log.Printf("ledger: fx recorded id=%s %s/%s rate=%d source=%s", snap.ID, snap.Base, snap.Quote, snap.RateMicros, snap.Source)
	return nil
}

// ResolveFX picks the freshest quote for the pair. Same-currency needs no
// quote. A fresh unexpired quote is used as-is; anything else must sit
// inside the policy-allowed cache window or the conversion leg blocks.
func (l *Ledger) ResolveFX(ctx context.Context, req FXRequest) (FXSnapshot, error) {
	var snap FXSnapshot
	if req.Base == "" || req.Quote == "" {
		return snap, fmt.Errorf("%w: fx pair required", ErrInvalidInput)
	}
	if req.Base == req.Quote {
		return FXSnapshot{Base: req.Base, Quote: req.Quote, RateMicros: 1000000}, nil
	}
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	var provisional int
	err := l.st.DB().QueryRowContext(ctx, `SELECT fx_snapshot_id, base_currency, quote_currency, rate_micros, source, provisional, quoted_at, expires_at
FROM fx_snapshot WHERE tenant_id = ? AND base_currency = ? AND quote_currency = ? AND quoted_at <= ?
ORDER BY quoted_at DESC LIMIT 1`, req.TenantID, req.Base, req.Quote, now.Unix()).
		Scan(&snap.ID, &snap.Base, &snap.Quote, &snap.RateMicros, &snap.Source, &provisional, &snap.QuotedAt, &snap.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return snap, ErrFXRequired
	}
	if err != nil {
		return snap, fmt.Errorf("ledger: fx resolve: %w", err)
	}
	snap.Provisional = provisional == 1
	if now.Unix() > snap.ExpiresAt && req.AllowCacheHours <= 0 {
		return snap, ErrFXRequired
	}
	age := now.Unix() - snap.QuotedAt
	if snap.Source == FXFresh && now.Unix() <= snap.ExpiresAt {
		return snap, nil
	}
	if age > int64(req.AllowCacheHours)*3600 {
		return snap, fmt.Errorf("%w: quote %s is %dh old, cache window %dh", ErrFXRequired, snap.ID, age/3600, req.AllowCacheHours)
	}
	snap.Provisional = true
	return snap, nil
}
