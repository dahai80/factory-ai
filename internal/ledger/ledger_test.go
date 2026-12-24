package ledger

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

func newFixture(t *testing.T) (*Ledger, *store.Store) {
	t.Helper()
	st, err := store.Open(t.TempDir() + "/ledger.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	return New(st), st
}

func pool(svc *Ledger, period string, limit int64) PoolRef {
	return PoolRef{Kind: PoolAcquisition, Asset: "freelancer:acc-1", PeriodID: period, LimitUSDMinor: limit}
}

// Contract 02 acceptance example: reserve EUR 10.00 -> 1100 USD cents + 1
// quota; next-period settle actual 1150 -> original reservation zero, original
// period charged 1100, fx adjustment -50, quota consumed once, and the new
// period's availability is NOT increased by either outcome.
func TestContractExampleSettlement(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	if err := svc.EnsurePool(ctx, pool(svc, "m:2026-12", 100000), now); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Reserve(ctx, []ReservationLeg{
		{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 1100, OrigAmountMinor: 1000, OrigCurrency: "EUR", FxSnapshotID: "fx-1"},
		{Asset: "freelancer:acc-1", UnitKind: UnitQuota, ReservedUnits: 1},
	}, ReserveRequest{TenantID: "t1", OperationID: "op-1", Pool: pool(svc, "m:2026-12", 100000), Now: now})
	if err != nil {
		t.Fatal(err)
	}
	// Next period settle: actual 1150 USD cents, fx delta -50 (loss), quota consumed.
	rec, err := svc.Settle(ctx, Settlement{
		TenantID: "t1", ReservationID: res.ID, ActualUSDMinor: 1150, FxDeltaMinor: 50,
		QuotaConsumed: 1, IdempotencyKey: "settle/op-1", Now: now.Add(48 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec.OriginalPoolCharge != 1100 || rec.OverrunDebit != 0 || rec.FxAdjustment != -50 {
		t.Fatalf("receipt %+v", rec)
	}
	// Entries: settlement 1100 + fx_adjustment -50 + quota_consume 1.
	for _, want := range []struct {
		typ    string
		amount int64
	}{{"settlement", 1100}, {"fx_adjustment", -50}, {"quota_consume", 1}} {
		var n int
		if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM ledger_entry WHERE tenant_id = ? AND entry_type = ? AND amount_minor = ?", "t1", want.typ, want.amount).Scan(&n); err != nil || n != 1 {
			t.Fatalf("entry %s=%d: count=%d err=%v", want.typ, want.amount, n, err)
		}
	}
	// Original reservation fully consumed.
	var state string
	if err := svc.st.DB().QueryRow("SELECT state FROM ledger_reservation WHERE reservation_id = ?", res.ID).Scan(&state); err != nil || state != "settled" {
		t.Fatalf("reservation state=%q err=%v", state, err)
	}
	// New period availability unchanged by the settlement: a fresh pool in
	// January has its full limit; the December pool lost exactly 1100.
	if err := svc.EnsurePool(ctx, pool(svc, "m:2026-01", 100000), now.Add(31*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	availJan, err := svc.Available(ctx, "t1", pool(svc, "m:2026-01", 100000))
	if err != nil || availJan != 100000 {
		t.Fatalf("jan availability=%d err=%v (must not gain from december settle)", availJan, err)
	}
	availDec, err := svc.Available(ctx, "t1", pool(svc, "m:2026-12", 100000))
	if err != nil || availDec != 100000-1100 {
		t.Fatalf("dec availability=%d err=%v (charged 1100 only)", availDec, err)
	}
}

// Confirmed never executed: release original 1100 cents + 1 quota, no FX.
func TestReleaseConfirmedNeverExecuted(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	p := pool(svc, "m:2026-12", 100000)
	if err := svc.EnsurePool(ctx, p, now); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Reserve(ctx, []ReservationLeg{
		{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 1100, OrigAmountMinor: 1000, OrigCurrency: "EUR", FxSnapshotID: "fx-1"},
		{Asset: "freelancer:acc-1", UnitKind: UnitQuota, ReservedUnits: 1},
	}, ReserveRequest{TenantID: "t1", OperationID: "op-2", Pool: p, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Release(ctx, ReleaseRequest{TenantID: "t1", ReservationID: res.ID, IdempotencyKey: "release/op-2", Now: now}); err != nil {
		t.Fatal(err)
	}
	var fx int
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM ledger_entry WHERE entry_type = 'fx_adjustment'").Scan(&fx); err != nil || fx != 0 {
		t.Fatal("release must not produce fx entries")
	}
	avail, err := svc.Available(ctx, "t1", p)
	if err != nil || avail != 100000 {
		t.Fatalf("availability=%d (must be fully restored)", avail)
	}
	// Quota leg released too.
	var frozen int64
	if err := svc.st.DB().QueryRow("SELECT reserved_usd_minor - settled_usd_minor - released_usd_minor FROM ledger_reservation WHERE reservation_id = ?", res.ID).Scan(&frozen); err != nil || frozen != 0 {
		t.Fatalf("frozen=%d", frozen)
	}
}

// All legs or none: second leg denied -> first leg must not persist.
func TestReserveAtomicAllOrNone(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	p := pool(svc, "m:2026-12", 500)
	if err := svc.EnsurePool(ctx, p, now); err != nil {
		t.Fatal(err)
	}
	_, err := svc.Reserve(ctx, []ReservationLeg{
		{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 400},
		{Asset: "freelancer:acc-1", UnitKind: UnitQuota, ReservedUnits: 1},
		{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 200},
	}, ReserveRequest{TenantID: "t1", OperationID: "op-3", Pool: p, Now: now})
	if err == nil {
		t.Fatal("oversubscribed reserve must fail")
	}
	var n int
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM ledger_reservation WHERE operation_id = 'op-3'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("partial legs persisted: %d", n)
	}
}

// FX selection: fresh quote wins; policy-allowed cache <=72h marked
// provisional on tenants without a live fresh quote; stale/missing FX
// blocks only conversion-requiring legs; same-currency needs no quote.
func TestFXSelectionAndProvisionalCache(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(100000, 0)
	// Fresh quote: used as-is, not provisional.
	if err := svc.RecordFX(ctx, FXSnapshot{ID: "fx-fresh", TenantID: "t1", Base: "EUR", Quote: "USD", RateMicros: 1100000, Source: FXFresh, QuotedAt: now.Unix(), ExpiresAt: now.Unix() + 3600}); err != nil {
		t.Fatal(err)
	}
	snap, err := svc.ResolveFX(ctx, FXRequest{TenantID: "t1", Base: "EUR", Quote: "USD", AllowCacheHours: 72, Now: now})
	if err != nil || snap.ID != "fx-fresh" || snap.Provisional {
		t.Fatalf("fresh resolve: %+v err=%v", snap, err)
	}
	// Cache 71h old (tenant without a live fresh quote): usable, provisional.
	if err := svc.RecordFX(ctx, FXSnapshot{ID: "fx-old", TenantID: "t2", Base: "EUR", Quote: "USD", RateMicros: 1100000, Source: FXCache, QuotedAt: now.Unix() - 71*3600, ExpiresAt: now.Unix() + 3600}); err != nil {
		t.Fatal(err)
	}
	snap, err = svc.ResolveFX(ctx, FXRequest{TenantID: "t2", Base: "EUR", Quote: "USD", AllowCacheHours: 72, Now: now})
	if err != nil || snap.ID != "fx-old" || !snap.Provisional {
		t.Fatalf("cache resolve: %+v err=%v", snap, err)
	}
	// Cache 73h old: blocked for conversion legs.
	if err := svc.RecordFX(ctx, FXSnapshot{ID: "fx-stale", TenantID: "t3", Base: "EUR", Quote: "USD", RateMicros: 1100000, Source: FXCache, QuotedAt: now.Unix() - 73*3600, ExpiresAt: now.Unix() + 3600}); err != nil {
		t.Fatal(err)
	}
	_, err = svc.ResolveFX(ctx, FXRequest{TenantID: "t3", Base: "EUR", Quote: "USD", AllowCacheHours: 72, Now: now})
	if !errors.Is(err, ErrFXRequired) {
		t.Fatalf("stale cache: want ErrFXRequired, got %v", err)
	}
	// No FX at all: same-currency legs unaffected, conversion legs blocked.
	_, err = svc.ResolveFX(ctx, FXRequest{TenantID: "t1", Base: "USD", Quote: "USD", Now: now})
	if err != nil {
		t.Fatalf("same currency needs no fx: %v", err)
	}
	if _, err := svc.ResolveFX(ctx, FXRequest{TenantID: "t4", Base: "EUR", Quote: "USD", Now: now}); !errors.Is(err, ErrFXRequired) {
		t.Fatalf("missing fx: want ErrFXRequired, got %v", err)
	}
}

// Overrun leaves negative balance, trips new reservations, never drops cost.
func TestOverrunNegativeBalanceTripsReserve(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	p := pool(svc, "m:2026-12", 1000)
	if err := svc.EnsurePool(ctx, p, now); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Reserve(ctx, []ReservationLeg{{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 600}}, ReserveRequest{TenantID: "t1", OperationID: "op-4", Pool: p, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Settle(ctx, Settlement{TenantID: "t1", ReservationID: res.ID, ActualUSDMinor: 1150, IdempotencyKey: "settle/op-4", Now: now}); err != nil {
		t.Fatal(err)
	}
	avail, err := svc.Available(ctx, "t1", p)
	if err != nil || avail != 1000-1150 {
		t.Fatalf("availability=%d (cost fully recorded, negative allowed)", avail)
	}
	// New reservations tripped by the negative balance.
	if _, err := svc.Reserve(ctx, []ReservationLeg{{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 10}}, ReserveRequest{TenantID: "t1", OperationID: "op-5", Pool: p, Now: now}); err == nil {
		t.Fatal("negative pool must deny new reservations")
	}
	// Cost entries still accepted after the trip (payment facts append).
	if err := svc.RecordExternalFact(ctx, ExternalFact{TenantID: "t1", EntryType: EntryPaymentConfirmed, AmountMinor: 500, Asset: "freelancer:acc-1", IdempotencyKey: "pay/1", Now: now}); err != nil {
		t.Fatalf("cost records must not be rejected after trip: %v", err)
	}
}

// Idempotency: same key never double-charges; payment/reversal append-only.
func TestIdempotencyAndPaymentsAppendOnly(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	p := pool(svc, "m:2026-12", 100000)
	if err := svc.EnsurePool(ctx, p, now); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Reserve(ctx, []ReservationLeg{{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 1100}}, ReserveRequest{TenantID: "t1", OperationID: "op-6", Pool: p, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Settle(ctx, Settlement{TenantID: "t1", ReservationID: res.ID, ActualUSDMinor: 1100, IdempotencyKey: "settle/op-6", Now: now}); err != nil {
		t.Fatal(err)
	}
	// Replayed settlement with the same key: no-op, no duplicate entries.
	if _, err := svc.Settle(ctx, Settlement{TenantID: "t1", ReservationID: res.ID, ActualUSDMinor: 1100, IdempotencyKey: "settle/op-6", Now: now}); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM ledger_entry WHERE idempotency_key = 'settle/op-6' AND entry_type = 'settlement'").Scan(&n); err != nil || n != 1 {
		t.Fatalf("duplicate settlement entries: %d", n)
	}
	// Payment confirmed + post-paid reversal append without overwriting.
	if err := svc.RecordExternalFact(ctx, ExternalFact{TenantID: "t1", EntryType: EntryPaymentConfirmed, AmountMinor: 700, Asset: "freelancer:acc-1", IdempotencyKey: "pay/op-6", Now: now}); err != nil {
		t.Fatal(err)
	}
	if err := svc.RecordExternalFact(ctx, ExternalFact{TenantID: "t1", EntryType: EntryPaymentConfirmed, AmountMinor: 700, Asset: "freelancer:acc-1", IdempotencyKey: "pay/op-6", Now: now}); err != nil {
		t.Fatal(err)
	}
	if err := svc.RecordExternalFact(ctx, ExternalFact{TenantID: "t1", EntryType: EntryPostPaidReversal, AmountMinor: -700, Asset: "freelancer:acc-1", IdempotencyKey: "rev/op-6", Now: now}); err != nil {
		t.Fatal(err)
	}
	var payments, reversals int
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM ledger_entry WHERE entry_type = 'payment_confirmed'").Scan(&payments); err != nil || payments != 1 {
		t.Fatalf("payments=%d", payments)
	}
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM ledger_entry WHERE entry_type = 'post_paid_reversal'").Scan(&reversals); err != nil || reversals != 1 {
		t.Fatalf("reversals=%d", reversals)
	}
	// Consumed bid quota never releases on loss: settle consumed quota,
	// release attempt must not resurrect the quota leg.
	res2, err := svc.Reserve(ctx, []ReservationLeg{
		{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 100},
		{Asset: "freelancer:acc-1", UnitKind: UnitQuota, ReservedUnits: 1},
	}, ReserveRequest{TenantID: "t1", OperationID: "op-7", Pool: p, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Settle(ctx, Settlement{TenantID: "t1", ReservationID: res2.ID, ActualUSDMinor: 100, QuotaConsumed: 1, IdempotencyKey: "settle/op-7", Now: now}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Release(ctx, ReleaseRequest{TenantID: "t1", ReservationID: res2.ID, IdempotencyKey: "release/op-7", Now: now}); err == nil {
		t.Fatal("release after settle (quota consumed) must be denied")
	}
}

// Under-spend settlement must release the confirmed-unused balance at
// close: pool net charge equals the actual spend, receipt says so.
func TestSettleUnderSpendReleasesUnused(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	p := pool(svc, "m:2026-12", 100000)
	if err := svc.EnsurePool(ctx, p, now); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Reserve(ctx, []ReservationLeg{{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 600}}, ReserveRequest{TenantID: "t1", OperationID: "op-us", Pool: p, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := svc.Settle(ctx, Settlement{TenantID: "t1", ReservationID: res.ID, ActualUSDMinor: 500, IdempotencyKey: "settle/op-us", Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if rec.OriginalPoolCharge != 500 || rec.ReleasedUnused != 100 || rec.OverrunDebit != 0 {
		t.Fatalf("receipt %+v (unused 100 must release at close)", rec)
	}
	avail, err := svc.Available(ctx, "t1", p)
	if err != nil || avail != 100000-500 {
		t.Fatalf("availability=%d (only actual 500 charged)", avail)
	}
	var state string
	if err := svc.st.DB().QueryRow("SELECT state FROM ledger_reservation WHERE reservation_id = ?", res.ID).Scan(&state); err != nil || state != "settled" {
		t.Fatalf("state=%q", state)
	}
}

// Concurrent settles with the same idempotency key: exactly one charge;
// both callers either get the same receipt or one clean error, never a
// double settlement entry.
func TestConcurrentSettleSameKeyNoDoubleCharge(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	p := pool(svc, "m:2026-12", 100000)
	if err := svc.EnsurePool(ctx, p, now); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Reserve(ctx, []ReservationLeg{{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 600}}, ReserveRequest{TenantID: "t1", OperationID: "op-cc", Pool: p, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 8
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() {
			_, err := svc.Settle(ctx, Settlement{TenantID: "t1", ReservationID: res.ID, ActualUSDMinor: 600, IdempotencyKey: "settle/op-cc", Now: now})
			errCh <- err
		}()
	}
	okCount := 0
	for i := 0; i < workers; i++ {
		if err := <-errCh; err == nil {
			okCount++
		}
	}
	if okCount == 0 {
		t.Fatal("all concurrent settles failed")
	}
	var n int
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM ledger_entry WHERE idempotency_key = 'settle/op-cc' AND entry_type = 'settlement'").Scan(&n); err != nil || n != 1 {
		t.Fatalf("settlement entries=%d (must be exactly 1)", n)
	}
	avail, err := svc.Available(ctx, "t1", p)
	if err != nil || avail != 100000-600 {
		t.Fatalf("availability=%d (single charge)", avail)
	}
}

// FX gains are representable: a negative FxDeltaMinor books a positive
// fx_adjustment entry.
func TestSettleFXGainBooked(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	p := pool(svc, "m:2026-12", 100000)
	if err := svc.EnsurePool(ctx, p, now); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Reserve(ctx, []ReservationLeg{{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 1100, OrigAmountMinor: 1000, OrigCurrency: "EUR", FxSnapshotID: "fx-1"}}, ReserveRequest{TenantID: "t1", OperationID: "op-gain", Pool: p, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := svc.Settle(ctx, Settlement{TenantID: "t1", ReservationID: res.ID, ActualUSDMinor: 1100, FxDeltaMinor: -80, IdempotencyKey: "settle/op-gain", Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if rec.FxAdjustment != 80 {
		t.Fatalf("receipt %+v (gain must be +80)", rec)
	}
	var n int
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM ledger_entry WHERE idempotency_key = 'settle/op-gain:fx' AND amount_minor = 80").Scan(&n); err != nil || n != 1 {
		t.Fatalf("fx gain entry: %d", n)
	}
}

// A payment fact whose key collides with a different entry type fails
// visible, never silently books nothing.
func TestPaymentKeyCrossTypeCollisionFailsVisible(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	p := pool(svc, "m:2026-12", 100000)
	if err := svc.EnsurePool(ctx, p, now); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Reserve(ctx, []ReservationLeg{{Asset: "freelancer:acc-1", UnitKind: UnitUSD, ReservedUnits: 100}}, ReserveRequest{TenantID: "t1", OperationID: "op-k", Pool: p, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Settle(ctx, Settlement{TenantID: "t1", ReservationID: res.ID, ActualUSDMinor: 100, IdempotencyKey: "settle/op-k", Now: now}); err != nil {
		t.Fatal(err)
	}
	// Same key, different type: must error, not silently drop.
	if err := svc.RecordExternalFact(ctx, ExternalFact{TenantID: "t1", EntryType: EntryPaymentConfirmed, AmountMinor: 100, Asset: "freelancer:acc-1", IdempotencyKey: "settle/op-k:release", Now: now}); err == nil {
		t.Fatal("cross-type key collision must fail visible")
	}
	// Same key, same type: idempotent no-op.
	if err := svc.RecordExternalFact(ctx, ExternalFact{TenantID: "t1", EntryType: EntryPaymentConfirmed, AmountMinor: 100, Asset: "freelancer:acc-1", IdempotencyKey: "pay/again", Now: now}); err != nil {
		t.Fatal(err)
	}
	if err := svc.RecordExternalFact(ctx, ExternalFact{TenantID: "t1", EntryType: EntryPaymentConfirmed, AmountMinor: 100, Asset: "freelancer:acc-1", IdempotencyKey: "pay/again", Now: now}); err != nil {
		t.Fatal(err)
	}
}
