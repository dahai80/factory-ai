// Package ledger implements the V2.2.1 commercial budget ledger (contract
// 02): per-tenant acquisition and contract-fulfillment pools, atomic
// all-or-none reservations, settlement at the locked FX snapshot rate with
// overrun and FX-difference separation, and append-only payment facts.
// Units (USD cents, account quota, token shares) are never interchangeable.
package ledger

import (
	"errors"
	"time"
)

// Pool kinds: acquisition budgets reset per period; fulfillment budgets live
// on the contract/milestone lifecycle without monthly reset.
const (
	PoolAcquisition       = "acquisition"
	PoolFulfillment       = "fulfillment"
	UnitUSD               = "usd_minor"
	UnitQuota             = "quota"
	UnitToken             = "token"
	FXFresh               = "fresh"
	FXCache               = "cache"
	FXOperator            = "operator"
	EntryReservation      = "reservation"
	EntrySettlement       = "settlement"
	EntryOverrun          = "overrun_debit"
	EntryRelease          = "release_reservation"
	EntryFX               = "fx_adjustment"
	EntryQuota            = "quota_consume"
	EntryPaymentConfirmed = "payment_confirmed"
	EntryPostPaidReversal = "post_paid_reversal"
)

// ErrFXRequired blocks only conversion-requiring atomic actions: no usable
// fresh quote, no policy-allowed cache hit, no operator snapshot.
var ErrFXRequired = errors.New("ledger requires an FX quote for the conversion leg")

// ErrBudgetExhausted trips new reservations on a pool whose available
// balance is negative; it never rejects cost recording.
var ErrBudgetExhausted = errors.New("ledger budget exhausted for pool")

// ErrInvalidInput rejects a malformed ledger request.
var ErrInvalidInput = errors.New("ledger input invalid")

// PoolRef identifies one budget pool: acquisition pools key on the period
// (day or month), fulfillment pools on the contract/milestone lifecycle.
type PoolRef struct {
	Kind          string `json:"kind"`
	Asset         string `json:"asset"`
	PeriodID      string `json:"period_id"`
	LimitUSDMinor int64  `json:"limit_usd_minor"`
}

// ReservationLeg is one unit leg of a reservation. Currency legs carry the
// original amount, currency, and the FX snapshot the conversion used.
type ReservationLeg struct {
	Asset           string `json:"asset"`
	UnitKind        string `json:"unit_kind"`
	ReservedUnits   int64  `json:"reserved_units"`
	OrigAmountMinor int64  `json:"orig_amount_minor"`
	OrigCurrency    string `json:"orig_currency"`
	FxSnapshotID    string `json:"fx_snapshot_id"`
}

// Reservation is a persisted all-or-none reservation.
type Reservation struct {
	ID          string  `json:"id"`
	TenantID    string  `json:"tenant_id"`
	OperationID string  `json:"operation_id"`
	Pool        PoolRef `json:"pool"`
}

// ReserveRequest carries the pool and operation a reservation belongs to.
type ReserveRequest struct {
	TenantID    string    `json:"tenant_id"`
	OperationID string    `json:"operation_id"`
	Pool        PoolRef   `json:"pool"`
	Now         time.Time `json:"now"`
}

// Settlement closes a reservation against actual spend: the settle is
// terminal, and the confirmed-unused balance releases back to the pool at
// close. FxDeltaMinor is the signed FX-caused difference (recorded
// separately as fx_adjustment, never as overrun); QuotaConsumed counts
// consumed account quota and is never released on loss.
type Settlement struct {
	TenantID       string    `json:"tenant_id"`
	ReservationID  string    `json:"reservation_id"`
	ActualUSDMinor int64     `json:"actual_usd_minor"`
	FxDeltaMinor   int64     `json:"fx_delta_minor"`
	QuotaConsumed  int64     `json:"quota_consumed"`
	IdempotencyKey string    `json:"idempotency_key"`
	Now            time.Time `json:"now"`
}

// SettlementReceipt reports how the settlement charged the pools.
// ReleasedUnused is the confirmed-unused balance returned to the pool at
// close; FxAdjustment is signed (negative = FX loss, positive = gain).
type SettlementReceipt struct {
	OriginalPoolCharge int64  `json:"original_pool_charge"`
	ReleasedUnused     int64  `json:"released_unused"`
	OverrunDebit       int64  `json:"overrun_debit"`
	FxAdjustment       int64  `json:"fx_adjustment"`
	QuotaConsumed      int64  `json:"quota_consumed"`
	ReservationID      string `json:"reservation_id"`
}

// ReleaseRequest releases a confirmed-never-executed reservation: budget
// returns, no FX entries, consumed quota never returns.
type ReleaseRequest struct {
	TenantID       string    `json:"tenant_id"`
	ReservationID  string    `json:"reservation_id"`
	IdempotencyKey string    `json:"idempotency_key"`
	Now            time.Time `json:"now"`
}

// FXSnapshot is one recorded exchange-rate quote. RateMicros is quote units
// per one base unit at 1e6 scale.
type FXSnapshot struct {
	ID          string `json:"id"`
	TenantID    string `json:"tenant_id"`
	Base        string `json:"base"`
	Quote       string `json:"quote"`
	RateMicros  int64  `json:"rate_micros"`
	Source      string `json:"source"`
	QuotedAt    int64  `json:"quoted_at"`
	ExpiresAt   int64  `json:"expires_at"`
	Provisional bool   `json:"provisional"`
}

// FXRequest resolves a quote: fresh first, then a cache hit only inside the
// policy-allowed window (marked provisional), then a G1-confirmed operator
// snapshot. Same-currency pairs never require a quote.
type FXRequest struct {
	TenantID        string    `json:"tenant_id"`
	Base            string    `json:"base"`
	Quote           string    `json:"quote"`
	AllowCacheHours int       `json:"allow_cache_hours"`
	Now             time.Time `json:"now"`
}

// ExternalFact is an append-only payment fact (payment_confirmed,
// post_paid_reversal): duplicates via the same idempotency key never
// double-book, different keys append without overwriting.
type ExternalFact struct {
	TenantID       string    `json:"tenant_id"`
	EntryType      string    `json:"entry_type"`
	AmountMinor    int64     `json:"amount_minor"`
	Asset          string    `json:"asset"`
	IdempotencyKey string    `json:"idempotency_key"`
	Now            time.Time `json:"now"`
}

func validEntryType(t string) bool {
	switch t {
	case EntryPaymentConfirmed, EntryPostPaidReversal:
		return true
	}
	return false
}
