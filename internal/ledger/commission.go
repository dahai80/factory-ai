package ledger

import (
	"fmt"
	"math"
)

// D-18 tiered-commission quote binding (design §4). When a platform
// commissions by cumulative client volume, every quote binds the rate
// decision to verifiable inputs: tenant, platform, account, client_ref,
// billing period, original-currency cumulative amount, as-of time, and
// the rate-rule version. Missing history estimates at the conservative
// (top-band) rate and is flagged; an undeterminable rate scope never
// computes a commission — it stays pending before G1.

// CommissionTier is one cumulative band. UpToMinor is the exclusive
// cumulative ceiling in original-currency minor units; 0 marks the open
// top band. RatePct applies marginally to the portion inside the band.
type CommissionTier struct {
	UpToMinor int64
	RatePct   float64
}

// CommissionQuoteInput carries the quote facts. CumulativeMinor must
// already net refunds (the platform's verified口径); MinFeeMinor is the
// verified platform minimum fee, 0 when none applies.
type CommissionQuoteInput struct {
	TenantID        string
	Platform        string
	AccountID       string
	ClientRef       string
	PeriodStart     string
	PeriodEnd       string
	AsOf            string
	RateRuleVersion string
	AmountMinor     int64
	CumulativeMinor int64
	MinFeeMinor     int64
	HistoryVerified bool
	Tiers           []CommissionTier
}

// CommissionQuoteBinding is the bound quote verdict. A held quote
// (RequiresG1Review) carries no commission — the human decides with the
// platform's actual tier document before G1.
type CommissionQuoteBinding struct {
	TenantID             string
	Platform             string
	AccountID            string
	ClientRef            string
	PeriodStart          string
	PeriodEnd            string
	AsOf                 string
	RateRuleVersion      string
	AmountMinor          int64
	CumulativeMinor      int64
	EffectiveRatePct     float64
	CommissionMinor      int64
	ConservativeEstimate bool
	RequiresG1Review     bool
	Reason               string
}

// BindCommissionQuote computes the tiered commission bound to the quote
// inputs. Tier bands apply marginally across the cumulative boundary;
// a verified minimum fee floors the result.
// Deprecated: commission authority moves to fusion-commerce (dahai80/fusion-commerce#19).
// Delete at P4 cutover per architecture/fusion-factory-platform-settlement-2026-12-25.md section 4.
func BindCommissionQuote(in CommissionQuoteInput) (CommissionQuoteBinding, error) {
	binding := CommissionQuoteBinding{
		TenantID:        in.TenantID,
		Platform:        in.Platform,
		AccountID:       in.AccountID,
		ClientRef:       in.ClientRef,
		PeriodStart:     in.PeriodStart,
		PeriodEnd:       in.PeriodEnd,
		AsOf:            in.AsOf,
		RateRuleVersion: in.RateRuleVersion,
		AmountMinor:     in.AmountMinor,
		CumulativeMinor: in.CumulativeMinor,
	}
	if in.TenantID == "" || in.Platform == "" || in.AccountID == "" || in.ClientRef == "" {
		return binding, fmt.Errorf("%w: commission quote requires tenant, platform, account and client_ref", ErrInvalidInput)
	}
	if in.PeriodStart == "" || in.PeriodEnd == "" || in.AsOf == "" || in.RateRuleVersion == "" {
		return binding, fmt.Errorf("%w: commission quote requires billing period, as-of time and rate rule version", ErrInvalidInput)
	}
	if in.AmountMinor < 0 {
		return binding, fmt.Errorf("%w: commission quote amount must not be negative", ErrInvalidInput)
	}
	if in.CumulativeMinor < 0 {
		return binding, fmt.Errorf("%w: commission quote cumulative must not be negative", ErrInvalidInput)
	}
	if len(in.Tiers) == 0 {
		binding.RequiresG1Review = true
		binding.Reason = "no rate tiers configured for platform — rate scope undeterminable, quote pending before G1"
		return binding, nil
	}
	conservative := !in.HistoryVerified
	commission := int64(0)
	if conservative {
		// Missing history: the conservative (top-band) rate applies to the
		// whole amount — never an optimistic assumption.
		top := in.Tiers[len(in.Tiers)-1]
		commission = pctOf(in.AmountMinor, top.RatePct)
		binding.EffectiveRatePct = top.RatePct
	} else {
		var weighted float64
		remaining := in.AmountMinor
		cursor := in.CumulativeMinor
		for _, tier := range in.Tiers {
			if remaining <= 0 {
				break
			}
			band := int64(math.MaxInt64)
			if tier.UpToMinor > 0 {
				band = tier.UpToMinor - cursor
				if band <= 0 {
					continue
				}
			}
			portion := remaining
			if portion > band {
				portion = band
			}
			weighted += float64(portion) * tier.RatePct / 100
			remaining -= portion
			cursor += portion
		}
		if remaining > 0 {
			return binding, fmt.Errorf("%w: tiers do not cover the full amount (open top band required)", ErrInvalidInput)
		}
		commission = int64(math.Round(weighted))
		binding.EffectiveRatePct = float64(commission) / float64(in.AmountMinor) * 100
	}
	if in.MinFeeMinor > 0 && commission < in.MinFeeMinor {
		commission = in.MinFeeMinor
	}
	binding.CommissionMinor = commission
	binding.ConservativeEstimate = conservative
	if conservative {
		binding.Reason = "cumulative history unverified — conservative top-band rate applied and flagged"
	}
	return binding, nil
}

func pctOf(minor int64, ratePct float64) int64 {
	return int64(math.Round(float64(minor) * ratePct / 100))
}
