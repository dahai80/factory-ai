package ledger

import (
	"strings"
	"testing"
)

// D-18: tiered-commission quote binding (design §4). A quote must bind
// tenant, platform, account, client_ref, billing period, original-currency
// cumulative amount, as-of time, and the rate-rule version. Missing history
// forces a conservative-rate estimate that is flagged; an undeterminable
// scope stays pending before G1.

func validCommissionInput() CommissionQuoteInput {
	return CommissionQuoteInput{
		TenantID:        "t-1",
		Platform:        "freelancer",
		AccountID:       "acc-1",
		ClientRef:       "client-7",
		PeriodStart:     "2026-12-01",
		PeriodEnd:       "2026-12-31",
		AsOf:            "2026-12-25T00:00:00Z",
		RateRuleVersion: "rates-2026-12",
		AmountMinor:     50000,
		CumulativeMinor: 80000,
		HistoryVerified: true,
		Tiers: []CommissionTier{
			{UpToMinor: 100000, RatePct: 10},
			{UpToMinor: 0, RatePct: 8},
		},
	}
}

func TestCommissionBindingRequiredFields(t *testing.T) {
	input := validCommissionInput()
	for _, drop := range []string{"TenantID", "Platform", "AccountID", "ClientRef", "PeriodStart", "PeriodEnd", "AsOf", "RateRuleVersion"} {
		broken := input
		switch drop {
		case "TenantID":
			broken.TenantID = ""
		case "Platform":
			broken.Platform = ""
		case "AccountID":
			broken.AccountID = ""
		case "ClientRef":
			broken.ClientRef = ""
		case "PeriodStart":
			broken.PeriodStart = ""
		case "PeriodEnd":
			broken.PeriodEnd = ""
		case "AsOf":
			broken.AsOf = ""
		case "RateRuleVersion":
			broken.RateRuleVersion = ""
		}
		if _, err := BindCommissionQuote(broken); err == nil {
			t.Fatalf("%s must be required (fail visible)", drop)
		}
	}
}

func TestCommissionMarginalTierCrossing(t *testing.T) {
	input := validCommissionInput()
	// Cumulative 80k + amount 50k = 130k total. First 20k of the amount
	// sits in the 10% band (up to 100k), remaining 30k in the 8% band.
	// Commission = 2000 + 2400 = 4400 minor units.
	q, err := BindCommissionQuote(input)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	if q.CommissionMinor != 4400 {
		t.Fatalf("commission=%d want 4400 (marginal bands)", q.CommissionMinor)
	}
	if q.ConservativeEstimate || q.RequiresG1Review {
		t.Fatalf("verified history must not flag conservative or G1 hold: %+v", q)
	}
	if q.EffectiveRatePct <= 0 {
		t.Fatalf("effective rate must be positive: %+v", q)
	}
}

func TestCommissionMissingHistoryIsConservativeFlagged(t *testing.T) {
	input := validCommissionInput()
	input.HistoryVerified = false
	q, err := BindCommissionQuote(input)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	if !q.ConservativeEstimate {
		t.Fatal("missing history must flag the conservative estimate")
	}
	// Conservative: the top-band rate (8) applies to the whole amount.
	if q.CommissionMinor != 4000 {
		t.Fatalf("conservative commission=%d want 4000", q.CommissionMinor)
	}
}

func TestCommissionUndeterminableHoldsBeforeG1(t *testing.T) {
	input := validCommissionInput()
	input.Tiers = nil
	q, err := BindCommissionQuote(input)
	if err != nil {
		t.Fatalf("no tiers is not an error — it must hold for review: %v", err)
	}
	if !q.RequiresG1Review {
		t.Fatal("undeterminable rate scope must stay pending before G1")
	}
	if q.CommissionMinor != 0 {
		t.Fatalf("held quote must not compute a commission: %d", q.CommissionMinor)
	}
}

func TestCommissionMinimumFeeApplies(t *testing.T) {
	input := validCommissionInput()
	input.AmountMinor = 1000
	input.CumulativeMinor = 0
	input.MinFeeMinor = 500
	q, err := BindCommissionQuote(input)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	// 10% of 1000 = 100, below the verified 500 minimum fee.
	if q.CommissionMinor != 500 {
		t.Fatalf("commission=%d want minimum fee 500", q.CommissionMinor)
	}
}

func TestCommissionReflectedRefundsReduceCumulative(t *testing.T) {
	input := validCommissionInput()
	// Cumulative already nets refunds (documented contract): 0 cumulative
	// keeps the whole amount inside the first band.
	input.CumulativeMinor = 0
	q, err := BindCommissionQuote(input)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	if q.CommissionMinor != 5000 {
		t.Fatalf("commission=%d want 5000 (10%% of 50000)", q.CommissionMinor)
	}
}

func TestCommissionNegativeInputsFailVisible(t *testing.T) {
	input := validCommissionInput()
	input.AmountMinor = -1
	_, err := BindCommissionQuote(input)
	if err == nil || !strings.Contains(err.Error(), "amount") {
		t.Fatalf("negative amount must fail visible, got %v", err)
	}
	input = validCommissionInput()
	input.CumulativeMinor = -5
	_, err = BindCommissionQuote(input)
	if err == nil || !strings.Contains(err.Error(), "cumulative") {
		t.Fatalf("negative cumulative must fail visible, got %v", err)
	}
}
