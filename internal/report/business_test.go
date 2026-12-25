package report

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/pilot"
	"github.com/dahai80/factory-ai/internal/store"
)

func newBizFixture(t *testing.T) (*BusinessService, *pilot.Service) {
	t.Helper()
	st, err := store.Open(t.TempDir() + "/report.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	return NewBusiness(st), pilot.New(st)
}

func ev(id, kind, opp, source string, at, amount int64) string {
	return `{"event_id":"` + id + `","kind":"` + kind + `","opportunity_key":"` + opp + `","source":"` + source + `","occurred_at":` + strconv.FormatInt(at, 10) + `,"amount_minor":` + strconv.FormatInt(amount, 10) + `,"currency":"USD"}`
}

// UTC stages separate; pending opportunities are pending, not failure.
func TestStagesSeparateAndPendingNotFailure(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := strings.Join([]string{
		ev("e1", "first_seen", "opp-1", "freelancer", 1000, 0),
		ev("e2", "first_seen", "opp-2", "freelancer", 1000, 0),
		ev("e3", "first_seen", "opp-3", "freelancer", 1000, 0),
		ev("e4", "submitted", "opp-1", "freelancer", 1100, 0),
		ev("e5", "awarded", "opp-1", "freelancer", 1200, 0),
		ev("e6", "completed", "opp-1", "freelancer", 1300, 0),
		ev("e7", "rework", "opp-1", "freelancer", 1400, 0),
	}, "\n") + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 0, To: 5000})
	if err != nil {
		t.Fatal(err)
	}
	if r.Stages.FirstSeen != 3 || r.Stages.Submitted != 1 || r.Stages.Awarded != 1 || r.Stages.Completed != 1 || r.Stages.Rework != 1 {
		t.Fatalf("stages: %+v", r.Stages)
	}
	if r.Stages.Pending != 2 {
		t.Fatalf("pending=%d (opp-2, opp-3 never submitted)", r.Stages.Pending)
	}
	if r.Failures != 0 {
		t.Fatalf("pending must not count as failure: %+v", r)
	}
}

// Late events count at occurrence time: a cost event from yesterday imported
// today lands in its occurrence window; day-close settlement is stable.
func TestOccurrenceTimeCostPreserved(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := ev("c1", "acquisition_cost", "opp-1", "freelancer", 900, 500) + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 800, To: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if r.PerSource[0].AcquisitionCostMinor["USD"] != 500 {
		t.Fatalf("cost at occurrence time: %+v", r.PerSource)
	}
	r2, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 1001, To: 2000})
	if err != nil {
		t.Fatal(err)
	}
	if len(r2.PerSource) != 0 || len(r2.CashProfitMinor) != 0 {
		t.Fatalf("late import must not leak into later window: %+v", r2)
	}
}

// Per-source economics keep cost, quoteability, confirmed receipts,
// refunds, and labor separate.
func TestPerSourceSeparation(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := strings.Join([]string{
		ev("a1", "acquisition_cost", "opp-1", "freelancer", 1000, 500),
		ev("a2", "receipt_confirmed", "opp-1", "freelancer", 1100, 1200),
		ev("a3", "refund", "opp-1", "freelancer", 1200, 100),
		ev("a4", "quote", "opp-2", "freelancer", 1300, 0),
		ev("b1", "acquisition_cost", "opp-3", "direct", 1400, 300),
	}, "\n") + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 0, To: 5000})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.PerSource) != 2 {
		t.Fatalf("per-source: %+v", r.PerSource)
	}
	bySource := map[string]SourceEconomics{}
	for _, s := range r.PerSource {
		bySource[s.Source] = s
	}
	f := bySource["freelancer"]
	if f.AcquisitionCostMinor["USD"] != 500 || f.ConfirmedReceiptsMinor["USD"] != 1200 || f.RefundsMinor["USD"] != 100 || f.Quoteable != 1 {
		t.Fatalf("freelancer rows mixed: %+v", f)
	}
	if bySource["direct"].AcquisitionCostMinor["USD"] != 300 {
		t.Fatalf("direct source: %+v", bySource["direct"])
	}
	if r.CashProfitMinor["USD"] != 1200-500-100-300 {
		t.Fatalf("cash profit is global across sources: %+v", r.CashProfitMinor)
	}
	if r.PerSource[0].AcquisitionCostMinor != nil && bySource["freelancer"].AcquisitionCostMinor["USD"] != 500 {
		t.Fatalf("source cost rows must stay separate")
	}
}

// Cash profit excludes unconfirmed value; economic net includes it but
// flags it unverified.
func TestCashProfitVsEconomicNet(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := strings.Join([]string{
		ev("a1", "acquisition_cost", "opp-1", "freelancer", 1000, 500),
		ev("a2", "receipt_confirmed", "opp-1", "freelancer", 1100, 1200),
		ev("a3", "awarded", "opp-2", "freelancer", 1200, 900),
	}, "\n") + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 0, To: 5000})
	if err != nil {
		t.Fatal(err)
	}
	if r.CashProfitMinor["USD"] != 700 {
		t.Fatalf("cash profit: %+v", r.CashProfitMinor)
	}
	if r.EconomicNetMinor["USD"] != 700+900 {
		t.Fatalf("economic net: %+v", r.EconomicNetMinor)
	}
	if r.UnverifiedOutcomes != 1 {
		t.Fatalf("unverified outcomes: %d", r.UnverifiedOutcomes)
	}
}

// Exact hourly rate requires confirmed receipts AND complete nonzero exact
// hours. Estimates live in a separate list and never rank as exact. Lower
// bounds yield only a mathematically valid bound, never an exact rate.
func TestHourlyRatesQualityGates(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := strings.Join([]string{
		ev("a1", "acquisition_cost", "opp-1", "freelancer", 1000, 500),
		ev("a2", "receipt_confirmed", "opp-1", "freelancer", 1100, 1700),
		`{"event_id":"l1","kind":"labor","opportunity_key":"opp-1","source":"freelancer","occurred_at":1150,"minutes":120,"labor_quality":"exact"}`,
		`{"event_id":"l2","kind":"labor","opportunity_key":"opp-2","source":"direct","occurred_at":1150,"minutes":60,"labor_quality":"estimated"}`,
		`{"event_id":"l3","kind":"labor","opportunity_key":"opp-3","source":"upwork","occurred_at":1150,"minutes":60,"labor_quality":"lower_bound"}`,
		ev("u1", "acquisition_cost", "opp-4", "upwork", 1000, 500),
		ev("u2", "receipt_confirmed", "opp-4", "upwork", 1100, 1700),
	}, "\n") + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 0, To: 5000})
	if err != nil {
		t.Fatal(err)
	}
	if r.HourlyExact == nil || r.HourlyExact.Source != "freelancer" || r.HourlyExact.MinorPerHour != 600 {
		t.Fatalf("exact hourly: %+v", r.HourlyExact)
	}
	// Estimated: separate list, never ranked into exact.
	if len(r.HourlyEstimated) != 1 || r.HourlyEstimated[0].Source != "direct" {
		t.Fatalf("estimated: %+v", r.HourlyEstimated)
	}
	// Lower bound: bound only; no exact rate invented for the source.
	var lb *HourlyRate
	for i := range r.HourlyLowerBound {
		if r.HourlyLowerBound[i].Source == "upwork" {
			lb = &r.HourlyLowerBound[i]
		}
	}
	if lb == nil || lb.MinorPerHour != 1200 {
		t.Fatalf("lower bound: %+v", r.HourlyLowerBound)
	}
	// The upwork source has no exact labor: no exact rate may appear.
	for _, h := range r.HourlyEstimated {
		if h.Source == "upwork" && h.Exact {
			t.Fatal("estimated must never rank as exact")
		}
	}
	if r.HourlyExact.Source == "upwork" {
		t.Fatal("lower-bound source must never yield an exact rate")
	}
}

// Completeness is reported and a report with only pending work invents no
// hourly return.
func TestCompletenessAndNoInventedRates(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := ev("e1", "first_seen", "opp-1", "freelancer", 1000, 0) + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 0, To: 5000})
	if err != nil {
		t.Fatal(err)
	}
	if r.Completeness != 0 {
		t.Fatalf("completeness: %+v", r.Completeness)
	}
	if r.HourlyExact != nil || len(r.HourlyEstimated) != 0 || len(r.HourlyLowerBound) != 0 {
		t.Fatalf("no labor, no rates: %+v", r)
	}
}

// RED (Task 9 review F2): exact labor hours without any confirmed receipt
// must never yield an exact hourly rate — no rate invented from zero money.
func TestHourlyExactRequiresConfirmedReceipts(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := strings.Join([]string{
		ev("a1", "acquisition_cost", "opp-1", "freelancer", 1000, 500),
		`{"event_id":"l1","kind":"labor","opportunity_key":"opp-1","source":"freelancer","occurred_at":1150,"minutes":120,"labor_quality":"exact"}`,
	}, "\n") + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 0, To: 5000})
	if err != nil {
		t.Fatal(err)
	}
	if r.HourlyExact != nil {
		t.Fatalf("no-receipt source must not yield an exact rate: %+v", r.HourlyExact)
	}
}

// RED (Task 9 review F4): economic net reconciles awarded value against
// confirmed receipts per opportunity — an awarded-then-paid opportunity
// contributes once, not twice.
func TestEconomicNetReconcilesConfirmedReceipts(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := strings.Join([]string{
		ev("a2", "awarded", "opp-1", "freelancer", 1200, 900),
		ev("a3", "receipt_confirmed", "opp-1", "freelancer", 1300, 900),
	}, "\n") + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 0, To: 5000})
	if err != nil {
		t.Fatal(err)
	}
	if r.CashProfitMinor["USD"] != 900 {
		t.Fatalf("cash: %+v", r.CashProfitMinor)
	}
	if r.EconomicNetMinor["USD"] != 900 {
		t.Fatalf("economic net must not double-count a paid award: %+v", r.EconomicNetMinor)
	}
	if r.UnverifiedOutcomes != 0 {
		t.Fatalf("fully reconciled award is not unverified: %+v", r)
	}
}

// RED (Task 9 review F3): with multiple exact sources the reported exact
// hourly rate is deterministic — the source with the most exact hours wins,
// ties break on the smaller source name.
func TestHourlyExactDeterministicSelection(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := strings.Join([]string{
		ev("a1", "acquisition_cost", "opp-1", "alpha", 1000, 400),
		ev("a2", "receipt_confirmed", "opp-1", "alpha", 1100, 1000),
		`{"event_id":"l1","kind":"labor","opportunity_key":"opp-1","source":"alpha","occurred_at":1150,"minutes":60,"labor_quality":"exact"}`,
		ev("b1", "acquisition_cost", "opp-2", "beta", 1000, 0),
		ev("b2", "receipt_confirmed", "opp-2", "beta", 1100, 900),
		`{"event_id":"l2","kind":"labor","opportunity_key":"opp-2","source":"beta","occurred_at":1150,"minutes":180,"labor_quality":"exact"}`,
	}, "\n") + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	var seen []string
	for i := 0; i < 20; i++ {
		r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 0, To: 5000})
		if err != nil {
			t.Fatal(err)
		}
		if r.HourlyExact == nil {
			t.Fatal("expected an exact rate")
		}
		seen = append(seen, r.HourlyExact.Source)
	}
	for _, s := range seen {
		if s != "beta" {
			t.Fatalf("exact selection nondeterministic: %v", seen)
		}
	}
}

// RED (Task 9 review F5): completeness counts distinct opportunities on
// both sides — duplicate first_seen events must not deflate it.
func TestCompletenessDistinctOpportunities(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := strings.Join([]string{
		ev("f1", "first_seen", "opp-1", "freelancer", 1000, 0),
		ev("f2", "first_seen", "opp-1", "freelancer", 1001, 0),
		ev("s1", "submitted", "opp-1", "freelancer", 1100, 0),
	}, "\n") + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 0, To: 5000})
	if err != nil {
		t.Fatal(err)
	}
	if r.Completeness != 1 {
		t.Fatalf("completeness must be distinct-opp progressed/seen: %+v", r.Completeness)
	}
}

// RED (Task 9 review F6): pending is evaluated as of the window end — a
// submission after To does not rewrite the historical window.
func TestPendingBoundedByWindowEnd(t *testing.T) {
	rep, pilotSvc := newBizFixture(t)
	ctx := context.Background()
	body := strings.Join([]string{
		ev("f1", "first_seen", "opp-1", "freelancer", 1000, 0),
		ev("s1", "submitted", "opp-1", "freelancer", 2000, 0),
	}, "\n") + "\n"
	if _, err := pilotSvc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	r, err := rep.Business(ctx, ReportQuery{TenantID: "t1", From: 0, To: 1500})
	if err != nil {
		t.Fatal(err)
	}
	if r.Stages.Pending != 1 {
		t.Fatalf("as-of window end the opportunity is pending: %+v", r.Stages)
	}
}
