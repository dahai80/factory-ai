// Package report implements the V2.2.1 business economic reporting (plan
// Task 9): UTC occurrence-time stages, per-source economics kept separate,
// cash profit distinct from economic net contribution, and hourly rates
// that never invent exact values from estimates or lower bounds.
package report

import (
	"context"
	"fmt"
	"log"
	"sort"

	"github.com/dahai80/factory-ai/internal/store"
)

// ReportQuery bounds the report by UTC occurrence time.
type ReportQuery struct {
	TenantID string `json:"tenant_id"`
	From     int64  `json:"from"`
	To       int64  `json:"to"`
}

// StageCounts separates the UTC pipeline stages. Pending opportunities are
// pending, not failure.
type StageCounts struct {
	FirstSeen int64 `json:"first_seen"`
	Submitted int64 `json:"submitted"`
	Awarded   int64 `json:"awarded"`
	Completed int64 `json:"completed"`
	Rework    int64 `json:"rework"`
	Pending   int64 `json:"pending"`
}

// SourceEconomics keeps every money and labor dimension separate per source.
type SourceEconomics struct {
	Source                 string           `json:"source"`
	AcquisitionCostMinor   map[string]int64 `json:"acquisition_cost_minor"`
	Quoteable              int64            `json:"quoteable"`
	ConfirmedReceiptsMinor map[string]int64 `json:"confirmed_receipts_minor"`
	RefundsMinor           map[string]int64 `json:"refunds_minor"`
	LaborExactMinutes      int64            `json:"labor_exact_minutes"`
	LaborEstimatedMinutes  int64            `json:"labor_estimated_minutes"`
	LaborLowerBoundMinutes int64            `json:"labor_lower_bound_minutes"`
}

// HourlyRate is one per-source hourly figure. Exact=true only for rates
// computed from complete nonzero exact hours and confirmed receipts.
type HourlyRate struct {
	Source       string  `json:"source"`
	Currency     string  `json:"currency"`
	MinorPerHour int64   `json:"minor_per_hour"`
	Hours        float64 `json:"hours"`
	Exact        bool    `json:"exact"`
}

// BusinessReport is the whole economic picture for a window. Completeness
// is the share of first-seen opportunities that progressed; unconfirmed
// outcomes stay unverified and never enter cash profit.
type BusinessReport struct {
	TenantID           string            `json:"tenant_id"`
	From               int64             `json:"from"`
	To                 int64             `json:"to"`
	Stages             StageCounts       `json:"stages"`
	Failures           int64             `json:"failures"`
	PerSource          []SourceEconomics `json:"per_source"`
	CashProfitMinor    map[string]int64  `json:"cash_profit_minor"`
	EconomicNetMinor   map[string]int64  `json:"economic_net_minor"`
	UnverifiedOutcomes int64             `json:"unverified_outcomes"`
	Completeness       float64           `json:"completeness"`
	HourlyExact        *HourlyRate       `json:"hourly_exact"`
	HourlyEstimated    []HourlyRate      `json:"hourly_estimated"`
	HourlyLowerBound   []HourlyRate      `json:"hourly_lower_bound"`
}

// BusinessService reads pilot events into business reports. It is separate
// from the weekly Report service in report.go (different data plane).
type BusinessService struct {
	st *store.Store
}

// NewBusiness returns a business reporting service over st.
func NewBusiness(st *store.Store) *BusinessService {
	return &BusinessService{st: st}
}

// Business aggregates the window. Costs land at occurrence time (late
// imports never rewrite a closed day); pending is not failure; hourly
// rates gate on labor quality exactly.
func (s *BusinessService) Business(ctx context.Context, q ReportQuery) (BusinessReport, error) {
	var rep BusinessReport
	if q.TenantID == "" {
		return rep, fmt.Errorf("report: tenant required")
	}
	rep = BusinessReport{TenantID: q.TenantID, From: q.From, To: q.To, CashProfitMinor: map[string]int64{}, EconomicNetMinor: map[string]int64{}}
	add := func(m map[string]int64, cur string, n int64) {
		if cur == "" {
			cur = "USD"
		}
		m[cur] += n
	}
	// Stage counts at occurrence time.
	stage := func(kinds string) (int64, error) {
		var n int64
		err := s.st.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM pilot_event WHERE tenant_id = ? AND occurred_at >= ? AND occurred_at <= ? AND kind IN ("+kinds+")", q.TenantID, q.From, q.To).Scan(&n)
		return n, err
	}
	var err error
	if rep.Stages.FirstSeen, err = stage("'first_seen'"); err != nil {
		return rep, err
	}
	if rep.Stages.Submitted, err = stage("'submitted'"); err != nil {
		return rep, err
	}
	if rep.Stages.Awarded, err = stage("'awarded'"); err != nil {
		return rep, err
	}
	if rep.Stages.Completed, err = stage("'completed'"); err != nil {
		return rep, err
	}
	if rep.Stages.Rework, err = stage("'rework'"); err != nil {
		return rep, err
	}
	// Pending: opportunities first seen in the window with no submitted+ event
	// as of the window end (occurrence-time semantics — a later submission
	// never rewrites a closed window).
	if err := s.st.DB().QueryRowContext(ctx, `SELECT COUNT(DISTINCT opportunity_key) FROM pilot_event e WHERE tenant_id = ? AND occurred_at >= ? AND occurred_at <= ? AND kind = 'first_seen'
AND NOT EXISTS (SELECT 1 FROM pilot_event p WHERE p.tenant_id = e.tenant_id AND p.opportunity_key = e.opportunity_key AND p.occurred_at <= ? AND p.kind IN ('submitted','awarded','completed'))`, q.TenantID, q.From, q.To, q.To).Scan(&rep.Stages.Pending); err != nil {
		return rep, err
	}
	// Completeness: distinct progressed opportunities / distinct first-seen
	// opportunities (both sides count opportunities, not events; zero
	// first-seen -> zero).
	var seenOpps int64
	if err := s.st.DB().QueryRowContext(ctx, `SELECT COUNT(DISTINCT opportunity_key) FROM pilot_event WHERE tenant_id = ? AND occurred_at >= ? AND occurred_at <= ? AND kind = 'first_seen'`, q.TenantID, q.From, q.To).Scan(&seenOpps); err != nil {
		return rep, err
	}
	var progressed int64
	if err := s.st.DB().QueryRowContext(ctx, `SELECT COUNT(DISTINCT e.opportunity_key) FROM pilot_event e WHERE e.tenant_id = ? AND e.kind IN ('submitted','awarded','completed')
AND EXISTS (SELECT 1 FROM pilot_event f WHERE f.tenant_id = e.tenant_id AND f.opportunity_key = e.opportunity_key AND f.kind = 'first_seen' AND f.occurred_at >= ? AND f.occurred_at <= ?)`, q.TenantID, q.From, q.To).Scan(&progressed); err != nil {
		return rep, err
	}
	if seenOpps > 0 {
		rep.Completeness = float64(progressed) / float64(seenOpps)
	}
	// Per-source aggregation. Opportunity keys ride along so awarded value
	// reconciles against confirmed receipts per opportunity.
	rows, err := s.st.DB().QueryContext(ctx, `SELECT source, kind, currency, amount_minor, minutes, labor_quality, opportunity_key FROM pilot_event
WHERE tenant_id = ? AND occurred_at >= ? AND occurred_at <= ?`, q.TenantID, q.From, q.To)
	if err != nil {
		return rep, err
	}
	defer rows.Close()
	bySource := map[string]*SourceEconomics{}
	exactMinutes := map[string]int64{}
	estMinutes := map[string]int64{}
	lbMinutes := map[string]int64{}
	awardedOpp := map[string]int64{}
	awardedOppCur := map[string]string{}
	receiptOpp := map[string]int64{}
	for rows.Next() {
		var source, kind, cur, quality, opp string
		var amount, minutes int64
		if err := rows.Scan(&source, &kind, &cur, &amount, &minutes, &quality, &opp); err != nil {
			return rep, err
		}
		src := bySource[source]
		if src == nil {
			src = &SourceEconomics{Source: source, AcquisitionCostMinor: map[string]int64{}, ConfirmedReceiptsMinor: map[string]int64{}, RefundsMinor: map[string]int64{}}
			bySource[source] = src
		}
		switch kind {
		case "acquisition_cost":
			add(src.AcquisitionCostMinor, cur, amount)
			add(rep.CashProfitMinor, cur, -amount)
		case "receipt_confirmed":
			add(src.ConfirmedReceiptsMinor, cur, amount)
			add(rep.CashProfitMinor, cur, amount)
			receiptOpp[opp] += amount
		case "refund":
			add(src.RefundsMinor, cur, amount)
			add(rep.CashProfitMinor, cur, -amount)
		case "quote":
			src.Quoteable++
		case "awarded":
			awardedOpp[opp] += amount
			awardedOppCur[opp] = cur
		case "labor":
			switch quality {
			case "exact":
				exactMinutes[source] += minutes
			case "estimated":
				estMinutes[source] += minutes
			case "lower_bound":
				lbMinutes[source] += minutes
			}
		}
	}
	if err := rows.Err(); err != nil {
		return rep, err
	}
	// Economic net reconciles awarded value against confirmed receipts per
	// opportunity: an awarded-then-paid opportunity contributes once. Economic
	// net = cash profit + the unconfirmed remainder, which flags the outcome
	// as unverified.
	for opp, awarded := range awardedOpp {
		remain := awarded - receiptOpp[opp]
		if remain < 0 {
			remain = 0
		}
		if remain > 0 {
			rep.UnverifiedOutcomes++
		}
		add(rep.EconomicNetMinor, awardedOppCur[opp], remain)
	}
	for cur, n := range rep.CashProfitMinor {
		rep.EconomicNetMinor[cur] += n
	}
	for _, src := range bySource {
		src.LaborExactMinutes = exactMinutes[src.Source]
		src.LaborEstimatedMinutes = estMinutes[src.Source]
		src.LaborLowerBoundMinutes = lbMinutes[src.Source]
		rep.PerSource = append(rep.PerSource, *src)
	}
	// Hourly rates. Exact requires confirmed receipts and complete nonzero
	// exact hours; profit is the source-scoped cash profit. A source with
	// money in more than one currency yields no rate — a mixed-currency
	// division is meaningless, never silently relabeled.
	rateFor := func(source string, minutes int64) (HourlyRate, bool) {
		src := bySource[source]
		if src == nil || minutes <= 0 {
			return HourlyRate{}, false
		}
		curs := map[string]bool{}
		for c := range src.ConfirmedReceiptsMinor {
			curs[c] = true
		}
		for c := range src.AcquisitionCostMinor {
			curs[c] = true
		}
		for c := range src.RefundsMinor {
			curs[c] = true
		}
		if len(curs) > 1 {
			return HourlyRate{}, false
		}
		var profit int64
		for _, n := range src.ConfirmedReceiptsMinor {
			profit += n
		}
		for _, n := range src.AcquisitionCostMinor {
			profit -= n
		}
		for _, n := range src.RefundsMinor {
			profit -= n
		}
		cur := "USD"
		if len(curs) == 1 {
			for c := range curs {
				cur = c
			}
		}
		hours := float64(minutes) / 60.0
		return HourlyRate{Source: source, Currency: cur, MinorPerHour: int64(float64(profit) / hours), Hours: hours}, true
	}
	// Exact rates: receipts required, selection deterministic — the source
	// with the most exact hours wins, ties break on the smaller source name.
	exactSources := make([]string, 0, len(exactMinutes))
	for source, m := range exactMinutes {
		if m > 0 {
			exactSources = append(exactSources, source)
		}
	}
	sort.Strings(exactSources)
	var bestExact *HourlyRate
	for _, source := range exactSources {
		if len(bySource[source].ConfirmedReceiptsMinor) == 0 {
			continue
		}
		if h, ok := rateFor(source, exactMinutes[source]); ok {
			h.Exact = true
			hh := h
			if bestExact == nil || hh.Hours > bestExact.Hours {
				bestExact = &hh
			}
		}
	}
	rep.HourlyExact = bestExact
	for source, m := range estMinutes {
		if m <= 0 {
			continue
		}
		if h, ok := rateFor(source, m); ok {
			h.Exact = false
			rep.HourlyEstimated = append(rep.HourlyEstimated, h)
		}
	}
	for source, m := range lbMinutes {
		if m <= 0 {
			continue
		}
		if h, ok := rateFor(source, m); ok {
			h.Exact = false
			rep.HourlyLowerBound = append(rep.HourlyLowerBound, h)
		}
	}
	log.Printf("report: business tenant=%s window=[%d,%d] stages=%+v sources=%d", q.TenantID, q.From, q.To, rep.Stages, len(rep.PerSource))
	return rep, nil
}
