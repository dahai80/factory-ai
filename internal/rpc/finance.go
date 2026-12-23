package rpc

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"

	"github.com/dahai80/factory-ai/internal/config"
)

// financeSummary implements the read-only batch quote read backing the
// console dashboards (issues #18/#19): one row per project with the newest
// approved project-bound quote-approve price via approvals.LatestApprovedPrice
// (latest approved priced row wins; rejected or unpriced rows are skipped),
// the configured quote currency from rates.yaml, and an explicit
// has_approved_quote boolean so an active pre-G1 project stays distinguishable
// from an active post-G1 one. A missing price is null — never zero — and no
// payment/revenue semantics are inferred: est_cost is the dispatch cost sum
// only. No mutation, no workflow execution, no quote markdown parsing.
func (s *Service) financeSummary(params json.RawMessage) (any, error) {
	if err := decodeParams(params, &struct{}{}); err != nil {
		return nil, err
	}
	currency := config.DefaultCurrency
	if s.cfg != nil && s.cfg.Rates.Currency != "" {
		currency = s.cfg.Rates.Currency
	}
	projects, err := s.selectProjectRows("")
	if err != nil {
		return nil, err
	}
	costSums, err := s.costSumsByProject()
	if err != nil {
		return nil, err
	}
	rows := make([]map[string]any, 0, len(projects))
	for _, p := range projects {
		row := map[string]any{
			"project_id": p.ID,
			"code":       p.Code,
			"status":     p.Status,
			// Explicit G1 distinction: an active project without an approved
			// quote has has_approved_quote=false and quote_price=null.
			"has_approved_quote": false,
			"quote_price":        nil,
		}
		if price, ok, err := s.apr.LatestApprovedPrice(p.ID, "quote-approve"); err != nil {
			return nil, fmt.Errorf("rpc: finance summary price project=%s: %w", p.ID, err)
		} else if ok {
			row["has_approved_quote"] = true
			row["quote_price"] = price
		}
		if sums, ok := costSums[p.ID]; ok {
			row["tokens_in"] = sums.tokensIn
			row["tokens_out"] = sums.tokensOut
			row["est_cost"] = sums.estCost
		} else {
			row["tokens_in"] = int64(0)
			row["tokens_out"] = int64(0)
			row["est_cost"] = float64(0)
		}
		rows = append(rows, row)
	}
	log.Printf("rpc: finance summary projects=%d currency=%s", len(rows), currency)
	return map[string]any{
		"currency": currency,
		"projects": rows,
	}, nil
}

// costSums is one project's cost aggregate (the costs.report totals shape,
// scoped to a single project).
type costSums struct {
	tokensIn  int64
	tokensOut int64
	estCost   float64
}

// costSumsByProject aggregates the costs table per project in one query.
func (s *Service) costSumsByProject() (map[string]costSums, error) {
	rows, err := s.st.DB().Query(
		"SELECT project_id, COALESCE(SUM(tokens_in), 0), COALESCE(SUM(tokens_out), 0), " +
			"COALESCE(SUM(est_cost), 0) FROM costs GROUP BY project_id")
	if err != nil {
		return nil, fmt.Errorf("rpc: finance summary cost sums: %w", err)
	}
	defer rows.Close()
	out := map[string]costSums{}
	for rows.Next() {
		var projectID string
		var sums costSums
		if err := rows.Scan(&projectID, &sums.tokensIn, &sums.tokensOut, &sums.estCost); err != nil {
			if err == sql.ErrNoRows {
				continue
			}
			return nil, fmt.Errorf("rpc: finance summary cost scan: %w", err)
		}
		out[projectID] = sums
	}
	return out, rows.Err()
}
