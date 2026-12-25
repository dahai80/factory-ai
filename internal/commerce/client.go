package commerce

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

// Client is the P4 settlement adapter (issue #19, fusion-commerce): the
// D-18 tiered-commission quote/bind authority lives in the commerce
// daemon's POST /v1/commission/quote + /v1/commission/bind surface. The
// local BindCommissionQuote computation retired with this cutover — the
// (tenant, client_ref) binding row and the commission audit stream are the
// upstream ledger record now. Auth is the service-to-service internal
// token (FUSION_COMMERCE_TOKEN on both sides) sent as a bearer header with
// the tenant in X-Fusion-Tenant; the token is never logged.
type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

// NewClient returns a client for the commerce daemon at baseURL. The HTTP
// client defaults to a 15s overall timeout; every call also takes a ctx.
func NewClient(baseURL, token string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		Token:   token,
		HTTP:    &http.Client{Timeout: 15 * time.Second},
	}
}

// CommissionTier is one cumulative band. UpToMinor is the exclusive
// cumulative ceiling in original-currency minor units; 0 marks the open
// top band. RatePct applies marginally to the portion inside the band.
type CommissionTier struct {
	UpToMinor int64   `json:"up_to_minor"`
	RatePct   float64 `json:"rate_pct"`
}

// QuoteInput carries the quote facts. CumulativeMinor must already net
// refunds (the platform's verified figure); MinFeeMinor is the verified
// platform minimum fee, 0 when none applies. TenantID is NOT part of the
// wire body — the commerce daemon derives the tenant from the
// X-Fusion-Tenant header, so it rides the call argument instead.
type QuoteInput struct {
	Platform        string           `json:"platform"`
	AccountID       string           `json:"account_id"`
	ClientRef       string           `json:"client_ref"`
	PeriodStart     string           `json:"period_start"`
	PeriodEnd       string           `json:"period_end"`
	AsOf            string           `json:"as_of"`
	RateRuleVersion string           `json:"rate_rule_version"`
	AmountMinor     int64            `json:"amount_minor"`
	CumulativeMinor int64            `json:"cumulative_minor"`
	MinFeeMinor     int64            `json:"min_fee_minor"`
	HistoryVerified bool             `json:"history_verified"`
	Tiers           []CommissionTier `json:"tiers"`
}

// Binding is the bound quote verdict. A held quote (RequiresG1Review)
// carries no commission — the human decides with the platform's actual
// tier document before G1.
type Binding struct {
	TenantID             string   `json:"tenant_id"`
	Platform             string   `json:"platform"`
	AccountID            string   `json:"account_id"`
	ClientRef            string   `json:"client_ref"`
	PeriodStart          string   `json:"period_start"`
	PeriodEnd            string   `json:"period_end"`
	AsOf                 string   `json:"as_of"`
	RateRuleVersion      string   `json:"rate_rule_version"`
	TierTableID          string   `json:"tier_table_id"`
	AmountMinor          int64    `json:"amount_minor"`
	CumulativeMinor      int64    `json:"cumulative_minor"`
	EffectiveRatePct     float64  `json:"effective_rate_pct"`
	CommissionMinor      int64    `json:"commission_minor"`
	ConservativeEstimate bool     `json:"conservative_estimate"`
	RequiresG1Review     bool     `json:"requires_g1_review"`
	Reason               string   `json:"reason"`
	Flags                []string `json:"flags"`
}

// APIError is the commerce error envelope {"error": name, "detail": msg}.
type APIError struct {
	Status int
	Name   string
	Detail string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("commerce: %s (%d): %s", e.Name, e.Status, e.Detail)
}

// Quote computes the tiered commission bound to the quote inputs without
// persisting a ledger row.
func (c *Client) Quote(ctx context.Context, tenantID string, in QuoteInput) (Binding, error) {
	return c.call(ctx, tenantID, "/v1/commission/quote", in)
}

// Bind computes and persists the binding (idempotent per
// (tenant, client_ref); a replay returns the stored row).
func (c *Client) Bind(ctx context.Context, tenantID string, in QuoteInput) (Binding, error) {
	return c.call(ctx, tenantID, "/v1/commission/bind", in)
}

func (c *Client) call(ctx context.Context, tenantID, path string, in QuoteInput) (Binding, error) {
	var out Binding
	if tenantID == "" {
		return out, fmt.Errorf("commerce: %s requires tenant_id", path)
	}
	if in.ClientRef == "" {
		return out, fmt.Errorf("commerce: %s requires client_ref", path)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return out, fmt.Errorf("commerce: encode request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, strings.NewReader(string(body)))
	if err != nil {
		return out, fmt.Errorf("commerce: build request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+c.Token)
	httpReq.Header.Set("X-Fusion-Tenant", tenantID)
	resp, err := c.HTTP.Do(httpReq.WithContext(ctx))
	if err != nil {
		return out, fmt.Errorf("commerce: commerce daemon unreachable: %w", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return out, fmt.Errorf("commerce: read commerce response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var env struct {
			Error  string `json:"error"`
			Detail string `json:"detail"`
		}
		name, detail := "error", strings.TrimSpace(string(respBody))
		if json.Unmarshal(respBody, &env) == nil && env.Error != "" {
			name, detail = env.Error, env.Detail
		}
		log.Printf("commerce: %s refused tenant=%s status=%d name=%s", path, tenantID, resp.StatusCode, name)
		return out, &APIError{Status: resp.StatusCode, Name: name, Detail: detail}
	}
	if err := json.Unmarshal(respBody, &out); err != nil {
		return out, fmt.Errorf("commerce: decode commerce response: %w", err)
	}
	log.Printf("commerce: %s tenant=%s client_ref=%s commission_minor=%d g1_hold=%t conservative=%t",
		path, tenantID, out.ClientRef, out.CommissionMinor, out.RequiresG1Review, out.ConservativeEstimate)
	return out, nil
}
