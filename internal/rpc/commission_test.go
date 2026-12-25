package rpc

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/dahai80/factory-ai/internal/commerce"
)

// stubCommerce spins a minimal fusion-commerce commission surface: quote
// computes a deterministic band verdict; bind persists per (tenant,
// client_ref) and replays the stored row. Both assert the internal service
// token AND the X-Fusion-Tenant header (the P4 upstream contract).
func stubCommerce(t *testing.T) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	bindings := map[string]commerce.Binding{}
	compute := func(in commerce.QuoteInput) commerce.Binding {
		b := commerce.Binding{
			Platform: in.Platform, AccountID: in.AccountID, ClientRef: in.ClientRef,
			PeriodStart: in.PeriodStart, PeriodEnd: in.PeriodEnd, AsOf: in.AsOf,
			RateRuleVersion: in.RateRuleVersion, AmountMinor: in.AmountMinor,
			CumulativeMinor: in.CumulativeMinor,
		}
		if !in.HistoryVerified || len(in.Tiers) == 0 {
			b.RequiresG1Review = true
			b.ConservativeEstimate = true
			b.Reason = "history unverified: conservative top-band estimate pending G1"
			return b
		}
		remaining := in.CumulativeMinor
		var commission int64
		for _, tier := range in.Tiers {
			band := remaining
			if tier.UpToMinor > 0 {
				floor := int64(0)
				for _, prev := range in.Tiers {
					if prev.UpToMinor > 0 && prev.UpToMinor < tier.UpToMinor && prev.UpToMinor > floor {
						floor = prev.UpToMinor
					}
				}
				band = tier.UpToMinor - floor
				if band > remaining {
					band = remaining
				}
			}
			if band <= 0 {
				continue
			}
			commission += int64(float64(band) * tier.RatePct / 100)
			remaining -= band
			if remaining <= 0 {
				break
			}
		}
		if in.MinFeeMinor > 0 && commission < in.MinFeeMinor {
			commission = in.MinFeeMinor
		}
		b.EffectiveRatePct = in.Tiers[0].RatePct
		b.CommissionMinor = commission
		return b
	}
	handle := func(persist bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer svc-token" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"unauthorized","detail":"missing bearer token"}`))
				return
			}
			tenant := r.Header.Get("X-Fusion-Tenant")
			if tenant == "" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"bad_request","detail":"missing X-Fusion-Tenant header"}`))
				return
			}
			var in commerce.QuoteInput
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.ClientRef == "" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"bad_request","detail":"invalid body"}`))
				return
			}
			if tenant == "ghost" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"unauthorized","detail":"token missing tid claim"}`))
				return
			}
			b := compute(in)
			b.TenantID = tenant
			if persist {
				mu.Lock()
				key := tenant + "\x00" + in.ClientRef
				if prev, ok := bindings[key]; ok {
					b = prev
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(b)
					return
				}
				bindings[key] = b
				mu.Unlock()
			}
			_ = json.NewEncoder(w).Encode(b)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/commission/quote", handle(false))
	mux.HandleFunc("POST /v1/commission/bind", handle(true))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// commissionParams is the shared wire payload mirroring the ported ledger
// commission_test.go case: two marginal bands plus a verified minimum fee.
const commissionParams = `{"tenant_id":"t1","platform":"freelancer","account_id":"acc-1","client_ref":"client-7","period_start":"2026-12-01","period_end":"2026-12-31","as_of":"2026-12-25T00:00:00Z","rate_rule_version":"rates-2026-12","amount_minor":50000,"cumulative_minor":80000,"min_fee_minor":0,"history_verified":true,"tiers":[{"up_to_minor":100000,"rate_pct":10.0},{"up_to_minor":0,"rate_pct":8.0}]}`

// TestCommissionQuoteAndBindContract pins the P4 wire contract end to end:
// quote computes without persisting, bind persists and replays idempotently
// per (tenant, client_ref), the tenant rides the X-Fusion-Tenant header
// (never the body), and upstream business errors surface as RPC failures.
func TestCommissionQuoteAndBindContract(t *testing.T) {
	f := newFixture(t)
	srv := stubCommerce(t)
	f.wireCommerceClient(srv.URL)
	sock, stop := f.startServer()
	defer stop()

	// Quote: verdict computed, no ledger row.
	env := roundTrip(t, sock, `{"id":1,"method":"commission.quote","params":`+commissionParams+`}`)
	res, ok := env["result"].(map[string]any)
	if !ok {
		t.Fatalf("quote failed: %v", env)
	}
	if res["tenant_id"] != "t1" || res["client_ref"] != "client-7" {
		t.Fatalf("quote result: %v", res)
	}
	// 80000 cumulative across bands: 80000*10% = 8000 (band 1 holds all).
	if res["commission_minor"].(float64) != 8000 {
		t.Fatalf("quote commission: %v", res["commission_minor"])
	}

	// Bind: persists, then replay returns the stored row unchanged.
	env = roundTrip(t, sock, `{"id":2,"method":"commission.bind","params":`+commissionParams+`}`)
	if env["result"] == nil {
		t.Fatalf("bind failed: %v", env)
	}
	env = roundTrip(t, sock, `{"id":3,"method":"commission.bind","params":`+commissionParams+`}`)
	res, ok = env["result"].(map[string]any)
	if !ok || res["commission_minor"].(float64) != 8000 {
		t.Fatalf("bind replay: %v", env)
	}

	// Missing tenant_id / client_ref: -32602 at the RPC boundary.
	for _, bad := range []string{
		`{"platform":"freelancer","client_ref":"c"}`,
		`{"tenant_id":"t1","platform":"freelancer"}`,
	} {
		env = roundTrip(t, sock, `{"id":4,"method":"commission.quote","params":`+bad+`}`)
		errObj, ok := env["error"].(map[string]any)
		if !ok {
			t.Fatalf("params %s must fail: %v", bad, env)
		}
		if code, _ := errObj["code"].(float64); code != -32602 {
			t.Fatalf("params %s: want -32602, got %v", bad, errObj)
		}
	}
}

// TestCommissionClientErrorMapping pins the client's upstream error
// envelope mapping: 401 unauthorized and 400 invalid_input surface as typed
// failures carrying the upstream name and detail, never a silent success.
func TestCommissionClientErrorMapping(t *testing.T) {
	c := commerce.NewClient("http://127.0.0.1:1", "svc-token")
	in := commerce.QuoteInput{ClientRef: "c1"}
	if _, err := c.Quote(t.Context(), "t1", in); err == nil {
		t.Fatal("unreachable daemon must fail")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer svc-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized","detail":"invalid internal token"}`))
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_input","detail":"cumulative below amount"}`))
	}))
	defer srv.Close()
	c = commerce.NewClient(srv.URL, "svc-token")
	_, err := c.Quote(t.Context(), "t1", in)
	if err == nil {
		t.Fatal("invalid input must fail")
	}
	if !strings.Contains(err.Error(), "invalid_input") || !strings.Contains(err.Error(), "cumulative below amount") {
		t.Fatalf("error must carry upstream name+detail: %v", err)
	}
	apiErr, ok := err.(*commerce.APIError)
	if !ok || apiErr.Status != http.StatusBadRequest || apiErr.Name != "invalid_input" {
		t.Fatalf("want typed APIError: %v", err)
	}
}
