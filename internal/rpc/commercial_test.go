package rpc

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/accesspolicy"
	"github.com/dahai80/factory-ai/internal/commerce"
	"github.com/dahai80/factory-ai/internal/commercial"
	"github.com/dahai80/factory-ai/internal/compliance"
	"github.com/dahai80/factory-ai/internal/compliance/testguard"
	"github.com/dahai80/factory-ai/internal/evidence"
	"github.com/dahai80/factory-ai/internal/ledger"
	"github.com/dahai80/factory-ai/internal/operations"
	"github.com/dahai80/factory-ai/internal/ownership"
	"github.com/dahai80/factory-ai/internal/pilot"
	"github.com/dahai80/factory-ai/internal/production"
	"github.com/dahai80/factory-ai/internal/report"
)

// wireCommercialBackends builds and registers the full V2.2.1 backend set
// against the fixture's store. Ownership (P5) stays nil here — the
// fail-closed path; ownership client tests register their own backend via
// wireOwnershipClient.
func (f *fixture) wireCommercialBackends() {
	f.t.Helper()
	policies := accesspolicy.New(f.st)
	comm := commercial.New(f.st, policies)
	prod := production.New(f.st)
	guardStub, err := testguard.Start(f.t.TempDir())
	if err != nil {
		f.t.Fatalf("guard stub: %v", err)
	}
	f.t.Cleanup(guardStub.Close)
	comp := compliance.NewClient(guardStub.SockPath)
	ev := evidence.New(filepath.Join(f.root, "evidence"), f.st)
	ops := operations.New(f.st, comm, prod, comp)
	led := ledger.New(f.st)
	pil := pilot.New(f.st)
	biz := report.NewBusiness(f.st)
	f.svc.SetCommercialBackends(CommercialBackends{
		Policies: policies, Commercial: comm, Production: prod, Operations: ops,
		Compliance: comp, Evidence: ev,
		Ledger: led, Pilot: pil, Business: biz,
	})
}

// wireOwnershipClient registers the P5 ownership backend as a fusion-identity
// client pointed at the given stub server URL.
func (f *fixture) wireOwnershipClient(baseURL string) {
	f.t.Helper()
	f.svc.SetCommercialBackends(CommercialBackends{
		Ownership: ownership.NewClient(baseURL, "svc-token"),
	})
}

// wireCommerceClient registers the P4 commission backend as a fusion-commerce
// client pointed at the given stub server URL.
func (f *fixture) wireCommerceClient(baseURL string) {
	f.t.Helper()
	f.svc.SetCommercialBackends(CommercialBackends{
		Commerce: commerce.NewClient(baseURL, "svc-token"),
	})
}

// Every commercial method must be registered after normal construction and
// fail closed (-32000) with its pinned message when the backend is absent.
func TestCommercialMethodsFailClosedWithoutBackends(t *testing.T) {
	f := newFixture(t)
	sock, stop := f.startServer()
	defer stop()
	methods := []string{
		"policy.publish", "policy.authorize", "policy.purge",
		"commercial.bid", "commercial.delivery", "commercial.external_action",
		"commercial.transition", "commercial.freeze", "commercial.register_production",
		"production.start", "production.lookup", "production.cancel", "production.capability",
		"operation.reserve", "operation.get", "operation.preflight", "operation.begin_dispatch",
		"operation.mark_dispatch_lost", "operation.record_preview", "operation.abandon_preview",
		"operation.begin_manual_handoff", "operation.reconcile", "operation.expire_reviews",
		"compliance.scan", "compliance.approve", "compliance.recheck",
		"evidence.publish", "evidence.recover",
		"ownership.declare", "ownership.get",
		"commission.quote", "commission.bind",
		"ledger.ensure_pool", "ledger.reserve", "ledger.available", "ledger.settle",
		"ledger.release", "ledger.fx_record", "ledger.fx_resolve", "ledger.payment_fact",
		"pilot.import", "pilot.labor", "business.report",
	}
	for _, m := range methods {
		env := roundTrip(t, sock, `{"id":1,"method":"`+m+`","params":{}}`)
		errObj, ok := env["error"].(map[string]any)
		if !ok {
			t.Fatalf("%s: want error, got %v", m, env)
		}
		if code, _ := errObj["code"].(float64); code != -32000 {
			t.Fatalf("%s: want -32000 fail-closed, got %v (%v)", m, errObj["code"], errObj["message"])
		}
	}
}

// Unknown params fail with -32602 (decodeParams is strict).
func TestCommercialUnknownParamRejected(t *testing.T) {
	f := newFixture(t)
	f.wireCommercialBackends()
	sock, stop := f.startServer()
	defer stop()
	env := roundTrip(t, sock, `{"id":1,"method":"ledger.available","params":{"tenant_id":"t1","kind":"acquisition","asset":"usd","period_id":"2026-12","bogus":1}}`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("want error, got %v", env)
	}
	if code, _ := errObj["code"].(float64); code != -32602 {
		t.Fatalf("want -32602, got %v", errObj)
	}
}

// Happy path across policy publish/authorize and a typed commercial
// idempotency conflict.
func TestPolicyPublishAuthorizeAndCommercialConflict(t *testing.T) {
	f := newFixture(t)
	f.wireCommercialBackends()
	sock, stop := f.startServer()
	defer stop()
	policy := `{"id":1,"method":"policy.publish","params":{"expected_previous":0,"draft":{"tenant_id":"t1","platform":"freelancer","account_id":"acc-1","channel":"web","action":"bid.submit","version":1,"mode":"manual","evidence_ref":"ev-1","retention_days":30,"expires_at":4102444800,"reviewed_by":"op","reviewed_at":1000}}}`
	env := roundTrip(t, sock, policy)
	res, ok := env["result"].(map[string]any)
	if !ok {
		t.Fatalf("policy.publish failed: %v", env)
	}
	if res["version"].(float64) != 1 {
		t.Fatalf("published version: %v", res)
	}
	env = roundTrip(t, sock, `{"id":2,"method":"policy.authorize","params":{"tenant_id":"t1","platform":"freelancer","account_id":"acc-1","channel":"web","action":"bid.submit","version":1,"now":"2026-12-24T00:00:00Z"}}`)
	if _, ok := env["result"]; !ok {
		t.Fatalf("policy.authorize failed: %v", env)
	}
	// Two bids with the same idempotency key and different input is a typed
	// conflict, fail visible.
	bid := `{"id":3,"method":"commercial.bid","params":{"tenant_id":"t1","actor":"op","idempotency_key":"k1","now":"2026-12-24T00:00:00Z","id":"b1","opportunity_id":"o1","account_id":"acc-1","platform":"freelancer"}}`
	if env = roundTrip(t, sock, bid); env["result"] == nil {
		t.Fatalf("first bid failed: %v", env)
	}
	env = roundTrip(t, sock, `{"id":4,"method":"commercial.bid","params":{"tenant_id":"t1","actor":"op","idempotency_key":"k1","now":"2026-12-24T00:00:00Z","id":"b2","opportunity_id":"o1","account_id":"acc-1","platform":"freelancer"}}`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("conflicting bid must fail visible: %v", env)
	}
	msg, _ := errObj["message"].(string)
	if msg == "" {
		t.Fatalf("conflict message empty: %v", errObj)
	}
}

// Ledger pools charge only the charging tenant (the ownership tenant-scoping
// leg retired with the P5 cutover — scoping now lives in fusion-identity).
func TestTenantScopingAcrossCommercialSurfaces(t *testing.T) {
	f := newFixture(t)
	f.wireCommercialBackends()
	ctx := context.Background()
	// Ledger: t1 reserves, t2 still sees the full limit.
	led := ledger.New(f.st)
	if err := led.EnsurePool(ctx, ledger.PoolRef{Kind: "acquisition", Asset: "usd", PeriodID: "2026-12", LimitUSDMinor: 100000}, time.Now()); err != nil {
		t.Fatalf("ensure pool: %v", err)
	}
	if _, err := f.svc.ledgerReserve(mustJSON(t, map[string]any{
		"tenant_id": "t1", "operation_id": "op-1",
		"pool": map[string]any{"kind": "acquisition", "asset": "usd", "period_id": "2026-12", "limit_usd_minor": 100000},
		"legs": []any{map[string]any{"asset": "usd", "unit_kind": "usd_minor", "reserved_units": 1100}},
		"now":  time.Now().UTC().Format(time.RFC3339),
	})); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	avail, err := led.Available(ctx, "t2", ledger.PoolRef{Kind: "acquisition", Asset: "usd", PeriodID: "2026-12"})
	if err != nil {
		t.Fatalf("available t2: %v", err)
	}
	if avail != 100000 {
		t.Fatalf("tenant scoping broken: t2 sees %d", avail)
	}
	if avail, _ = led.Available(ctx, "t1", ledger.PoolRef{Kind: "acquisition", Asset: "usd", PeriodID: "2026-12"}); avail != 100000-1100 {
		t.Fatalf("t1 availability: %d", avail)
	}
}

// business.report returns the aggregated window; pilot.import feeds it.
func TestPilotImportAndBusinessReport(t *testing.T) {
	f := newFixture(t)
	f.wireCommercialBackends()
	sock, stop := f.startServer()
	defer stop()
	line := `{"event_id":"e1","kind":"first_seen","opportunity_key":"opp-1","source":"freelancer","occurred_at":1000,"amount_minor":0,"currency":"USD"}`
	env := roundTrip(t, sock, `{"id":1,"method":"pilot.import","params":{"tenant_id":"t1","lines":["`+jsonEscape(line)+`"]}}`)
	if _, ok := env["result"]; !ok {
		t.Fatalf("pilot.import failed: %v", env)
	}
	env = roundTrip(t, sock, `{"id":2,"method":"business.report","params":{"tenant_id":"t1","from":0,"to":5000}}`)
	res, ok := env["result"].(map[string]any)
	if !ok {
		t.Fatalf("business.report failed: %v", env)
	}
	if res["tenant_id"] != "t1" {
		t.Fatalf("report tenant: %v", res)
	}
	stages, _ := res["stages"].(map[string]any)
	if stages["first_seen"].(float64) != 1 {
		t.Fatalf("stages: %v", stages)
	}
}

func jsonEscape(s string) string {
	b, _ := json.Marshal(s)
	return string(b[1 : len(b)-1])
}

// compliance.recheck must accept the same wire artifact shape (content_b64)
// as compliance.scan; ArtifactInput.Content is json:"-" so a naive decode
// rejects the documented shape with -32602.
func TestComplianceRecheckWireArtifacts(t *testing.T) {
	f := newFixture(t)
	f.wireCommercialBackends()
	sock, stop := f.startServer()
	defer stop()
	scanParams := `{"tenant_id":"t1","action":"submit","target":"https://example.com/job/1","policy_version":"pol-1","approved_slots":[],"observed_slots":[],"artifacts":[{"name":"proposal.md","content_b64":"dW5saW1pdGVkIHJldmlzaW9ucyBpbmNsdWRlZA=="}]}`
	env := roundTrip(t, sock, `{"id":1,"method":"compliance.scan","params":`+scanParams+`}`)
	res, ok := env["result"].(map[string]any)
	if !ok {
		t.Fatalf("scan failed: %v", env)
	}
	if res["decision"] != "review" {
		t.Fatalf("want review, got %v", res["decision"])
	}
	hash, _ := res["payload_hash"].(string)
	env = roundTrip(t, sock, `{"id":2,"method":"compliance.approve","params":{"tenant_id":"t1","action":"submit","target":"https://example.com/job/1","payload_hash":"`+hash+`","policy_version":"pol-1","rules_version":"`+res["rules_version"].(string)+`","decision":"review","current_review_ids":[],"actor":"op","valid_until":4102444800}}`)
	if env["result"] == nil {
		t.Fatalf("approve failed: %v", env)
	}
	env = roundTrip(t, sock, `{"id":3,"method":"compliance.recheck","params":{"tenant_id":"t1","action":"submit","target":"https://example.com/job/1","scan":`+scanParams+`}}`)
	rres, ok := env["result"].(map[string]any)
	if !ok {
		t.Fatalf("recheck failed: %v", env)
	}
	if rres["decision"] != "review" {
		// Review verdict with zero acknowledged reviews stays review; the
		// point is that the wire artifact decoded at all.
		t.Fatalf("want review after recheck (no acks), got %v", rres["decision"])
	}
}
