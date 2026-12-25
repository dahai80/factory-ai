package rpc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/ownership"
)

// stubIdentity spins a minimal fusion-identity ownership surface: declare
// with monotonic epoch floor per ref (409 on regression) and get with the
// structured ownership_missing state. It asserts the bearer service token.
func stubIdentity(t *testing.T) *httptest.Server {
	t.Helper()
	floors := map[string]int64{}
	owners := map[string]string{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/ownership/declare", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer svc-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"detail":"invalid service token"}`))
			return
		}
		var req ownership.DeclareRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.TenantID == "ghost" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"unknown tenant ghost"}`))
			return
		}
		if floor := floors[req.ResourceRef]; req.Epoch <= floor {
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": "epoch_below_floor", "resource_ref": req.ResourceRef,
				"epoch": req.Epoch, "floor": floor,
			})
			return
		}
		floors[req.ResourceRef] = req.Epoch
		owners[req.ResourceRef] = req.TenantID
		_ = json.NewEncoder(w).Encode(map[string]any{
			"declared": true, "owner_tenant": req.TenantID,
			"resource_type": req.ResourceType, "resource_ref": req.ResourceRef,
			"epoch": req.Epoch, "floor": req.Epoch,
		})
	})
	mux.HandleFunc("GET /v1/ownership/get", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer svc-token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"detail":"invalid service token"}`))
			return
		}
		ref := r.URL.Query().Get("resource_ref")
		if owner, ok := owners[ref]; ok {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"declared": true, "owner_tenant": owner,
				"resource_type": "account", "resource_ref": ref,
				"epoch": floors[ref], "floor": floors[ref],
			})
			return
		}
		// Structured missing state: HTTP 200, never a transport error.
		_ = json.NewEncoder(w).Encode(map[string]any{
			"declared": false, "error": "ownership_missing",
			"resource_ref": ref, "floor": floors[ref],
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// TestOwnershipDeclareAndGetContract pins the P5 wire contract end to end:
// declare ok, epoch regression is the typed epoch_below_floor failure with
// the persisted floor, get returns the declaration, and a missing resource
// is the structured ownership_missing RESULT (not a -32000 transport error —
// the recorded red-team defect).
func TestOwnershipDeclareAndGetContract(t *testing.T) {
	f := newFixture(t)
	srv := stubIdentity(t)
	f.wireOwnershipClient(srv.URL)
	sock, stop := f.startServer()
	defer stop()

	env := roundTrip(t, sock, `{"id":1,"method":"ownership.declare","params":{"tenant_id":"t1","resource_type":"account","resource_ref":"acc-1","epoch":7}}`)
	res, ok := env["result"].(map[string]any)
	if !ok {
		t.Fatalf("declare failed: %v", env)
	}
	if res["declared"] != true || res["owner_tenant"] != "t1" || res["epoch"].(float64) != 7 || res["floor"].(float64) != 7 {
		t.Fatalf("declare result: %v", res)
	}

	// Epoch regression: typed failure naming the floor.
	env = roundTrip(t, sock, `{"id":2,"method":"ownership.declare","params":{"tenant_id":"t1","resource_type":"account","resource_ref":"acc-1","epoch":3}}`)
	errObj, ok := env["error"].(map[string]any)
	if !ok {
		t.Fatalf("regression must fail: %v", env)
	}
	msg, _ := errObj["message"].(string)
	if !containsStr(msg, "below floor 7") {
		t.Fatalf("regression error must name the floor, got: %s", msg)
	}

	// Get: declared resource.
	env = roundTrip(t, sock, `{"id":3,"method":"ownership.get","params":{"resource_ref":"acc-1"}}`)
	res, ok = env["result"].(map[string]any)
	if !ok {
		t.Fatalf("get failed: %v", env)
	}
	if res["declared"] != true || res["owner_tenant"] != "t1" {
		t.Fatalf("get result: %v", res)
	}

	// Get: missing resource is the structured ownership_missing state, HTTP
	// 200 semantics (JSON-RPC success), never an error envelope.
	env = roundTrip(t, sock, `{"id":4,"method":"ownership.get","params":{"resource_ref":"acc-never"}}`)
	res, ok = env["result"].(map[string]any)
	if !ok {
		t.Fatalf("missing resource must be a structured result, got error: %v", env)
	}
	if res["declared"] != false || res["error"] != "ownership_missing" {
		t.Fatalf("structured missing shape: %v", res)
	}

	// Unknown tenant: typed failure, not a crash.
	env = roundTrip(t, sock, `{"id":5,"method":"ownership.declare","params":{"tenant_id":"ghost","resource_type":"account","resource_ref":"acc-2","epoch":1}}`)
	if env["error"] == nil {
		t.Fatalf("unknown tenant must fail: %v", env)
	}

	// Params validation: empty resource_ref is -32602.
	env = roundTrip(t, sock, `{"id":6,"method":"ownership.get","params":{}}`)
	if code, _ := env["error"].(map[string]any)["code"].(float64); code != -32602 {
		t.Fatalf("empty resource_ref: want -32602, got %v", env)
	}
}

// Retired lease-lifecycle verbs are gone from the method map: -32601, not a
// silent alias to the identity surface.
func TestOwnershipRetiredVerbsUnregistered(t *testing.T) {
	f := newFixture(t)
	srv := stubIdentity(t)
	f.wireOwnershipClient(srv.URL)
	sock, stop := f.startServer()
	defer stop()
	for _, m := range []string{
		"ownership.issue", "ownership.renew", "ownership.revoke", "ownership.quarantine",
		"ownership.reset", "ownership.begin_drain", "ownership.authorize",
		"ownership.cutover_step", "ownership.cutover_complete", "ownership.cutover_compare",
		"ownership.rollback",
	} {
		env := roundTrip(t, sock, `{"id":1,"method":"`+m+`","params":{}}`)
		if code, _ := env["error"].(map[string]any)["code"].(float64); code != -32601 {
			t.Fatalf("%s: retired verb must be -32601, got %v", m, env)
		}
	}
}

// The client maps the identity error surface without the RPC layer: 409
// epoch_below_floor types to *EpochBelowFloorError, 401 is a token failure.
func TestOwnershipClientErrorMapping(t *testing.T) {
	srv := stubIdentity(t)
	c := ownership.NewClient(srv.URL, "svc-token")
	ctx := context.Background()

	if _, err := c.Declare(ctx, ownership.DeclareRequest{TenantID: "t1", ResourceType: "account", ResourceRef: "x-1", Epoch: 5}); err != nil {
		t.Fatalf("declare: %v", err)
	}
	_, err := c.Declare(ctx, ownership.DeclareRequest{TenantID: "t1", ResourceType: "account", ResourceRef: "x-1", Epoch: 2})
	below, ok := err.(*ownership.EpochBelowFloorError)
	if !ok {
		t.Fatalf("regression must type to EpochBelowFloorError, got %T: %v", err, err)
	}
	if below.Floor != 5 || below.Epoch != 2 {
		t.Fatalf("typed error fields: %+v", below)
	}

	bad := ownership.NewClient(srv.URL, "wrong-token")
	if _, err := bad.Get(ctx, "x-1"); err == nil || !containsStr(err.Error(), "401") {
		t.Fatalf("bad token must surface 401, got %v", err)
	}

	res, err := c.Get(ctx, "x-missing")
	if err != nil {
		t.Fatalf("structured missing must not error: %v", err)
	}
	if !res.Missing() {
		t.Fatalf("want structured missing, got %+v", res)
	}
	if res.Floor != 0 {
		t.Fatalf("missing floor: %+v", res)
	}
}

func containsStr(s, sub string) bool {
	return strings.Contains(s, sub)
}
