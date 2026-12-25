package accesspolicy

import (
	"context"
	"errors"
	"testing"
	"time"
)

func loopbackBackend(id string) Backend {
	return Backend{ID: id, URL: "http://127.0.0.1:11434", Capabilities: []string{"no_cache", "no_persistent_kv", "no_prefix_reuse"}, Verified: true, CapabilitiesSet: true}
}

func cloudBackend(id string) Backend {
	return Backend{ID: id, URL: "https://provider.invalid", Capabilities: []string{"no_cache", "no_persistent_kv", "no_prefix_reuse"}, Verified: true, CapabilitiesSet: true}
}

func TestIntersectNoLLMNarrowsInheritedScope(t *testing.T) {
	svc, _ := newService(t)
	got, err := svc.Intersect(ModelScope{AllowedBackends: []Backend{cloudBackend("cloud")}}, ModelScope{NoLLM: true})
	if err != nil {
		t.Fatal(err)
	}
	if !got.NoLLM || len(got.AllowedBackends) != 0 {
		t.Fatalf("no_llm intersection=%+v", got)
	}
	if _, err := svc.AuthorizeModel(context.Background(), got, time.Unix(100, 0)); !errors.Is(err, ErrGatewayUnverified) {
		t.Fatalf("no_llm authorization error=%v, want dispatch block", err)
	}
}

func TestIntersectRequiresExplicitBackendIntersection(t *testing.T) {
	svc, _ := newService(t)
	got, err := svc.Intersect(
		ModelScope{AllowedBackends: []Backend{cloudBackend("a"), cloudBackend("b")}},
		ModelScope{AllowedBackends: []Backend{cloudBackend("b"), cloudBackend("c")}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.AllowedBackends) != 1 || got.AllowedBackends[0].ID != "b" {
		t.Fatalf("backend intersection=%+v, want only b", got.AllowedBackends)
	}
	if _, err := svc.Intersect(ModelScope{}, ModelScope{AllowedBackends: []Backend{cloudBackend("a")}}); err == nil {
		t.Fatal("empty parent backend scope inherited a child backend")
	}
	if _, err := svc.Intersect(ModelScope{AllowedBackends: []Backend{cloudBackend("a")}}, ModelScope{AllowedBackends: []Backend{cloudBackend("b")}}); err == nil {
		t.Fatal("disjoint backend scope accepted")
	}
}

func TestLoopbackScopeRejectsLANAndCloudEndpoints(t *testing.T) {
	svc, _ := newService(t)
	for _, rawURL := range []string{"https://provider.invalid", "http://192.168.1.8:11434", "http://localhost.evil.invalid", "http://127.0.0.1.evil.invalid", "http://[::2]", "file:///tmp/model"} {
		scope := ModelScope{LocalOnly: true, RequireLoopback: true, AllowedBackends: []Backend{{ID: "local", URL: rawURL, Capabilities: []string{}, Verified: true, CapabilitiesSet: true}}}
		if _, err := svc.Intersect(scope, scope); err == nil {
			t.Errorf("non-loopback backend %q accepted", rawURL)
		}
	}
	scope := ModelScope{LocalOnly: true, RequireLoopback: true, AllowedBackends: []Backend{loopbackBackend("mlx")}}
	got, err := svc.Intersect(scope, scope)
	if err != nil {
		t.Fatal(err)
	}
	if !got.LocalOnly || !got.RequireLoopback || len(got.AllowedBackends) != 1 {
		t.Fatalf("loopback intersection=%+v", got)
	}
}

func TestNoCacheRequiresVerifiedCapabilities(t *testing.T) {
	svc, _ := newService(t)
	unknown := loopbackBackend("mlx")
	unknown.CapabilitiesSet = false
	unknown.Capabilities = nil
	scope := ModelScope{NoCache: true, AllowedBackends: []Backend{unknown}}
	if _, err := svc.Intersect(scope, scope); !errors.Is(err, ErrUnknownCapability) {
		t.Fatalf("unknown cache capabilities error=%v", err)
	}
	missing := loopbackBackend("mlx")
	missing.Capabilities = []string{"no_cache"}
	scope.AllowedBackends = []Backend{missing}
	if _, err := svc.Intersect(scope, scope); !errors.Is(err, ErrUnknownCapability) {
		t.Fatalf("incomplete cache capabilities error=%v", err)
	}
	unverified := loopbackBackend("mlx")
	unverified.Verified = false
	scope.AllowedBackends = []Backend{unverified}
	if _, err := svc.Intersect(scope, scope); !errors.Is(err, ErrUnknownCapability) {
		t.Fatalf("unverified capabilities error=%v", err)
	}
}

func TestNoCacheIntersectionIsMonotonic(t *testing.T) {
	svc, _ := newService(t)
	got, err := svc.Intersect(ModelScope{AllowedBackends: []Backend{loopbackBackend("mlx")}}, ModelScope{NoCache: true, AllowedBackends: []Backend{loopbackBackend("mlx")}})
	if err != nil {
		t.Fatal(err)
	}
	if !got.NoCache {
		t.Fatal("no_cache constraint was lost in intersection")
	}
}

func TestGatewayProofRequiredBeforeModelUse(t *testing.T) {
	svc, _ := newService(t)
	scope := ModelScope{AllowedBackends: []Backend{loopbackBackend("mlx")}}
	if _, err := svc.AuthorizeModel(context.Background(), scope, time.Unix(1000, 0)); !errors.Is(err, ErrGatewayUnverified) {
		t.Fatalf("unproven gateway error=%v", err)
	}
	scope.GatewayProofRef = "gateway/proof-1"
	scope.GatewayExpiresAt = 1000
	if _, err := svc.AuthorizeModel(context.Background(), scope, time.Unix(1000, 0)); !errors.Is(err, ErrGatewayUnverified) {
		t.Fatalf("expired gateway proof error=%v", err)
	}
	scope.GatewayExpiresAt = 1001
	if _, err := svc.AuthorizeModel(context.Background(), scope, time.Unix(1000, 0)); !errors.Is(err, ErrGatewayUnverified) {
		t.Fatalf("caller-supplied gateway proof error=%v, want trusted-verification block", err)
	}
}

func TestAuthorizeModelRejectsForgedAndRewrittenProofs(t *testing.T) {
	svc, _ := newService(t)
	base := ModelScope{
		AllowedBackends:  []Backend{loopbackBackend("mlx")},
		GatewayProofRef:  "attacker/labels-are-not-proof",
		GatewayExpiresAt: 2000,
	}
	for name, mutate := range map[string]func(*ModelScope){
		"forged flags": func(scope *ModelScope) {
			scope.AllowedBackends[0].Verified = true
			scope.AllowedBackends[0].CapabilitiesSet = true
		},
		"removed capabilities": func(scope *ModelScope) {
			scope.AllowedBackends[0].Capabilities = nil
			scope.AllowedBackends[0].CapabilitiesSet = false
		},
		"rewritten capability": func(scope *ModelScope) {
			scope.AllowedBackends[0].Capabilities[0] = "cross_tenant_cache"
		},
		"cloud retry": func(scope *ModelScope) {
			scope.AllowedBackends = append(scope.AllowedBackends, cloudBackend("fallback"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			scope := base
			scope.AllowedBackends = append([]Backend(nil), base.AllowedBackends...)
			scope.AllowedBackends[0].Capabilities = append([]string(nil), base.AllowedBackends[0].Capabilities...)
			mutate(&scope)
			for attempt := 0; attempt < 2; attempt++ {
				if _, err := svc.AuthorizeModel(context.Background(), scope, time.Unix(1000, 0)); !errors.Is(err, ErrGatewayUnverified) {
					t.Fatalf("attempt %d authorization error=%v, want fail-closed gateway verification", attempt, err)
				}
			}
		})
	}
}

func TestNoLLMRejectsBackendsEvenWithGatewayProof(t *testing.T) {
	svc, _ := newService(t)
	scope := ModelScope{NoLLM: true, AllowedBackends: []Backend{loopbackBackend("mlx")}, GatewayProofRef: "proof", GatewayExpiresAt: 2000}
	if _, err := svc.AuthorizeModel(context.Background(), scope, time.Unix(1000, 0)); !errors.Is(err, ErrGatewayUnverified) {
		t.Fatalf("no_llm scope error=%v", err)
	}
}
