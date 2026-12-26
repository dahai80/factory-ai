package rpc

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/compliance"
	"github.com/dahai80/factory-ai/internal/compliance/testguard"
)

func factoryStagePost(t *testing.T, s *Service, stage string, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, factoryStagePathPrefix+stage, bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	HTTPHandler(s).ServeHTTP(rec, req)
	return rec
}

func TestFactoryStageScoutListsLeads(t *testing.T) {
	f := newFixture(t)
	rec := factoryStagePost(t, f.svc, "scout", `{"payload":{}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Stage  string `json:"stage"`
		OK     bool   `json:"ok"`
		Result []struct {
			ID string `json:"id"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.Stage != "scout" || !out.OK || len(out.Result) != 1 || out.Result[0].ID != f.leadID {
		t.Fatalf("out = %+v want lead %s", out, f.leadID)
	}
}

func TestFactoryStageAdmitRefusesWithGuardPointer(t *testing.T) {
	f := newFixture(t)
	rec := factoryStagePost(t, f.svc, "admit", `{"payload":{}}`)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "fusion-guard") || !strings.Contains(rec.Body.String(), "guard_url") {
		t.Fatalf("body lacks guard pointer: %s", rec.Body.String())
	}
}

func TestFactoryStageDispatchRequiresProjectID(t *testing.T) {
	f := newFixture(t)
	for _, stage := range []string{"bid", "build", "deliver", "accept"} {
		rec := factoryStagePost(t, f.svc, stage, `{"payload":{}}`)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Fatalf("%s status = %d, body %s", stage, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "project_id") {
			t.Fatalf("%s body lacks project_id hint: %s", stage, rec.Body.String())
		}
	}
}

func TestFactoryStageUnknownStage404(t *testing.T) {
	f := newFixture(t)
	rec := factoryStagePost(t, f.svc, "teleport", `{"payload":{}}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
}

func TestFactoryStageBadBody400(t *testing.T) {
	f := newFixture(t)
	rec := factoryStagePost(t, f.svc, "scout", `not json`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
}

func TestFactoryStageWatchProjectList(t *testing.T) {
	f := newFixture(t)
	rec := factoryStagePost(t, f.svc, "watch", `{}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	var out struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || !out.OK {
		t.Fatalf("out = %+v err=%v", out, err)
	}
}

func TestFactoryStageJSONRPCPlaneUnaffected(t *testing.T) {
	f := newFixture(t)
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(`{"jsonrpc":"2.0","id":7,"method":"rpc.hello"}`))
	rec := httptest.NewRecorder()
	HTTPHandler(f.svc).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var env struct {
		Result struct {
			Name string `json:"name"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if env.Result.Name != "factory-ai" {
		t.Fatalf("hello result = %+v", env.Result)
	}
}

func TestFactoryStageAdmitProxiesGuardAdmitted(t *testing.T) {
	f := newFixture(t)
	stub, err := testguard.Start(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stub.Close)
	f.svc.backends.Compliance = compliance.NewClient(stub.SockPath)
	rec := factoryStagePost(t, f.svc, "admit", `{"payload":{"facts":{"model_scope":"standard"}}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	var out struct {
		OK     bool `json:"ok"`
		Result struct {
			Decision string `json:"decision"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !out.OK || out.Result.Decision != "admitted" {
		t.Fatalf("out = %+v", out)
	}
}

func TestFactoryStageAdmitProxiesGuardBlocked(t *testing.T) {
	f := newFixture(t)
	stub, err := testguard.Start(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stub.Close)
	f.svc.backends.Compliance = compliance.NewClient(stub.SockPath)
	rec := factoryStagePost(t, f.svc, "admit", `{"payload":{"facts":{}}}`)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "blocked_scope") || !strings.Contains(rec.Body.String(), "unknown_scope") {
		t.Fatalf("body lacks guard verdict: %s", rec.Body.String())
	}
}
