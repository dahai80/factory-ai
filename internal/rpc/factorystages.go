package rpc

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strings"
)

// The factory stage REST surface (issue #30): the cowork factory_ring live
// mode posts `{"payload": {...}}` to `/v1/factory/stages/{stage}` and treats
// any non-2xx as a fail-visible stage error. This adapter is a PURE
// translation layer — every request is re-issued internally as the mapped
// JSON-RPC method through processLine, so validation, fail-closed semantics,
// and numeric error codes are the daemon's own. No business logic lives here.
//
// Stage mapping (pipeline.yaml S0..S5):
//
//	scout   -> lead.list                    (read-only; ingestion stays with the email poller)
//	admit   -> typed 422                    (material admission delegates to fusion-guard via guard_url)
//	bid     -> run.dispatch {stage: "S1"}   (quote/award stage; G1 HITL sits ring-side)
//	build   -> run.dispatch {stage: "S2"}   (delivery plan)
//	deliver -> run.dispatch {stage: "S3"}   (acceptance pack)
//	accept  -> run.dispatch {stage: "S4"}   (validation)
//	watch   -> project.get / project.list   (read-only)
//
// Dispatch stages require payload.project_id; the state machine itself is
// never advanced here — project.transition stays the only mutation path.

const factoryStagePathPrefix = "/v1/factory/stages/"

type factoryStageCall struct {
	method string
	params map[string]any
}

// factoryStageRequest maps a ring stage plus the caller payload to the
// internal JSON-RPC call. ok=false means the stage is not executable here
// and status/message carry the typed failure.
func factoryStageRequest(stage string, payload map[string]any) (factoryStageCall, bool, int, string) {
	projectID, _ := payload["project_id"].(string)
	switch stage {
	case "scout":
		return factoryStageCall{method: "lead.list"}, true, 0, ""
	case "admit":
		// Material admission delegates to the guard daemon. The proxy path
		// lives in handleFactoryStage (guard backend wired); this branch only
		// serves the no-guard refusal — typed and actionable.
		return factoryStageCall{}, false, http.StatusUnprocessableEntity,
			"stage 'admit' delegates to fusion-guard: set the guard_url param (or FUSION_GUARD_URL env) for the admit stage; factory-ai does not own material admission"
	case "bid", "build", "deliver", "accept":
		smStage := map[string]string{"bid": "S1", "build": "S2", "deliver": "S3", "accept": "S4"}[stage]
		if strings.TrimSpace(projectID) == "" {
			return factoryStageCall{}, false, http.StatusUnprocessableEntity,
				"stage '" + stage + "' requires payload.project_id (factory-ai project id, ai-XXXX)"
		}
		return factoryStageCall{method: "run.dispatch", params: map[string]any{"project_id": projectID, "stage": smStage}}, true, 0, ""
	case "watch":
		if strings.TrimSpace(projectID) != "" {
			return factoryStageCall{method: "project.get", params: map[string]any{"project_id": projectID}}, true, 0, ""
		}
		return factoryStageCall{method: "project.list"}, true, 0, ""
	default:
		return factoryStageCall{}, false, http.StatusNotFound,
			"unknown factory stage '" + stage + "' (known: scout admit bid build deliver accept watch)"
	}
}

// httpStatusForCode maps a JSON-RPC numeric error code to the REST status the
// ring treats as fail-visible.
func httpStatusForCode(code int) int {
	switch code {
	case -32602, -32601:
		return http.StatusUnprocessableEntity
	case -32000:
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}

// handleFactoryStage serves one POST /v1/factory/stages/{stage} round trip.
// body is the ALREADY-READ request body (HTTPHandler consumes it once before
// path dispatch — a second r.Body read would see EOF and silently treat every
// request as an empty payload).
func handleFactoryStage(s *Service, w http.ResponseWriter, stage string, body []byte) {
	var wrapper struct {
		Payload map[string]any `json:"payload"`
	}
	if len(strings.TrimSpace(string(body))) > 0 {
		if jerr := json.Unmarshal(body, &wrapper); jerr != nil {
			log.Printf("rpc: factory stage %s decode body: %v", stage, jerr)
			writeFactoryStageJSON(w, http.StatusBadRequest, map[string]any{"error": "request body must be JSON: {\"payload\": {...}}"})
			return
		}
	}
	if stage == "admit" && s.backends.Compliance != nil {
		handleAdmitProxy(s, w, wrapper.Payload)
		return
	}
	call, ok, status, msg := factoryStageRequest(stage, wrapper.Payload)
	if !ok {
		log.Printf("rpc: factory stage %s refused: %s", stage, msg)
		writeFactoryStageJSON(w, status, map[string]any{"error": msg})
		return
	}
	rawParams, perr := json.Marshal(call.params)
	if perr != nil {
		log.Printf("rpc: factory stage %s marshal params: %v", stage, perr)
		writeFactoryStageJSON(w, http.StatusInternalServerError, map[string]any{"error": "internal request encoding failure"})
		return
	}
	req, rerr := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  call.method,
		"params":  json.RawMessage(rawParams),
	})
	if rerr != nil {
		log.Printf("rpc: factory stage %s marshal request: %v", stage, rerr)
		writeFactoryStageJSON(w, http.StatusInternalServerError, map[string]any{"error": "internal request encoding failure"})
		return
	}
	resp := s.processLine(req)
	if resp.Error != nil {
		log.Printf("rpc: factory stage %s rpc %s failed: code=%d msg=%s", stage, call.method, resp.Error.Code, resp.Error.Message)
		writeFactoryStageJSON(w, httpStatusForCode(resp.Error.Code), map[string]any{"error": resp.Error.Message, "code": resp.Error.Code})
		return
	}
	log.Printf("rpc: factory stage %s ok via %s", stage, call.method)
	writeFactoryStageJSON(w, http.StatusOK, map[string]any{"stage": stage, "ok": true, "result": resp.Result})
}

func writeFactoryStageJSON(w http.ResponseWriter, status int, v any) {
	out, err := json.Marshal(v)
	if err != nil {
		log.Printf("rpc: factory stage marshal response: %v", err)
		http.Error(w, "factory-ai: internal response encoding failure", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if _, werr := w.Write(out); werr != nil {
		log.Printf("rpc: factory stage write response: %v", werr)
	}
}

// handleAdmitProxy serves the admit stage through the guard daemon's
// guard.admit.material UDS method (single admission authority, guard#62).
// blocked_scope and transport failure are both fail-visible non-2xx.
func handleAdmitProxy(s *Service, w http.ResponseWriter, payload map[string]any) {
	tenantID, _ := payload["tenant_id"].(string)
	if strings.TrimSpace(tenantID) == "" {
		tenantID = "default"
	}
	source, _ := payload["source"].(string)
	kind, _ := payload["kind"].(string)
	var facts json.RawMessage
	if raw, present := payload["facts"]; present {
		facts, _ = json.Marshal(raw)
	}
	dec, err := s.backends.Compliance.AdmitMaterial(context.Background(), tenantID, source, kind, facts)
	if err != nil {
		log.Printf("rpc: factory stage admit guard proxy failed: %v", err)
		writeFactoryStageJSON(w, http.StatusBadGateway, map[string]any{
			"error": "stage 'admit': guard daemon unreachable: " + err.Error(),
		})
		return
	}
	if dec.Decision != "admitted" && dec.Decision != "admit" {
		log.Printf("rpc: factory stage admit blocked decision=%s reason=%s", dec.Decision, dec.Reason)
		writeFactoryStageJSON(w, http.StatusUnprocessableEntity, map[string]any{
			"error":    "stage 'admit' blocked by fusion-guard",
			"decision": dec.Decision,
			"reason":   dec.Reason,
		})
		return
	}
	log.Printf("rpc: factory stage admit ok via guard.admit.material")
	writeFactoryStageJSON(w, http.StatusOK, map[string]any{
		"stage": "admit", "ok": true,
		"result": map[string]any{"decision": dec.Decision, "reason": dec.Reason},
	})
}
