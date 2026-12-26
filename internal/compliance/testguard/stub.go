// Package testguard provides a stub fusion-guard UDS daemon for tests of
// the compliance client cutover: it speaks the guard.compliance.* wire
// contract (newline-delimited JSON-RPC 2.0) with a deterministic
// rules-light scanner — enough to exercise payload-hash stability, the
// approve/recheck acknowledgement diff, and the latest_pass fail-closed
// path. It is test scaffolding, NOT the real guard engine.
package testguard

import (
	"bufio"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Stub is one running stub guard listening on a private UDS socket.
type Stub struct {
	SockPath string

	mu        sync.Mutex
	scans     map[string]scanRow  // key tenant|action|target|payload
	approvals map[string]approval // key tenant|action|target|payload
	ln        net.Listener
	wg        sync.WaitGroup
	done      chan struct{}
}

type scanRow struct {
	decision string
	policy   string
	rules    string
}

type approval struct {
	acks       []string
	validUntil int64
	policy     string
	rules      string
	actor      string
	decision   string
}

// Start boots the stub on a fresh socket under t.TempDir().
func Start(tempDir string) (*Stub, error) {
	_ = tempDir
	// The socket lives directly under /tmp (NOT the caller's per-test temp
	// dir): macOS caps sun_path at 104 chars and test dirs overflow it.
	sock := filepath.Join("/tmp", fmt.Sprintf("fguard-stub-%d-%d.sock", os.Getpid(), time.Now().UnixNano()))
	ln, err := net.Listen("unix", sock)
	if err != nil {
		return nil, err
	}
	s := &Stub{
		SockPath:  sock,
		scans:     map[string]scanRow{},
		approvals: map[string]approval{},
		ln:        ln,
		done:      make(chan struct{}),
	}
	s.wg.Add(1)
	go s.serve()
	return s, nil
}

// Close stops the listener and drains connections.
func (s *Stub) Close() {
	_ = s.ln.Close()
	close(s.done)
	s.wg.Wait()
	_ = os.Remove(s.SockPath)
}

func (s *Stub) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer conn.Close()
			for {
				line, err := bufio.NewReader(conn).ReadString('\n')
				if err != nil {
					return
				}
				resp := s.handle(line)
				if _, err := conn.Write(append(resp, '\n')); err != nil {
					return
				}
			}
		}()
	}
}

func (s *Stub) handle(line string) []byte {
	var req struct {
		ID     int             `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal([]byte(line), &req); err != nil {
		return errResp(req.ID, -32600, "invalid request")
	}
	var params map[string]any
	_ = json.Unmarshal(req.Params, &params)
	tenant, _ := params["tenant_id"].(string)
	switch req.Method {
	case "guard.compliance.scan":
		v, code, msg := s.scan(tenant, params)
		if code != 0 {
			return errResp(req.ID, code, msg)
		}
		return okResp(req.ID, v)
	case "guard.compliance.approve":
		v, code, msg := s.approve(tenant, params)
		if code != 0 {
			return errResp(req.ID, code, msg)
		}
		return okResp(req.ID, v)
	case "guard.compliance.recheck":
		scan, _ := params["scan"].(map[string]any)
		merged := map[string]any{"tenant_id": tenant, "action": params["action"], "target": params["target"]}
		for k, val := range scan {
			if _, exists := merged[k]; !exists {
				merged[k] = val
			}
		}
		v, code, msg := s.recheck(merged)
		if code != 0 {
			return errResp(req.ID, code, msg)
		}
		return okResp(req.ID, v)
	case "guard.compliance.latest_pass":
		v, code, msg := s.latestPass(tenant, params)
		if code != 0 {
			return errResp(req.ID, code, msg)
		}
		return okResp(req.ID, v)
	case "guard.admit.material":
		// Rules-light mirror of fg-compliance::admit_material: kindless or
		// non-acquisition kinds admit; acquisition facts without model_scope
		// block unknown_scope; no_llm blocks; anything else admits.
		kind, _ := params["kind"].(string)
		facts, _ := params["facts"].(map[string]any)
		dec := map[string]any{"decision": "admitted"}
		if kind == "" || kind == "acquisition" {
			scope, _ := facts["model_scope"].(string)
			switch scope {
			case "":
				dec = map[string]any{"decision": "blocked_scope", "reason": "unknown_scope"}
			case "no_llm":
				dec = map[string]any{"decision": "blocked_scope", "reason": "no_llm"}
			}
		}
		return okResp(req.ID, dec)
	default:
		return errResp(req.ID, -32601, "method not found")
	}
}

// scanRowFor computes the deterministic verdict: content rules light —
// "password" blocks, "unlimited revisions" (or an approved/observed slot
// mismatch) reviews, everything else passes. The payload hash is sha256
// over the full logical input so rescans of identical bytes are stable.
func scanRowFor(params map[string]any) (scanRow, string, []string) {
	action, _ := params["action"].(string)
	target, _ := params["target"].(string)
	policy, _ := params["policy_version"].(string)
	h := sha256.New()
	_, _ = h.Write([]byte("v1|" + action + "|" + target + "|" + policy + "|"))
	reviewIDs := []string{}
	decision := "pass"
	content := ""
	for _, key := range []string{"approved_slots", "observed_slots"} {
		arr, _ := params[key].([]any)
		for _, raw := range arr {
			slot, _ := raw.(map[string]any)
			path, _ := slot["field_path"].(string)
			value, _ := slot["value"].(string)
			_, _ = h.Write([]byte(key + "|" + path + "|" + value + "|"))
		}
	}
	if approved, observed, mismatch := slotMismatch(params); mismatch {
		_ = approved
		_ = observed
		decision = "review"
		reviewIDs = append(reviewIDs, "rev-slot-mismatch")
	}
	arts, _ := params["artifacts"].([]any)
	for _, raw := range arts {
		a, _ := raw.(map[string]any)
		name, _ := a["name"].(string)
		b64, _ := a["content_b64"].(string)
		raw2, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			raw2 = []byte(b64)
		}
		content += name + ":" + string(raw2) + "\n"
	}
	_, _ = h.Write([]byte(content))
	if strings.Contains(content, "password") {
		decision = "block"
	} else if strings.Contains(content, "unlimited revisions") && decision == "pass" {
		decision = "review"
		reviewIDs = append(reviewIDs, "rev-unlimited")
	}
	row := scanRow{decision: decision, policy: policy, rules: "rules_v1"}
	return row, hex.EncodeToString(h.Sum(nil)), reviewIDs
}

func slotMismatch(params map[string]any) (map[string]string, map[string]string, bool) {
	approved := map[string]string{}
	for _, raw := range arrOf(params["approved_slots"]) {
		slot, _ := raw.(map[string]any)
		path, _ := slot["field_path"].(string)
		value, _ := slot["value"].(string)
		approved[path] = value
	}
	observed := map[string]string{}
	mismatch := false
	for _, raw := range arrOf(params["observed_slots"]) {
		slot, _ := raw.(map[string]any)
		path, _ := slot["field_path"].(string)
		value, _ := slot["value"].(string)
		observed[path] = value
		if want, ok := approved[path]; ok && want != value {
			mismatch = true
		}
	}
	return approved, observed, mismatch
}

func arrOf(v any) []any {
	arr, _ := v.([]any)
	return arr
}

func (s *Stub) scan(tenant string, params map[string]any) (any, int, string) {
	row, hash, reviewIDs := scanRowFor(params)
	key := tenant + "|" + str(params["action"]) + "|" + str(params["target"]) + "|" + hash
	s.mu.Lock()
	s.scans[key] = row
	s.mu.Unlock()
	var acked []string
	var validUntil int64
	if row.decision == "pass" {
		s.mu.Lock()
		if ap, ok := s.approvals[key]; ok && ap.validUntil >= time.Now().Unix() {
			acked = ap.acks
			validUntil = ap.validUntil
		}
		s.mu.Unlock()
	}
	return map[string]any{
		"decision": row.decision, "rules_version": row.rules,
		"policy_version": row.policy, "payload_hash": hash,
		"rule_ids": []string{}, "field_paths": []string{},
		"current_review_ids": reviewIDs, "acknowledged_review_ids": acked,
		"valid_until": validUntil,
	}, 0, ""
}

func (s *Stub) recheck(params map[string]any) (any, int, string) {
	row, hash, reviewIDs := scanRowFor(params)
	tenant := str(params["tenant_id"])
	key := tenant + "|" + str(params["action"]) + "|" + str(params["target"]) + "|" + hash
	s.mu.Lock()
	s.scans[key] = row
	ap, hasApproval := s.approvals[key]
	s.mu.Unlock()
	var out map[string]any
	if row.decision == "block" || !hasApproval {
		out = verdictMap(row, hash, reviewIDs, nil, 0, row.decision)
		return out, 0, ""
	}
	now := time.Now().Unix()
	if ap.policy != row.policy || ap.validUntil < now {
		out = verdictMap(row, hash, reviewIDs, nil, 0, row.decision)
		return out, 0, ""
	}
	ackSet := map[string]bool{}
	for _, id := range ap.acks {
		ackSet[id] = true
	}
	unacked := false
	for _, id := range reviewIDs {
		if !ackSet[id] {
			unacked = true
		}
	}
	decision := "pass"
	if unacked {
		decision = "review"
	}
	out = verdictMap(row, hash, reviewIDs, ap.acks, ap.validUntil, decision)
	return out, 0, ""
}

func verdictMap(row scanRow, hash string, reviewIDs, acked []string, validUntil int64, decision string) map[string]any {
	return map[string]any{
		"decision": decision, "rules_version": row.rules,
		"policy_version": row.policy, "payload_hash": hash,
		"rule_ids": []string{}, "field_paths": []string{},
		"current_review_ids": reviewIDs, "acknowledged_review_ids": acked,
		"valid_until": validUntil,
	}
}

func (s *Stub) approve(tenant string, params map[string]any) (any, int, string) {
	action, target := str(params["action"]), str(params["target"])
	hash, policy, rules := str(params["payload_hash"]), str(params["policy_version"]), str(params["rules_version"])
	decision, actor := str(params["decision"]), str(params["actor"])
	validUntil, _ := params["valid_until"].(float64)
	if tenant == "" || action == "" || target == "" || hash == "" || actor == "" {
		return nil, -32602, "invalid params"
	}
	now := time.Now().Unix()
	if int64(validUntil) <= now {
		return nil, -32012, "compliance denied"
	}
	if decision == "block" {
		return nil, -32012, "compliance denied"
	}
	if decision != "pass" && decision != "review" {
		return nil, -32602, "invalid params"
	}
	cur := map[string]bool{}
	for _, id := range strArr(params["current_review_ids"]) {
		cur[id] = true
	}
	acks := strArr(params["acknowledged_review_ids"])
	for _, id := range acks {
		if !cur[id] {
			return nil, -32012, "compliance denied"
		}
	}
	key := tenant + "|" + action + "|" + target + "|" + hash
	s.mu.Lock()
	row, ok := s.scans[key]
	if !ok {
		s.mu.Unlock()
		return nil, -32012, "compliance denied"
	}
	if row.decision != decision || row.policy != policy || row.rules != rules {
		s.mu.Unlock()
		return nil, -32012, "compliance denied"
	}
	s.approvals[key] = approval{acks: acks, validUntil: int64(validUntil), policy: policy, rules: rules, actor: actor, decision: decision}
	s.mu.Unlock()
	return map[string]any{
		"id": 1, "tenant_id": tenant, "action": action, "target": target,
		"payload_hash": hash, "policy_version": policy, "rules_version": rules,
		"acknowledged_review_ids": acks, "valid_until": int64(validUntil),
		"created_at": now, "updated_at": now,
	}, 0, ""
}

func (s *Stub) latestPass(tenant string, params map[string]any) (any, int, string) {
	action, target := str(params["action"]), str(params["target"])
	hash, policy, rules := str(params["payload_hash"]), str(params["policy_version"]), str(params["rules_version"])
	key := tenant + "|" + action + "|" + target + "|" + hash
	s.mu.Lock()
	ap, ok := s.approvals[key]
	s.mu.Unlock()
	now := time.Now().Unix()
	if !ok || ap.validUntil < now || ap.policy != policy || ap.rules != rules {
		return nil, -32012, "compliance denied"
	}
	return map[string]any{
		"valid": true, "valid_until": ap.validUntil,
		"policy_version": ap.policy, "rules_version": ap.rules,
	}, 0, ""
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func strArr(v any) []string {
	out := []string{}
	for _, raw := range arrOf(v) {
		if s, ok := raw.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func okResp(id int, result any) []byte {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
	return b
}

func errResp(id int, code int, msg string) []byte {
	b, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": id,
		"error": map[string]any{"code": code, "message": msg},
	})
	return b
}
