package readiness

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/tree"
)

// buildConfigRoot lays down a complete green-path config root: policy,
// team, pipeline, sources, ai-template, outbound.
func buildConfigRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	write := func(rel, content string) {
		t.Helper()
		path := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	write("req-policy.md", "# Requirements policy\n\nsources: email, manual\nbudget floors per section 6.2\n")
	write("team.yaml", `workers:
  - name: req
    cli: claude
    provider_policy: local-only
    model_family: glm
    work_dir: ~/.fusion/factory-ai/workers/req
  - name: prd
    cli: claude
    provider_policy: cloud-allowed-with-approval
    model_family: glm
    work_dir: ~/.fusion/factory-ai/workers/prd
  - name: rnd
    cli: fusion-code
    provider_policy: cloud-allowed-with-approval
    model_family: glm
    work_dir: ~/.fusion/factory-ai/workers/rnd
  - name: valid
    cli: codex
    provider_policy: local-only
    model_family: glm
    work_dir: ~/.fusion/factory-ai/workers/valid
  - name: launch
    cli: opencode
    provider_policy: local-only
    model_family: glm
    work_dir: ~/.fusion/factory-ai/workers/launch
`)
	write("pipeline.yaml", `gates:
  - id: G1
    type: human
stages:
  - id: S0
    role: req
    gates: []
    inputs: []
    outputs:
      - requirements-brief
    reviews: []
`)
	write("sources/email.yaml", `kind: email
credential: factory-ai-email-imap
host: imap.example.com
username: leads@corp.example.net
folder: INBOX
rules:
  - field: subject
    matches: quotation
`)
	write("sources/manual.yaml", "kind: manual\n")
	write("ai-template/docs/overview.md", "# Project docs skeleton\n")
	write("ai-template/deploy/Dockerfile.tmpl", "FROM scratch\n")
	write(outboundFile, `smtp_host: smtp.example.com
smtp_port: 587
from: biz@example.com
credential: smtp-biz
`)
	return root
}

// loadTestConfig loads and validates the temp config root exactly like
// real wiring does (config.Load + Validate before readiness probes).
func loadTestConfig(t *testing.T, root string) *config.Config {
	t.Helper()
	cfg, err := config.Load(root)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("config.Validate: %v", err)
	}
	return cfg
}

// newTestService builds the service over a temp config root and tree.
// sock may be "" for probes that never dial. The email health probe is
// wired green by default (tests that exercise the degraded leg override it).
func newTestService(t *testing.T, sock string) (*Service, *config.Config, string) {
	t.Helper()
	root := buildConfigRoot(t)
	cfg := loadTestConfig(t, root)
	leads := t.TempDir()
	tr := tree.New(leads)
	svc := New(cfg, tr, sock)
	svc.SetEmailHealth(func() error { return nil })
	return svc, cfg, leads
}

// fakeStudioServer listens on a short unix socket path (darwin caps unix
// socket paths near 104 bytes, so the dir lives under /tmp) and answers
// every newline-framed request with the handler's reply line. A nil
// handler accepts and stays silent to exercise the hard timeout.
func fakeStudioServer(t *testing.T, handler func(string) string) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bzs-")
	if err != nil {
		t.Fatalf("create socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				reader := bufio.NewReader(c)
				_, _ = reader.ReadString('\n')
				if handler != nil {
					if reply := handler(""); reply != "" {
						_ = c.SetWriteDeadline(time.Now().Add(2 * time.Second))
						_, _ = fmt.Fprintln(c, reply)
					}
				}
			}(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close(); <-done })
	return sock
}

// teamsListReply renders a teams.list JSON-RPC response envelope with one
// team whose members are objects carrying name/cli/model_family.
func teamsListReply(t *testing.T, members []map[string]string) string {
	t.Helper()
	type team struct {
		Name    string              `json:"name"`
		Members []map[string]string `json:"members"`
	}
	env := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"result": map[string]any{
			"status": "ok",
			"teams":  []team{{Name: "factory-ai", Members: members}},
		},
	}
	data, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal teams reply: %v", err)
	}
	return string(data)
}

// matchingMembers renders one object member per team.yaml worker.
func matchingMembers(cfg *config.Config) []map[string]string {
	members := make([]map[string]string, 0, len(cfg.Team.Workers))
	for _, w := range cfg.Team.Workers {
		members = append(members, map[string]string{"name": w.Name, "cli": w.CLI, "model_family": w.ModelFamily})
	}
	return members
}

// findItem returns the item with the given id, failing the test if absent.
func findItem(t *testing.T, st ReadinessStatus, id string) Item {
	t.Helper()
	for _, it := range st.Items {
		if it.ID == id {
			return it
		}
	}
	t.Fatalf("status has no item %s", id)
	return Item{}
}

func TestStatusAllGreenOpen(t *testing.T) {
	_, cfg, _ := newTestService(t, "")
	reply := teamsListReply(t, matchingMembers(cfg))
	sock := fakeStudioServer(t, func(string) string { return reply })
	svc, cfg, leads := newTestService(t, sock)

	st := svc.Status()
	if !st.Open {
		for _, it := range st.Items {
			t.Logf("item %s: %s %s", it.ID, it.Status, it.Detail)
		}
		t.Fatalf("want Open=true, see items above")
	}
	if len(st.Items) != 5 {
		t.Fatalf("want 5 items, got %d", len(st.Items))
	}
	for _, it := range st.Items {
		if it.Status != StatusPass {
			t.Errorf("item %s status=%s detail=%s", it.ID, it.Status, it.Detail)
		}
		if it.CheckedAt.IsZero() {
			t.Errorf("item %s CheckedAt zero", it.ID)
		}
	}

	drafts, err := os.ReadDir(filepath.Join(leads, draftsDirName))
	if err != nil {
		t.Fatalf("read drafts dir: %v", err)
	}
	if len(drafts) == 0 {
		t.Fatal("P4 wrote no dry-run draft")
	}
	data, err := os.ReadFile(filepath.Join(leads, draftsDirName, drafts[0].Name()))
	if err != nil {
		t.Fatalf("read draft: %v", err)
	}
	body := string(data)
	for _, want := range []string{"dry-run", "smtp.example.com", "587", "biz@example.com", "smtp-biz"} {
		if !strings.Contains(body, want) {
			t.Errorf("draft missing rendered field %q", want)
		}
	}
}

func TestP1FailsOnUnparseableSourceYAML(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	bad := filepath.Join(svc.configRoot(), "sources", "bad.yaml")
	if err := os.WriteFile(bad, []byte("kind: email\nunknown_field: true\n"), 0o644); err != nil {
		t.Fatalf("write bad source: %v", err)
	}
	st := svc.Status()
	it := findItem(t, st, P1)
	if it.Status != StatusFail {
		t.Fatalf("want P1 fail, got %s (%s)", it.Status, it.Detail)
	}
	if !strings.Contains(it.Detail, "bad.yaml") {
		t.Errorf("detail should name the failing file, got: %s", it.Detail)
	}
	if st.Open {
		t.Error("Open must be false when P1 fails")
	}
}

func TestP1FailsOnEmptyPolicy(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	policy := filepath.Join(svc.configRoot(), "req-policy.md")
	if err := os.WriteFile(policy, []byte("   \n"), 0o644); err != nil {
		t.Fatalf("write policy: %v", err)
	}
	it := svc.Probe(P1)
	if it.Status != StatusFail || !strings.Contains(it.Detail, "empty") {
		t.Fatalf("want P1 fail on empty policy, got %s (%s)", it.Status, it.Detail)
	}
}

func TestP2FailsOnMissingDeployDir(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	if err := os.RemoveAll(filepath.Join(svc.configRoot(), "ai-template", "deploy")); err != nil {
		t.Fatalf("remove deploy dir: %v", err)
	}
	it := svc.Probe(P2)
	if it.Status != StatusFail || !strings.Contains(it.Detail, "deploy") {
		t.Fatalf("want P2 fail on missing deploy dir, got %s (%s)", it.Status, it.Detail)
	}
}

func TestP2FailsOnMissingTemplate(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	if err := os.RemoveAll(filepath.Join(svc.configRoot(), "ai-template")); err != nil {
		t.Fatalf("remove template: %v", err)
	}
	it := svc.Probe(P2)
	if it.Status != StatusFail {
		t.Fatalf("want P2 fail on missing ai-template, got %s (%s)", it.Status, it.Detail)
	}
}

func TestP3PassesWithObjectMembers(t *testing.T) {
	_, cfg, _ := newTestService(t, "")
	reply := teamsListReply(t, matchingMembers(cfg))
	sock := fakeStudioServer(t, func(string) string { return reply })
	svc, _, _ := newTestService(t, sock)
	it := svc.Probe(P3)
	if it.Status != StatusPass {
		t.Fatalf("want P3 pass with matching object members, got %s (%s)", it.Status, it.Detail)
	}
	if strings.Contains(it.Detail, "names only") {
		t.Errorf("object members should compare name+cli+model_family, detail: %s", it.Detail)
	}
}

func TestP3PassesWithStringMembers(t *testing.T) {
	reply := `{"jsonrpc":"2.0","id":1,"result":{"status":"ok","teams":[{"name":"factory-ai","members":["req","prd","rnd","valid","launch"]}]}}`
	sock := fakeStudioServer(t, func(string) string { return reply })
	svc, _, _ := newTestService(t, sock)
	it := svc.Probe(P3)
	if it.Status != StatusPass {
		t.Fatalf("want P3 pass with real-daemon string members, got %s (%s)", it.Status, it.Detail)
	}
	if !strings.Contains(it.Detail, "names only") {
		t.Errorf("string members should report names-only comparison, detail: %s", it.Detail)
	}
}

func TestP3FailsOnCLIMismatch(t *testing.T) {
	_, cfg, _ := newTestService(t, "")
	members := matchingMembers(cfg)
	for i := range members {
		if members[i]["name"] == "rnd" {
			members[i]["cli"] = "wrong-cli"
		}
	}
	reply := teamsListReply(t, members)
	sock := fakeStudioServer(t, func(string) string { return reply })
	svc, _, _ := newTestService(t, sock)
	it := svc.Probe(P3)
	if it.Status != StatusFail {
		t.Fatalf("want P3 fail on cli mismatch, got %s (%s)", it.Status, it.Detail)
	}
	if !strings.Contains(it.Detail, "cli mismatch") {
		t.Errorf("detail should name the cli mismatch, got: %s", it.Detail)
	}
}

func TestP3FailsOnMissingWorker(t *testing.T) {
	reply := `{"jsonrpc":"2.0","id":1,"result":{"status":"ok","teams":[{"name":"factory-ai","members":["req","prd","rnd","valid"]}]}}`
	sock := fakeStudioServer(t, func(string) string { return reply })
	svc, _, _ := newTestService(t, sock)
	it := svc.Probe(P3)
	if it.Status != StatusFail {
		t.Fatalf("want P3 fail when a worker is missing, got %s (%s)", it.Status, it.Detail)
	}
	if !strings.Contains(it.Detail, "no registered team") {
		t.Errorf("detail should explain missing workers, got: %s", it.Detail)
	}
}

func TestP3FailsOnUnparseableResponse(t *testing.T) {
	sock := fakeStudioServer(t, func(string) string { return "garbage-not-json" })
	svc, _, _ := newTestService(t, sock)
	it := svc.Probe(P3)
	if it.Status != StatusFail || !strings.Contains(it.Detail, "unparseable") {
		t.Fatalf("want P3 fail on unparseable response, got %s (%s)", it.Status, it.Detail)
	}
}

func TestP3FailsOnRPCError(t *testing.T) {
	reply := `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found: teams.list"}}`
	sock := fakeStudioServer(t, func(string) string { return reply })
	svc, _, _ := newTestService(t, sock)
	it := svc.Probe(P3)
	if it.Status != StatusFail || !strings.Contains(it.Detail, "rpc error") {
		t.Fatalf("want P3 fail on rpc error, got %s (%s)", it.Status, it.Detail)
	}
}

// fakeStudioScriptServer is a request-aware fake agent-studio daemon: the
// handler receives the decoded request object and returns the reply line.
func fakeStudioScriptServer(t *testing.T, handler func(req map[string]any) string) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bzs-")
	if err != nil {
		t.Fatalf("create socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				reader := bufio.NewReader(c)
				line, err := reader.ReadString('\n')
				if err != nil && line == "" {
					return
				}
				var req map[string]any
				_ = json.Unmarshal([]byte(strings.TrimSpace(line)), &req)
				if reply := handler(req); reply != "" {
					_ = c.SetWriteDeadline(time.Now().Add(2 * time.Second))
					_, _ = fmt.Fprintln(c, reply)
				}
			}(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close(); <-done })
	return sock
}

func authRequiredReply() string {
	return `{"jsonrpc":"2.0","id":1,"error":{"code":401,"message":"Auth required: missing _auth for teams.list (login via auth.login)"}}`
}

func TestP3BootstrapsAuthOn401(t *testing.T) {
	_, cfg, _ := newTestService(t, "")
	var mu sync.Mutex
	loopbackCalls, loginCalls := 0, 0
	sock := fakeStudioScriptServer(t, func(req map[string]any) string {
		method, _ := req["method"].(string)
		params, _ := req["params"].(map[string]any)
		switch method {
		case "teams.list":
			auth, _ := params["_auth"].(map[string]any)
			jwt, _ := auth["jwt"].(string)
			if jwt == "" {
				return authRequiredReply()
			}
			if jwt != "test-jwt" {
				return `{"jsonrpc":"2.0","id":1,"error":{"code":401,"message":"jwt signature mismatch"}}`
			}
			return teamsListReply(t, matchingMembers(cfg))
		case "apikey.loopback_create":
			mu.Lock()
			loopbackCalls++
			mu.Unlock()
			return `{"jsonrpc":"2.0","id":1,"result":{"status":"ok","key_id":"key-1","key_secret":"fk-test-secret"}}`
		case "auth.login":
			mu.Lock()
			loginCalls++
			mu.Unlock()
			return `{"jsonrpc":"2.0","id":1,"result":{"jwt":"test-jwt","tid":"local","expires_at":4102444800}}`
		}
		return `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}`
	})
	svc, _, _ := newTestService(t, sock)
	it := svc.Probe(P3)
	if it.Status != StatusPass {
		t.Fatalf("want P3 pass after auth bootstrap, got %s (%s)", it.Status, it.Detail)
	}
	mu.Lock()
	if loopbackCalls != 1 || loginCalls != 1 {
		t.Errorf("want one loopback_create + one auth.login, got %d + %d", loopbackCalls, loginCalls)
	}
	mu.Unlock()
	// Second probe reuses the cached credentials — no re-bootstrap.
	it = svc.Probe(P3)
	if it.Status != StatusPass {
		t.Fatalf("want second P3 pass with cached jwt, got %s (%s)", it.Status, it.Detail)
	}
	mu.Lock()
	if loopbackCalls != 1 {
		t.Errorf("bootstrap must run once per process, loopback_create called %d times", loopbackCalls)
	}
	mu.Unlock()
}

func TestP3FailsWhenLoopbackDenied(t *testing.T) {
	sock := fakeStudioScriptServer(t, func(req map[string]any) string {
		method, _ := req["method"].(string)
		if method == "teams.list" {
			return authRequiredReply()
		}
		if method == "apikey.loopback_create" {
			return `{"jsonrpc":"2.0","id":1,"result":{"status":"error","message":"loopback issuance requires the trusted UDS control plane"}}`
		}
		return authRequiredReply()
	})
	svc, _, _ := newTestService(t, sock)
	it := svc.Probe(P3)
	if it.Status != StatusFail || !strings.Contains(it.Detail, "loopback") {
		t.Fatalf("want P3 fail naming loopback denial, got %s (%s)", it.Status, it.Detail)
	}
}

func TestP3RetriesLoginWhenJWTRejected(t *testing.T) {
	_, cfg, _ := newTestService(t, "")
	var mu sync.Mutex
	loginCalls := 0
	sock := fakeStudioScriptServer(t, func(req map[string]any) string {
		method, _ := req["method"].(string)
		params, _ := req["params"].(map[string]any)
		if method != "teams.list" {
			if method == "auth.login" {
				mu.Lock()
				loginCalls++
				mu.Unlock()
			}
			return `{"jsonrpc":"2.0","id":1,"result":{"jwt":"fresh-jwt","tid":"local","expires_at":4102444800}}`
		}
		auth, _ := params["_auth"].(map[string]any)
		jwt, _ := auth["jwt"].(string)
		if jwt != "fresh-jwt" {
			// First pass: stale jwt (or none) is rejected; loopback key
			// issuance is treated as already done via a short-circuit here.
			return authRequiredReply()
		}
		return teamsListReply(t, matchingMembers(cfg))
	})
	svc, _, _ := newTestService(t, sock)
	// Seed a stale jwt + working key: next probe gets 401, must re-login
	// with the cached key (no loopback) and pass.
	svc.studio.SetCachedAuth("fk-test-secret", "stale-jwt", time.Now().Add(time.Hour))
	it := svc.Probe(P3)
	if it.Status != StatusPass {
		t.Fatalf("want P3 pass after jwt re-login, got %s (%s)", it.Status, it.Detail)
	}
	mu.Lock()
	if loginCalls != 1 {
		t.Errorf("want exactly one re-login, got %d", loginCalls)
	}
	mu.Unlock()
}

func TestP3FailsOnConnectionRefused(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "bzs-")
	if err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "absent.sock")
	svc, _, _ := newTestService(t, sock)
	start := time.Now()
	it := svc.Probe(P3)
	if it.Status != StatusFail || !strings.Contains(it.Detail, "teams.list") {
		t.Fatalf("want P3 fail with detail on refused dial, got %s (%s)", it.Status, it.Detail)
	}
	if elapsed := time.Since(start); elapsed > studioTimeout+2*time.Second {
		t.Errorf("connection refused should fail fast, took %s", elapsed)
	}
}

func TestP3TimesOutOnSilentServer(t *testing.T) {
	sock := fakeStudioServer(t, nil)
	svc, _, _ := newTestService(t, sock)
	start := time.Now()
	it := svc.Probe(P3)
	if it.Status != StatusFail {
		t.Fatalf("want P3 fail on silent server, got %s (%s)", it.Status, it.Detail)
	}
	if elapsed := time.Since(start); elapsed >= 5*time.Second {
		t.Errorf("hard 2s timeout exceeded: %s", elapsed)
	}
}

func TestP4FailsOnMissingOutbound(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	if err := os.Remove(filepath.Join(svc.configRoot(), outboundFile)); err != nil {
		t.Fatalf("remove outbound.yaml: %v", err)
	}
	it := svc.Probe(P4)
	if it.Status != StatusFail || !strings.Contains(it.Detail, "outbound") {
		t.Fatalf("want P4 fail on missing outbound config, got %s (%s)", it.Status, it.Detail)
	}
}

func TestP4FailsOnInlineSecretCredential(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	path := filepath.Join(svc.configRoot(), outboundFile)
	if err := os.WriteFile(path, []byte("smtp_host: h\nsmtp_port: 587\nfrom: a@b.c\ncredential: smtp://user:pass@h\n"), 0o644); err != nil {
		t.Fatalf("write outbound: %v", err)
	}
	it := svc.Probe(P4)
	if it.Status != StatusFail || !strings.Contains(it.Detail, "keychain") {
		t.Fatalf("want P4 fail on inline-secret credential, got %s (%s)", it.Status, it.Detail)
	}
}

func TestProbeRerunsSingleProbe(t *testing.T) {
	_, cfg, _ := newTestService(t, "")
	reply := teamsListReply(t, matchingMembers(cfg))
	sock := fakeStudioServer(t, func(string) string { return reply })
	svc, _, _ := newTestService(t, sock)

	if st := svc.Status(); !st.Open {
		t.Fatalf("baseline should be green, items: %+v", st.Items)
	}
	if err := os.Remove(filepath.Join(svc.configRoot(), outboundFile)); err != nil {
		t.Fatalf("remove outbound.yaml: %v", err)
	}
	it := svc.Probe(P4)
	if it.Status != StatusFail {
		t.Fatalf("want re-run P4 fail, got %s (%s)", it.Status, it.Detail)
	}
	if st := svc.Status(); st.Open {
		t.Error("Open must flip to false after P4 degrades")
	}
}

// TestP4DraftOnlyPlaceholder pins the draft-only semantics for a seeded
// outbound config (issue #3): placeholder SMTP host/from means transmit is
// intentionally unconfigured — P4 passes with a draft-only detail, and the
// dry-run draft is a single fixed file overwritten on each probe instead of
// accumulating timestamped copies.
func TestP4DraftOnlyPlaceholderAndIdempotentDraft(t *testing.T) {
	svc, _, leads := newTestService(t, "")

	it := svc.Probe(P4)
	if it.Status != StatusPass || !strings.Contains(it.Detail, "draft-only:") {
		t.Fatalf("want P4 draft-only pass on placeholder SMTP, got %s (%s)", it.Status, it.Detail)
	}

	draft := filepath.Join(leads, draftsDirName, "readiness-dry-run.md")
	if _, err := os.Stat(draft); err != nil {
		t.Fatalf("draft file missing: %v", err)
	}

	// Second probe overwrites the same file — no timestamped accumulation.
	if it := svc.Probe(P4); it.Status != StatusPass {
		t.Fatalf("re-probe P4 pass, got %s (%s)", it.Status, it.Detail)
	}
	entries, err := os.ReadDir(filepath.Join(leads, draftsDirName))
	if err != nil {
		t.Fatalf("read drafts dir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "readiness-dry-run.md" {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("want exactly one readiness-dry-run.md, got %v", names)
	}

	// A fully configured outbound stays on the original live path.
	path := filepath.Join(svc.configRoot(), outboundFile)
	if err := os.WriteFile(path, []byte("smtp_host: smtp.corp.example.net\nsmtp_port: 587\nfrom: biz@corp.example.net\ncredential: smtp-biz\n"), 0o644); err != nil {
		t.Fatalf("write live outbound.yaml: %v", err)
	}
	it = svc.Probe(P4)
	if it.Status != StatusPass || strings.Contains(it.Detail, "draft-only:") {
		t.Fatalf("want live P4 pass without draft-only wording, got %s (%s)", it.Status, it.Detail)
	}
}

func TestProbeUnknownID(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	it := svc.Probe("P9")
	if it.Status != StatusFail || it.Detail != probeIDUnknown {
		t.Fatalf("want fail-closed unknown probe, got %+v", it)
	}
}

func TestLoopStopsOnCanceledContext(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan struct{})
	go func() {
		svc.loop(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("loop did not stop on canceled context")
	}
}

// TestLoadOutboundConfigTransmitSettings pins the M2 transmit block: absent
// block decodes to disabled (existing outbound.yaml keeps render-only),
// enabled+credential parses, an unknown transmit field fails the strict
// decode, and a bad transmit credential reference fails validation.
func TestLoadOutboundConfigTransmitSettings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "outbound.yaml")
	base := "smtp_host: smtp.example.local\nsmtp_port: 25\nfrom: pipeline-test@example.local\ncredential: outbound-smtp-test\n"

	if err := os.WriteFile(path, []byte(base), 0o644); err != nil {
		t.Fatalf("write base outbound.yaml: %v", err)
	}
	ob, err := LoadOutboundConfig(path)
	if err != nil {
		t.Fatalf("base config must load, got %v", err)
	}
	if ob.Transmit.Enabled {
		t.Errorf("absent transmit block must decode to disabled, got %+v", ob.Transmit)
	}

	if err := os.WriteFile(path, []byte(base+"transmit:\n  enabled: true\n  credential: outbound-transmit\n"), 0o644); err != nil {
		t.Fatalf("write transmit outbound.yaml: %v", err)
	}
	ob, err = LoadOutboundConfig(path)
	if err != nil {
		t.Fatalf("transmit config must load, got %v", err)
	}
	if !ob.Transmit.Enabled || ob.Transmit.Credential != "outbound-transmit" {
		t.Errorf("transmit block = %+v, want enabled with keychain ref", ob.Transmit)
	}

	if err := os.WriteFile(path, []byte(base+"transmit:\n  enabled: true\n  bogus: 1\n"), 0o644); err != nil {
		t.Fatalf("write unknown-field outbound.yaml: %v", err)
	}
	if _, err := LoadOutboundConfig(path); err == nil {
		t.Errorf("unknown transmit field must fail the strict decode")
	}

	if err := os.WriteFile(path, []byte(base+"transmit:\n  enabled: true\n  credential: https://user:pass@smtp.example.local\n"), 0o644); err != nil {
		t.Fatalf("write bad-credential outbound.yaml: %v", err)
	}
	if _, err := LoadOutboundConfig(path); err == nil || !strings.Contains(err.Error(), "transmit credential") {
		t.Errorf("bad transmit credential ref must fail validation naming the transmit credential, got %v", err)
	}
}

// TestEmailReadinessDegradedWhenSidecarDown pins the M2 task 8 email leg:
// when the channel-bridge sidecar is down, ONLY the email component inside
// P1 degrades (P1 fails with an email-naming detail) while the other probes
// stay green.
func TestEmailReadinessDegradedWhenSidecarDown(t *testing.T) {
	_, cfg, _ := newTestService(t, "")
	reply := teamsListReply(t, matchingMembers(cfg))
	sock := fakeStudioServer(t, func(string) string { return reply })
	svc, _, _ := newTestService(t, sock)
	svc.SetEmailHealth(func() error { return fmt.Errorf("sidecar: email transport unavailable") })

	st := svc.Status()
	p1 := findItem(t, st, P1)
	if p1.Status != StatusFail {
		t.Fatalf("want P1 fail when the sidecar is down, got %s (%s)", p1.Status, p1.Detail)
	}
	if !strings.Contains(p1.Detail, "email source degraded") || !strings.Contains(p1.Detail, "sidecar") {
		t.Errorf("P1 detail must name the degraded email leg, got: %s", p1.Detail)
	}
	for _, id := range []string{P2, P4} {
		if it := findItem(t, st, id); it.Status != StatusPass {
			t.Errorf("probe %s must be unaffected by the sidecar outage, got %s (%s)", id, it.Status, it.Detail)
		}
	}
	if st.Open {
		t.Error("Open must be false when the email leg degrades")
	}

	// The healthy sidecar keeps the whole report green.
	svc.SetEmailHealth(func() error { return nil })
	st = svc.Status()
	if !st.Open {
		for _, it := range st.Items {
			t.Logf("item %s: %s %s", it.ID, it.Status, it.Detail)
		}
		t.Fatal("healthy sidecar must keep the report open, see items above")
	}
	if p1 := findItem(t, st, P1); !strings.Contains(p1.Detail, "email leg ok") {
		t.Errorf("P1 detail should report the email leg ok, got: %s", p1.Detail)
	}
}

// TestP1DormantWithoutRulesOrPlaceholder pins the dormant semantics for a
// seeded email source (issue #2): no selection rules or a placeholder
// account means polling is intentionally unconfigured — P1 passes with an
// explicit dormant detail instead of failing closed. A live source (real
// account + rules) must still route through the health check.
func TestP1DormantWithoutRulesOrPlaceholder(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	path := filepath.Join(svc.configRoot(), "sources", "email.yaml")

	// Live account but no rules: dormant, never a health-check call.
	healthCalled := false
	svc.SetEmailHealth(func() error { healthCalled = true; return nil })
	if err := os.WriteFile(path, []byte("kind: email\ncredential: factory-ai-email-imap\nhost: imap.example.com\nusername: leads@corp.example.net\n"), 0o644); err != nil {
		t.Fatalf("write email.yaml: %v", err)
	}
	it := svc.Probe(P1)
	if it.Status != StatusPass || !strings.Contains(it.Detail, "dormant") {
		t.Fatalf("want P1 dormant pass on missing rules, got %s (%s)", it.Status, it.Detail)
	}
	if healthCalled {
		t.Error("dormant source must skip the sidecar health check")
	}

	// Rules present but placeholder account: dormant as well.
	if err := os.WriteFile(path, []byte("kind: email\ncredential: factory-ai-email-imap\nhost: imap.example.com\nusername: leads@example.com\nrules:\n  - field: subject\n    matches: quotation\n"), 0o644); err != nil {
		t.Fatalf("write email.yaml: %v", err)
	}
	it = svc.Probe(P1)
	if it.Status != StatusPass || !strings.Contains(it.Detail, "dormant") {
		t.Fatalf("want P1 dormant pass on placeholder account, got %s (%s)", it.Status, it.Detail)
	}

	// Live account + rules without a wired health check: fail closed.
	if err := os.WriteFile(path, []byte("kind: email\ncredential: factory-ai-email-imap\nhost: imap.example.com\nusername: leads@corp.example.net\nrules:\n  - field: subject\n    matches: quotation\n"), 0o644); err != nil {
		t.Fatalf("write email.yaml: %v", err)
	}
	svc.SetEmailHealth(nil)
	it = svc.Probe(P1)
	if it.Status != StatusFail || !strings.Contains(it.Detail, "email source degraded") {
		t.Fatalf("want P1 fail on live source without health check, got %s (%s)", it.Status, it.Detail)
	}
}

// TestP1PassesWithoutEmailSource pins the no-email-source path: without
// sources/email.yaml the email leg is skipped and P1 still passes.
func TestP1PassesWithoutEmailSource(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	if err := os.Remove(filepath.Join(svc.configRoot(), "sources", "email.yaml")); err != nil {
		t.Fatalf("remove email.yaml: %v", err)
	}
	it := svc.Probe(P1)
	if it.Status != StatusPass || !strings.Contains(it.Detail, "no email source configured") {
		t.Fatalf("want P1 pass without an email source, got %s (%s)", it.Status, it.Detail)
	}
}

// TestP5DormantAndMissingPass pin the M2 task 9 P5 semantics: no platform
// source configured passes; the dormant (disabled) connector passes with an
// explicit detail — dormancy is the designed v1 state, never a readiness
// blocker.
func TestP5DormantAndMissingPass(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	it := findItem(t, svc.Status(), P5)
	if it.Status != StatusPass || it.Name != "platform source" {
		t.Fatalf("P5 without platform source = %s/%s (%s), want pass", it.Status, it.Name, it.Detail)
	}
	if !strings.Contains(it.Detail, "no platform source") {
		t.Errorf("P5 detail = %q, want the no-source note", it.Detail)
	}

	svc.SetPlatformStatus(func() (string, string) {
		return "disabled", "no credentials, polling disabled"
	})
	it = findItem(t, svc.Status(), P5)
	if it.Status != StatusPass {
		t.Fatalf("P5 dormant connector = %s (%s), want pass", it.Status, it.Detail)
	}
	if !strings.Contains(it.Detail, "dormant") {
		t.Errorf("P5 dormant detail = %q, want the dormant note", it.Detail)
	}
}

// TestP5DegradedFails checks that an active-but-failing connector fails P5
// while the state is degraded, and returns to pass once the connector is ok.
func TestP5DegradedFails(t *testing.T) {
	svc, _, _ := newTestService(t, "")
	state := "degraded"
	detail := "platform source: request failed: connection refused"
	svc.SetPlatformStatus(func() (string, string) { return state, detail })

	it := findItem(t, svc.Status(), P5)
	if it.Status != StatusFail {
		t.Fatalf("P5 degraded connector = %s (%s), want fail", it.Status, it.Detail)
	}
	if !strings.Contains(it.Detail, detail) {
		t.Errorf("P5 degraded detail = %q, want the connector error", it.Detail)
	}

	state = "ok"
	detail = "polling healthy"
	it = findItem(t, svc.Status(), P5)
	if it.Status != StatusPass {
		t.Fatalf("P5 ok connector = %s (%s), want pass", it.Status, it.Detail)
	}
}
