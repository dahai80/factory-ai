package studioclient

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeStudio is a scriptable fake agent-studio daemon over a short unix
// socket (darwin caps unix socket paths near 104 bytes, so the dir lives
// under /tmp). It auto-handles apikey.loopback_create and auth.login with
// counters; every other method goes to the test-provided handler which
// receives the decoded request and returns the reply line ("" = silence).
type fakeStudio struct {
	mu            sync.Mutex
	loopbackCalls int
	loginCalls    int
	onLoopback    func(call int) string
	onLogin       func(call int) string
}

func newFakeStudio(t *testing.T, handle func(req map[string]any) string) (*fakeStudio, string) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bzc-")
	if err != nil {
		t.Fatalf("create socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	fs := &fakeStudio{
		onLoopback: func(call int) string {
			return resultReply(map[string]any{"status": "ok", "key_id": "key-1", "key_secret": "fk-test-secret"})
		},
		onLogin: func(call int) string {
			return resultReply(map[string]any{"jwt": "test-jwt", "expires_at": 4102444800})
		},
	}
	go func() {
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
				method, _ := req["method"].(string)
				var reply string
				switch method {
				case "apikey.loopback_create":
					fs.mu.Lock()
					fs.loopbackCalls++
					call := fs.loopbackCalls
					fs.mu.Unlock()
					reply = fs.onLoopback(call)
				case "auth.login":
					fs.mu.Lock()
					fs.loginCalls++
					call := fs.loginCalls
					fs.mu.Unlock()
					reply = fs.onLogin(call)
				default:
					if handle != nil {
						reply = handle(req)
					}
				}
				if reply != "" {
					_ = c.SetWriteDeadline(time.Now().Add(2 * time.Second))
					_, _ = fmt.Fprintln(c, reply)
				}
			}(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return fs, sock
}

func (fs *fakeStudio) counts() (loopback int, login int) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.loopbackCalls, fs.loginCalls
}

// resultReply renders a successful JSON-RPC envelope carrying result.
func resultReply(result any) string {
	data, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "result": result})
	if err != nil {
		return ""
	}
	return string(data)
}

// errorReply renders a JSON-RPC error envelope.
func errorReply(code int, msg string) string {
	data, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"error":   map[string]any{"code": code, "message": msg},
	})
	if err != nil {
		return ""
	}
	return string(data)
}

// authParam extracts the injected _auth jwt from a decoded request.
func authParam(t *testing.T, req map[string]any) string {
	t.Helper()
	params, _ := req["params"].(map[string]any)
	auth, _ := params["_auth"].(map[string]any)
	jwt, _ := auth["jwt"].(string)
	return jwt
}

// sampleBrief is a contract-complete brief (spawn_protocol required fields).
func sampleBrief() map[string]any {
	return map[string]any{
		"objective":     "draft the PRD for M1 dispatch",
		"output_format": "markdown PRD",
		"tool_guidance": "read-only tools only",
		"boundaries":    "do not touch outbound delivery",
		"token_budget":  5000,
		"concurrency":   1,
		"depth":         2,
	}
}

func okRunMemberResult() map[string]any {
	return map[string]any{
		"status": "ok",
		"result": map[string]any{"subagent_id": "sub-1", "member": "req", "status": "ok", "summary": "prd drafted", "artifact_ref": "T1/req.text", "tokens_spent": 1234},
	}
}

func TestRunMemberOKInjectsAuthAndBriefVerbatim(t *testing.T) {
	_, sock := newFakeStudio(t, func(req map[string]any) string {
		if req["method"] != "teams.run_member" {
			return errorReply(-32601, "unexpected method")
		}
		if got := authParam(t, req); got != "test-jwt" {
			return errorReply(401, "auth required: missing _auth")
		}
		params, _ := req["params"].(map[string]any)
		if params["team"] != "factory-ai" || params["member"] != "req" || params["task_id"] != "T1" {
			return errorReply(-32602, "dispatch params mismatch")
		}
		brief, _ := params["brief"].(map[string]any)
		capturedBrief = brief
		return resultReply(okRunMemberResult())
	})
	capturedBrief = nil
	c := New(sock)
	res, err := c.RunMember(context.Background(), "factory-ai", "req", "T1", sampleBrief())
	if err != nil {
		t.Fatalf("RunMember: %v", err)
	}
	want := RunResult{SubagentID: "sub-1", Member: "req", Status: "ok", Summary: "prd drafted", ArtifactRef: "T1/req.text", TokensSpent: 1234}
	if res != want {
		t.Errorf("RunResult mismatch:\n got %+v\nwant %+v", res, want)
	}
	if capturedBrief == nil {
		t.Fatal("server never captured the brief")
	}
	got, err := json.Marshal(capturedBrief)
	if err != nil {
		t.Fatalf("marshal captured brief: %v", err)
	}
	wantBrief, err := json.Marshal(sampleBrief())
	if err != nil {
		t.Fatalf("marshal sample brief: %v", err)
	}
	if string(got) != string(wantBrief) {
		t.Errorf("brief not passed verbatim:\n got %s\nwant %s", got, wantBrief)
	}
}

// capturedBrief is written by the fake handler above and read by the test
// goroutine after RunMember returns (happens-before via the RPC round trip).
var capturedBrief map[string]any

func TestRunMemberLongDeadlineHonored(t *testing.T) {
	_, sock := newFakeStudio(t, func(req map[string]any) string {
		if req["method"] != "teams.run_member" {
			return errorReply(-32601, "unexpected method")
		}
		time.Sleep(1500 * time.Millisecond)
		return resultReply(okRunMemberResult())
	})
	c := New(sock)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	res, err := c.RunMember(ctx, "factory-ai", "req", "T1", sampleBrief())
	if err != nil {
		t.Fatalf("RunMember with 2s deadline over a 1.5s server: %v", err)
	}
	if res.Status != "ok" {
		t.Errorf("want status ok, got %q", res.Status)
	}
}

func TestRunMemberCappedStatusStaysAResult(t *testing.T) {
	_, sock := newFakeStudio(t, func(req map[string]any) string {
		return resultReply(map[string]any{
			"status": "ok",
			"result": map[string]any{"subagent_id": "sub-2", "member": "req", "status": "capped", "summary": "partial output", "tokens_spent": 5000},
		})
	})
	c := New(sock)
	res, err := c.RunMember(context.Background(), "factory-ai", "req", "T1", sampleBrief())
	if err != nil {
		t.Fatalf("RunMember: capped is a kill outcome, not a transport error: %v", err)
	}
	if res.Status != "capped" || res.TokensSpent != 5000 || res.Summary != "partial output" {
		t.Errorf("unexpected capped result: %+v", res)
	}
}

func TestRunMemberErrorStatusStaysAResult(t *testing.T) {
	_, sock := newFakeStudio(t, func(req map[string]any) string {
		return resultReply(map[string]any{
			"status": "ok",
			"result": map[string]any{"subagent_id": "sub-3", "member": "req", "status": "error", "error": "member crashed on tool dispatch", "tokens_spent": 42},
		})
	})
	c := New(sock)
	res, err := c.RunMember(context.Background(), "factory-ai", "req", "T1", sampleBrief())
	if err != nil {
		t.Fatalf("RunMember: error status is a kill outcome, not a transport error: %v", err)
	}
	if res.Status != "error" || res.Error != "member crashed on tool dispatch" || res.TokensSpent != 42 {
		t.Errorf("unexpected error-status result: %+v", res)
	}
}

func TestRunMemberStatusErrorEnvelopeFails(t *testing.T) {
	_, sock := newFakeStudio(t, func(req map[string]any) string {
		return resultReply(map[string]any{"status": "error", "message": "task T1 not found"})
	})
	c := New(sock)
	_, err := c.RunMember(context.Background(), "factory-ai", "req", "T1", sampleBrief())
	if err == nil {
		t.Fatal("want error for status:error envelope inside a successful RPC")
	}
	if !strings.Contains(err.Error(), "task T1 not found") {
		t.Errorf("error should carry the daemon message, got: %v", err)
	}
}

func TestRunMemberRetriesOnceOn401WithCachedKey(t *testing.T) {
	fs, sock := newFakeStudio(t, func(req map[string]any) string {
		if req["method"] != "teams.run_member" {
			return errorReply(-32601, "unexpected method")
		}
		if got := authParam(t, req); got != "fresh-jwt" {
			return errorReply(401, "jwt rejected")
		}
		return resultReply(okRunMemberResult())
	})
	fs.onLogin = func(call int) string {
		jwt := "stale-jwt"
		if call >= 2 {
			jwt = "fresh-jwt"
		}
		return resultReply(map[string]any{"jwt": jwt, "expires_at": 4102444800})
	}
	c := New(sock)
	res, err := c.RunMember(context.Background(), "factory-ai", "req", "T1", sampleBrief())
	if err != nil {
		t.Fatalf("RunMember after 401 retry: %v", err)
	}
	if res.Status != "ok" {
		t.Errorf("want ok after retry, got %q", res.Status)
	}
	loopback, login := fs.counts()
	if loopback != 1 {
		t.Errorf("401 retry must re-login with the cached key, loopback_create called %d times", loopback)
	}
	if login != 2 {
		t.Errorf("want exactly two auth.login calls (bootstrap + re-login), got %d", login)
	}
}

func TestRunMemberErrorEnvelopeIsTyped(t *testing.T) {
	_, sock := newFakeStudio(t, func(req map[string]any) string {
		return errorReply(-32601, "Method not found: teams.run_member")
	})
	c := New(sock)
	_, err := c.RunMember(context.Background(), "factory-ai", "req", "T1", sampleBrief())
	if err == nil {
		t.Fatal("want error for rpc error envelope")
	}
	var rpcErr *studioError
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32601 {
		t.Fatalf("want *studioError code -32601, got %v", err)
	}
	if rpcErr.Message != "Method not found: teams.run_member" {
		t.Errorf("unexpected message: %q", rpcErr.Message)
	}
}

func TestRunUsageDecodesRows(t *testing.T) {
	_, sock := newFakeStudio(t, func(req map[string]any) string {
		if req["method"] != "teams.run_usage" {
			return errorReply(-32601, "unexpected method")
		}
		if got := authParam(t, req); got != "test-jwt" {
			return errorReply(401, "auth required")
		}
		params, _ := req["params"].(map[string]any)
		if params["team"] != "factory-ai" || params["task_id"] != "T1" {
			return errorReply(-32602, "run_usage params mismatch")
		}
		return resultReply(map[string]any{
			"usage": []map[string]any{
				{"attempt": 1, "status": "ok", "usage": map[string]any{"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}},
				{"attempt": 2, "status": "capped", "usage": map[string]any{"prompt_tokens": 20, "completion_tokens": 8, "total_tokens": 28}},
			},
		})
	})
	c := New(sock)
	rows, err := c.RunUsage(context.Background(), "factory-ai", "T1")
	if err != nil {
		t.Fatalf("RunUsage: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("want 2 usage rows, got %d", len(rows))
	}
	if rows[0].Attempt != 1 || rows[0].Status != "ok" || rows[0].Usage.PromptTokens != 10 || rows[0].Usage.CompletionTokens != 5 || rows[0].Usage.TotalTokens != 15 {
		t.Errorf("row 0 mismatch: %+v", rows[0])
	}
	if rows[1].Attempt != 2 || rows[1].Status != "capped" || rows[1].Usage.TotalTokens != 28 {
		t.Errorf("row 1 mismatch: %+v", rows[1])
	}
}

func TestRunUsageStatusErrorEnvelopeFails(t *testing.T) {
	_, sock := newFakeStudio(t, func(req map[string]any) string {
		return resultReply(map[string]any{"status": "error", "message": "unknown team"})
	})
	c := New(sock)
	_, err := c.RunUsage(context.Background(), "factory-ai", "T1")
	if err == nil || !strings.Contains(err.Error(), "unknown team") {
		t.Fatalf("want status-error mapped to a Go error, got %v", err)
	}
}

func TestEnsureAuthCachesCredentialsAcrossCalls(t *testing.T) {
	fs, sock := newFakeStudio(t, func(req map[string]any) string {
		if req["method"] != "teams.run_member" {
			return errorReply(-32601, "unexpected method")
		}
		if got := authParam(t, req); got != "test-jwt" {
			return errorReply(401, "auth required")
		}
		return resultReply(okRunMemberResult())
	})
	c := New(sock)
	brief := sampleBrief()
	for i := 0; i < 2; i++ {
		if _, err := c.RunMember(context.Background(), "factory-ai", "req", "T1", brief); err != nil {
			t.Fatalf("RunMember call %d: %v", i+1, err)
		}
	}
	loopback, login := fs.counts()
	if loopback != 1 || login != 1 {
		t.Errorf("credentials must be issued and exchanged once, got loopback=%d login=%d", loopback, login)
	}
}

func TestEnsureAuthBootstrapFailureFailsVisibly(t *testing.T) {
	fs, sock := newFakeStudio(t, func(req map[string]any) string {
		return errorReply(-32601, "unexpected method")
	})
	fs.onLoopback = func(call int) string {
		return resultReply(map[string]any{"status": "error", "message": "loopback issuance requires the trusted UDS control plane"})
	}
	c := New(sock)
	_, err := c.RunMember(context.Background(), "factory-ai", "req", "T1", sampleBrief())
	if err == nil {
		t.Fatal("want visible failure when loopback key issuance is denied")
	}
	if !strings.Contains(err.Error(), "loopback") {
		t.Errorf("error should name the loopback denial, got: %v", err)
	}
}

func TestCallRespectsCanceledContext(t *testing.T) {
	_, sock := newFakeStudio(t, func(req map[string]any) string {
		time.Sleep(2 * time.Second)
		return resultReply(map[string]any{})
	})
	c := New(sock)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan error, 1)
	go func() {
		done <- c.Call(ctx, "teams.list", map[string]any{}, &struct{}{})
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("want error on canceled context")
		}
	case <-time.After(time.Second):
		t.Fatal("Call did not return on canceled context")
	}
}

func TestNewNamedSetsKeyName(t *testing.T) {
	_, sock := newFakeStudio(t, nil)
	c := New(sock)
	if c.keyName != "factory-ai-m1" {
		t.Errorf("default key name: got %q, want factory-ai-m1", c.keyName)
	}
	named := NewNamed(sock, "factory-ai-p3")
	if named.keyName != "factory-ai-p3" {
		t.Errorf("NewNamed key name: got %q, want factory-ai-p3", named.keyName)
	}
	if named.socketPath != sock {
		t.Errorf("NewNamed socket path: got %q, want %q", named.socketPath, sock)
	}
}
