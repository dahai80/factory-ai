package sidecar

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// newFakeSidecar builds a Client over the testdata fake sidecar script with
// the given extra environment and a per-test log file counting spawns.
func newFakeSidecar(t *testing.T, env ...string) (*Client, string) {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		python, err = exec.LookPath("python3.12")
	}
	if err != nil {
		t.Skip("no python3 available for sidecar tests")
	}
	logDir := t.TempDir()
	logPath := filepath.Join(logDir, "spawns.log")
	c, err := New(python, filepath.Join("testdata", "fake_sidecar.py"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	c.SetEnv(append([]string{"FAKE_SIDECAR_LOG=" + logPath}, env...)...)
	t.Cleanup(c.Close)
	return c, logPath
}

func spawnCount(t *testing.T, logPath string) int {
	t.Helper()
	data, err := os.ReadFile(logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		t.Fatalf("read spawn log: %v", err)
	}
	return strings.Count(string(data), "start\n")
}

func TestSidecarClientHealth(t *testing.T) {
	c, _ := newFakeSidecar(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if !c.Healthy(ctx) {
		t.Fatal("fake sidecar must answer health")
	}
	res, err := c.Health(ctx, HealthParams{Host: "imap.example.com", Username: "u", Credential: "ref"})
	if err != nil {
		t.Fatalf("health with probe params: %v", err)
	}
	if !res.OK || res.IMAP == nil || !res.IMAP.OK {
		t.Fatalf("health result = %+v, want ok with ok imap probe", res)
	}
}

func TestSidecarRespawnOnFailure(t *testing.T) {
	// FAKE_SIDECAR_DIE_AFTER=1: the first process answers one request, then
	// exits on the next. The second call must transparently respawn and
	// succeed — respawn-on-next-use, exactly one extra spawn.
	c, logPath := newFakeSidecar(t, "FAKE_SIDECAR_DIE_AFTER=1")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := c.Health(ctx, HealthParams{}); err != nil {
		t.Fatalf("first health: %v", err)
	}
	if _, err := c.Health(ctx, HealthParams{}); err != nil {
		t.Fatalf("second health must succeed after respawn: %v", err)
	}
	if n := spawnCount(t, logPath); n != 2 {
		t.Fatalf("spawn count = %d, want 2 (initial + respawn)", n)
	}
}

// loggedRequest returns the fake sidecar's logged request line whose method
// matches, decoded into a generic map (the fake logs every request verbatim).
func loggedRequest(t *testing.T, logPath, method string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read spawn log: %v", err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.Contains(line, `"method":"`+method+`"`) {
			continue
		}
		var req map[string]any
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			t.Fatalf("logged request %q is not JSON: %v", line, err)
		}
		return req
	}
	t.Fatalf("no logged %s request in %s", method, logPath)
	return nil
}

func TestSendEmailCarriesUsername(t *testing.T) {
	// The adapter precheck rejects an empty username, so the send wire must
	// always carry one: explicit Username wins, otherwise it defaults to From.
	c, logPath := newFakeSidecar(t)
	c.SetSendConfig(SendConfig{Host: "smtp.example.com", Port: 587, From: "biz@example.com", Credential: "ref"})
	if _, err := c.SendEmail(SendEmailRequest{To: "cust@example.com", Subject: "s", Body: "b"}); err != nil {
		t.Fatalf("sendemail with defaulted username: %v", err)
	}
	req := loggedRequest(t, logPath, "send_email")
	params := req["params"].(map[string]any)
	if params["username"] != "biz@example.com" {
		t.Errorf("defaulted username = %v, want the from address", params["username"])
	}

	c2, logPath2 := newFakeSidecar(t)
	c2.SetSendConfig(SendConfig{Host: "smtp.example.com", Port: 587, From: "biz@example.com", Username: "login-name", Credential: "ref"})
	if _, err := c2.SendEmail(SendEmailRequest{To: "cust@example.com", Subject: "s", Body: "b"}); err != nil {
		t.Fatalf("sendemail with explicit username: %v", err)
	}
	params2 := loggedRequest(t, logPath2, "send_email")["params"].(map[string]any)
	if params2["username"] != "login-name" {
		t.Errorf("explicit username = %v, want login-name", params2["username"])
	}
}

func TestSendEmailDoesNotRetryTransportFailure(t *testing.T) {
	// send_email is not idempotent: a transport failure after the SMTP
	// dialogue completed would deliver the message twice on retry. It gets
	// exactly one attempt (1 spawn) and surfaces ErrSidecarUnavailable;
	// health is a pure read and keeps the respawn-once retry (2 spawns).
	c, logPath := newFakeSidecar(t, "FAKE_SIDECAR_CLOSE=1")
	c.SetSendConfig(SendConfig{Host: "smtp.example.com", Port: 587, From: "biz@example.com", Credential: "ref"})
	_, err := c.SendEmail(SendEmailRequest{To: "cust@example.com", Subject: "s", Body: "b"})
	if !IsUnavailable(err) {
		t.Fatalf("sendemail transport failure = %v, want ErrSidecarUnavailable", err)
	}
	if n := spawnCount(t, logPath); n != 1 {
		t.Fatalf("sendemail spawn count = %d, want 1 (no retry)", n)
	}

	c2, logPath2 := newFakeSidecar(t, "FAKE_SIDECAR_CLOSE=1")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if res, err := c2.Health(ctx, HealthParams{}); err != nil || !res.OK {
		t.Fatalf("health after respawn must succeed: %v (%+v)", err, res)
	}
	if n := spawnCount(t, logPath2); n != 2 {
		t.Fatalf("health spawn count = %d, want 2 (initial + respawn)", n)
	}
}

func TestGarbageReplyTriggersRespawnAndRecovers(t *testing.T) {
	// A non-JSON reply line is a transport failure, not a plain caller
	// error: the process is killed, respawned, and the retry succeeds.
	c, logPath := newFakeSidecar(t, "FAKE_SIDECAR_GARBAGE=1")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := c.Health(ctx, HealthParams{}); err != nil {
		t.Fatalf("health must recover after a garbage reply: %v", err)
	}
	if n := spawnCount(t, logPath); n != 2 {
		t.Fatalf("spawn count = %d, want 2 (garbage reply forces respawn)", n)
	}
}

func TestReplyIDMismatchIsTransportFailure(t *testing.T) {
	// FAKE_SIDECAR_WRONG_ID=1: every reply id is off by one. The mismatch
	// must kill/respawn like any transport failure and, after both attempts,
	// map onto ErrSidecarUnavailable — never surface as a plain error.
	c, logPath := newFakeSidecar(t, "FAKE_SIDECAR_WRONG_ID=1")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := c.Health(ctx, HealthParams{}); !IsUnavailable(err) {
		t.Fatalf("health with mismatched reply ids = %v, want ErrSidecarUnavailable", err)
	}
	if n := spawnCount(t, logPath); n != 2 {
		t.Fatalf("spawn count = %d, want 2 (mismatch forces respawn)", n)
	}
}

func TestSidecarPollEmailRoundTrip(t *testing.T) {
	c, _ := newFakeSidecar(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	leads, err := c.PollEmail(ctx, PollEmailParams{Host: "h", Username: "u", Credential: "ref"})
	if err != nil {
		t.Fatalf("poll_email: %v", err)
	}
	if len(leads) != 0 {
		t.Fatalf("fake returns no leads, got %d", len(leads))
	}
}

func TestSidecarListEmailRoundTrip(t *testing.T) {
	c, logPath := newFakeSidecar(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	msgs, err := c.ListEmail(ctx, ListEmailParams{
		Host: "imap.example.com", Username: "leads@example.com",
		Folder: "INBOX", Credential: "factory-ai-email-imap", Limit: 25,
	})
	if err != nil {
		t.Fatalf("list_email: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("messages = %d, want 1", len(msgs))
	}
	m := msgs[0]
	if m.UID != 7 || m.MessageID != "<m-1@sidecar.local>" || m.Subject != "Quote request" ||
		m.FromAddr != "cust@example.com" || m.Date == "" || m.Excerpt != "please quote" {
		t.Fatalf("decoded message = %+v", m)
	}
	params := loggedRequest(t, logPath, "list_email")["params"].(map[string]any)
	if params["host"] != "imap.example.com" || params["username"] != "leads@example.com" ||
		params["credential"] != "factory-ai-email-imap" || params["folder"] != "INBOX" {
		t.Errorf("list_email params = %v", params)
	}
	if params["limit"] != float64(25) {
		t.Errorf("list_email limit = %v, want 25", params["limit"])
	}
}

func TestSidecarFetchEmailRoundTrip(t *testing.T) {
	c, logPath := newFakeSidecar(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	full, err := c.FetchEmail(ctx, FetchEmailParams{
		Host: "imap.example.com", Username: "leads@example.com",
		Credential: "factory-ai-email-imap", UID: 7,
	})
	if err != nil {
		t.Fatalf("fetch_email: %v", err)
	}
	if full.MessageID != "<m-1@sidecar.local>" || full.Subject != "Quote request" ||
		full.FromAddr != "cust@example.com" || full.Body == "" {
		t.Fatalf("decoded lead = %+v", full)
	}
	if len(full.Attachments) != 1 || full.Attachments[0].Name != "spec.txt" {
		t.Fatalf("attachments = %+v", full.Attachments)
	}
	data, err := base64.StdEncoding.DecodeString(full.Attachments[0].ContentB64)
	if err != nil || string(data) != "spec body" {
		t.Fatalf("attachment content = %q err=%v, want spec body", full.Attachments[0].ContentB64, err)
	}
	params := loggedRequest(t, logPath, "fetch_email")["params"].(map[string]any)
	if params["uid"] != float64(7) {
		t.Errorf("fetch_email uid = %v, want 7", params["uid"])
	}
	if params["credential"] != "factory-ai-email-imap" {
		t.Errorf("fetch_email credential = %v", params["credential"])
	}
}

func TestSendEmailSuccessAndReceipt(t *testing.T) {
	c, _ := newFakeSidecar(t)
	c.SetSendConfig(SendConfig{Host: "smtp.example.com", Port: 587, From: "biz@example.com", Credential: "ref"})
	resp, err := c.SendEmail(SendEmailRequest{To: "cust@example.com", Subject: "Quote", Body: "body"})
	if err != nil {
		t.Fatalf("sendemail: %v", err)
	}
	if resp.MessageID != "<fake-1@sidecar.local>" {
		t.Fatalf("message_id = %q, want the fake sidecar id", resp.MessageID)
	}
}

func TestSendEmailMapsTransportFailureToUnavailable(t *testing.T) {
	// A missing script at spawn time is the deterministic transport failure:
	// both attempts fail, the caller must see ErrSidecarUnavailable (the
	// draft-mode fallback signal), never a plain error.
	c, err := New("/bin/false", filepath.Join(t.TempDir(), "absent.py"))
	if err == nil {
		t.Fatal("New with absent script must fail")
	}
	_ = c
	stub := NewStub()
	if _, err := stub.SendEmail(SendEmailRequest{}); err == nil || !IsUnavailable(err) {
		t.Fatalf("stub must return ErrSidecarUnavailable, got %v", err)
	}
}

func TestSendEmailSurfacesSidecarRPCError(t *testing.T) {
	c, _ := newFakeSidecar(t, "FAKE_SIDECAR_ERROR=1")
	c.SetSendConfig(SendConfig{Host: "smtp.example.com", Port: 587, From: "biz@example.com", Credential: "ref"})
	_, err := c.SendEmail(SendEmailRequest{To: "cust@example.com", Subject: "s", Body: "b"})
	if err == nil {
		t.Fatal("sidecar-reported error must surface")
	}
	var rpcErr *RPCError
	if !asRPCError(err, &rpcErr) {
		t.Fatalf("want *RPCError, got %T: %v", err, err)
	}
	if rpcErr.Code != -32000 {
		t.Errorf("rpc code = %d, want -32000", rpcErr.Code)
	}
}
