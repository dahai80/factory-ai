package sidecar

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"sync"
	"time"
)

// Call timeouts: health answers in milliseconds, but a poll batch may fetch
// and MIME-parse up to poll_limit IMAP messages, and a send may negotiate a
// full SMTP dialogue — hence the generous default.
const (
	defaultCallTimeout = 120 * time.Second
	healthCallTimeout  = 15 * time.Second
)

// rpcError is the sidecar-side typed error object (numeric JSON-RPC code).
type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// RPCError is a sidecar-reported error surfaced to Go callers. Unlike
// transport failures it is NOT mapped onto ErrSidecarUnavailable: a
// sidecar-reported SMTP failure after an approved send is a real error the
// caller must see, not a silent draft-mode fallback.
type RPCError struct {
	Code    int
	Message string
}

func (e *RPCError) Error() string {
	return fmt.Sprintf("sidecar: rpc %d: %s", e.Code, e.Message)
}

// EmailAttachment is one attachment carried by a polled email; ContentB64
// is the base64-encoded raw file bytes.
type EmailAttachment struct {
	Name       string `json:"name"`
	ContentB64 string `json:"content_b64"`
}

// EmailLead is one inbound email the sidecar selected for ingestion.
type EmailLead struct {
	Subject     string            `json:"subject"`
	FromAddr    string            `json:"from_addr"`
	Body        string            `json:"body"`
	MessageID   string            `json:"message_id"`
	Attachments []EmailAttachment `json:"attachments"`
}

// SelectionRule mirrors config.SourceRule on the wire: the case-insensitive
// substring Matches must appear in the named Field. Rules are OR-combined
// and an empty set selects nothing (fail-closed, enforced sidecar-side).
type SelectionRule struct {
	Field   string `json:"field"`
	Matches string `json:"matches"`
}

// PollEmailParams carries the Go-parsed sources/email.yaml selection config
// to the sidecar. The credential is a keychain reference: the sidecar
// resolves the secret itself, so no plaintext secret ever crosses the IPC
// boundary. SeenPath persists the message-id dedup state across sidecar
// respawns (the Go lead.create UNIQUE index stays the authority).
type PollEmailParams struct {
	Host       string          `json:"host"`
	Username   string          `json:"username"`
	Folder     string          `json:"folder,omitempty"`
	PollLimit  int             `json:"poll_limit,omitempty"`
	Credential string          `json:"credential"`
	Rules      []SelectionRule `json:"rules"`
	SeenPath   string          `json:"seen_path"`
}

// ListEmailParams carries one read-only mailbox listing request. The
// credential is a keychain reference resolved sidecar-side; Limit is the
// caller-side page size (the sidecar clamps again: default 20, cap 50).
type ListEmailParams struct {
	Host       string `json:"host"`
	Username   string `json:"username"`
	Folder     string `json:"folder,omitempty"`
	Credential string `json:"credential"`
	Limit      int    `json:"limit,omitempty"`
}

// ListEmailMessage is one mailbox listing row: headers plus a body excerpt,
// never the full body or attachments (fetch_email carries those).
type ListEmailMessage struct {
	UID       int64  `json:"uid"`
	MessageID string `json:"message_id"`
	Subject   string `json:"subject"`
	FromAddr  string `json:"from_addr"`
	Date      string `json:"date"`
	Excerpt   string `json:"excerpt"`
}

// FetchEmailParams carries one read-only full-message fetch by UID.
type FetchEmailParams struct {
	Host       string `json:"host"`
	Username   string `json:"username"`
	Folder     string `json:"folder,omitempty"`
	Credential string `json:"credential"`
	UID        int64  `json:"uid"`
}

// SendConfig carries the SMTP connection the sidecar uses for outbound
// sends, resolved once from outbound.yaml at wiring time. Credential is the
// keychain reference (transmit credential preferred, base credential as
// fallback); the sidecar resolves the password itself. Username is the SMTP
// login name — when empty the sidecar falls back to From (the fusion-channel
// adapter precheck rejects an empty username, and most SMTP accounts log in
// with the sending address).
type SendConfig struct {
	Host       string `json:"host"`
	Port       int    `json:"port"`
	From       string `json:"from"`
	Username   string `json:"username"`
	Credential string `json:"credential"`
}

// IMAPHealth reports the credential + account static probe the sidecar runs
// when health params carry the email source values.
type IMAPHealth struct {
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

// HealthResult is the health RPC result. IMAP is present only when the
// probe inputs were provided.
type HealthResult struct {
	OK   bool        `json:"ok"`
	IMAP *IMAPHealth `json:"imap,omitempty"`
}

// HealthParams carries the optional IMAP probe inputs (sources/email.yaml
// values); the sidecar runs the probe only when all three are set.
type HealthParams struct {
	Host       string `json:"host,omitempty"`
	Username   string `json:"username,omitempty"`
	Credential string `json:"credential,omitempty"`
}

// Client is the real stdio JSON-RPC sidecar transport. It spawns
// `python main.py` on first use, serializes requests, and respawns the
// process on the next use after a transport failure. Safe for concurrent
// use (all access is mutex-serialized; email polling and sends never
// overlap, which the single process handles fine).
type Client struct {
	mu     sync.Mutex
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	nextID int

	python string
	script string
	env    []string
	send   SendConfig
}

// New validates the sidecar script exists and returns a client that spawns
// it on first use. python is resolved by the caller (venv python, python3
// fallbacks). An unreadable script is a construction-time error so wiring
// fails visibly instead of degrading silently.
func New(python, script string) (*Client, error) {
	if python == "" {
		return nil, errors.New("sidecar: python interpreter not resolved")
	}
	if script == "" {
		return nil, errors.New("sidecar: script path not resolved")
	}
	if _, err := os.Stat(script); err != nil {
		return nil, fmt.Errorf("sidecar: script %s unreadable: %w", script, err)
	}
	log.Printf("sidecar: client ready python=%s script=%s (spawn on first use)", python, script)
	return &Client{python: python, script: script, nextID: 1}, nil
}

// SetEnv adds environment variables for the sidecar process (test hook).
func (c *Client) SetEnv(env ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.env = append(c.env, env...)
}

// SetSendConfig registers the outbound SMTP connection params from
// outbound.yaml; SendEmail merges them into every send_email request.
func (c *Client) SetSendConfig(cfg SendConfig) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.send = cfg
}

// Healthy reports whether the sidecar process answers health.
func (c *Client) Healthy(ctx context.Context) bool {
	_, err := c.Health(ctx, HealthParams{})
	return err == nil
}

// Health runs the health RPC, optionally with the IMAP probe inputs.
func (c *Client) Health(ctx context.Context, params HealthParams) (HealthResult, error) {
	var res HealthResult
	err := c.callCtx(ctx, "health", params, healthCallTimeout, &res)
	if err != nil {
		return HealthResult{}, err
	}
	return res, nil
}

// CheckEmail runs the health + IMAP credential probe and maps any degraded
// leg onto an error for the readiness email leg.
func (c *Client) CheckEmail(ctx context.Context, params HealthParams) error {
	res, err := c.Health(ctx, params)
	if err != nil {
		return fmt.Errorf("sidecar health: %w", err)
	}
	if !res.OK {
		return errors.New("sidecar health: not ok")
	}
	if res.IMAP != nil && !res.IMAP.OK {
		return fmt.Errorf("imap probe: %s", res.IMAP.Detail)
	}
	return nil
}

// PollEmail fetches one inbound batch: the sidecar polls IMAP via the
// fusion-channel adapter, applies the selection rules, dedups by Message-ID,
// and returns the selected leads.
func (c *Client) PollEmail(ctx context.Context, params PollEmailParams) ([]EmailLead, error) {
	var res struct {
		Leads []EmailLead `json:"leads"`
	}
	if err := c.callCtx(ctx, "poll_email", params, defaultCallTimeout, &res); err != nil {
		return nil, err
	}
	return res.Leads, nil
}

// ListEmail fetches the newest mailbox headers through the sidecar's
// read-only IMAP path (source.browse backing). A sidecar-reported error
// surfaces as *RPCError, a transport failure as ErrSidecarUnavailable —
// callers fail closed, never degrade to an empty mailbox.
func (c *Client) ListEmail(ctx context.Context, params ListEmailParams) ([]ListEmailMessage, error) {
	var res struct {
		Messages []ListEmailMessage `json:"messages"`
	}
	if err := c.callCtx(ctx, "list_email", params, defaultCallTimeout, &res); err != nil {
		return nil, err
	}
	return res.Messages, nil
}

// FetchEmail fetches one full message by UID through the sidecar's read-only
// IMAP path (source.ingest backing). The result reuses the EmailLead wire
// shape; ingest maps it onto lead.Create exactly like the poller does.
func (c *Client) FetchEmail(ctx context.Context, params FetchEmailParams) (EmailLead, error) {
	var res EmailLead
	if err := c.callCtx(ctx, "fetch_email", params, defaultCallTimeout, &res); err != nil {
		return EmailLead{}, err
	}
	return res, nil
}

// SendEmail delivers one outbound email through the sidecar's
// fusion-channel SMTP path and returns the assigned Message-ID.
// Transport-level failures map onto ErrSidecarUnavailable (the draft-mode
// fallback signal); a sidecar-reported send failure is a real *RPCError.
// Implements Transport.
func (c *Client) SendEmail(req SendEmailRequest) (SendEmailResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultCallTimeout)
	defer cancel()
	c.mu.Lock()
	send := c.send
	c.mu.Unlock()
	params := map[string]any{
		"host":        send.Host,
		"port":        send.Port,
		"from":        send.From,
		"username":    sendUsername(send),
		"credential":  send.Credential,
		"to":          req.To,
		"subject":     req.Subject,
		"body":        req.Body,
		"in_reply_to": req.InReplyTo,
	}
	var res struct {
		MessageID string `json:"message_id"`
	}
	if err := c.callCtx(ctx, "send_email", params, defaultCallTimeout, &res); err != nil {
		return SendEmailResponse{}, err
	}
	return SendEmailResponse{MessageID: res.MessageID}, nil
}

// sendUsername resolves the SMTP login name for the send wire: an explicit
// SendConfig.Username wins, otherwise the From address (the fusion-channel
// adapter precheck rejects an empty username).
func sendUsername(cfg SendConfig) string {
	if cfg.Username != "" {
		return cfg.Username
	}
	return cfg.From
}

// Close stops the sidecar process if one is running.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.killLocked()
}

// IsUnavailable reports whether err is (or wraps) the draft-mode fallback
// sentinel ErrSidecarUnavailable.
func IsUnavailable(err error) bool {
	return errors.Is(err, ErrSidecarUnavailable)
}

// asRPCError exposes errors.As for *RPCError to package tests.
func asRPCError(err error, target **RPCError) bool {
	return errors.As(err, target)
}

// callCtx wraps call with the ctx deadline (whichever is shorter).
func (c *Client) callCtx(ctx context.Context, method string, params any, timeout time.Duration, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok {
		if d := time.Until(deadline); d < timeout {
			timeout = d
		}
	}
	return c.call(method, params, timeout, out)
}

// retryable reports whether a failed call may be re-attempted against a
// respawned process. send_email is NOT idempotent: a read timeout (or any
// transport failure) after the SMTP dialogue already completed would deliver
// the message a second time on retry. health and poll_email are pure reads,
// so they keep the respawn-once retry; send_email gets exactly one attempt
// and surfaces the failure as ErrSidecarUnavailable (draft-mode fallback
// handles re-delivery by re-running transmit on a fresh draft).
func retryable(method string) bool {
	return method != "send_email"
}

// call performs one RPC. On a transport failure (write error, read
// timeout/EOF, non-JSON reply line, reply id mismatch) the process is killed
// and — for retryable methods — respawned once for a second attempt
// (respawn-on-next-use); a sidecar-reported error surfaces as *RPCError, and
// anything still failing maps onto ErrSidecarUnavailable so callers apply
// their fail-closed fallbacks.
func (c *Client) call(method string, params any, timeout time.Duration, out any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	attempts := 2
	if !retryable(method) {
		attempts = 1
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if c.cmd == nil || c.stdin == nil {
			if err := c.spawnLocked(); err != nil {
				return fmt.Errorf("%w: %v", ErrSidecarUnavailable, err)
			}
		}
		c.nextID++
		id := c.nextID
		req, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
		if _, err := fmt.Fprintf(c.stdin, "%s\n", req); err != nil {
			c.killLocked()
			lastErr = err
			continue
		}
		line, err := c.readLineLocked(timeout)
		if err != nil {
			c.killLocked()
			lastErr = err
			continue
		}
		var env struct {
			ID     int             `json:"id"`
			Error  *rpcError       `json:"error"`
			Result json.RawMessage `json:"result"`
		}
		if err := json.Unmarshal([]byte(line), &env); err != nil {
			// A non-JSON reply line means the stream is corrupted or the
			// process is broken: treat it as a transport failure (kill +
			// respawn per retry policy), never a caller-facing plain error.
			c.killLocked()
			lastErr = fmt.Errorf("sidecar: bad reply for %s: %w", method, err)
			continue
		}
		if env.ID != id {
			// The reply does not answer this request (stale line, broken
			// process): transport failure — kill and respawn like a read
			// error so the next use starts from a clean stream.
			c.killLocked()
			lastErr = fmt.Errorf("sidecar: reply id %d does not match request id %d for %s", env.ID, id, method)
			continue
		}
		if env.Error != nil {
			return &RPCError{Code: env.Error.Code, Message: env.Error.Message}
		}
		if out == nil {
			return nil
		}
		if err := json.Unmarshal(env.Result, out); err != nil {
			return fmt.Errorf("sidecar: decode %s result: %w", method, err)
		}
		return nil
	}
	log.Printf("sidecar: %s unreachable after respawn: %v", method, lastErr)
	return fmt.Errorf("%w: %s failed after respawn", ErrSidecarUnavailable, method)
}

type readResult struct {
	line string
	err  error
}

// readLineLocked reads one reply line with a hard timeout. On timeout the
// process is killed by the caller, which unblocks the reader goroutine (the
// channel is buffered, so the goroutine never leaks).
func (c *Client) readLineLocked(timeout time.Duration) (string, error) {
	ch := make(chan readResult, 1)
	go func() {
		line, err := c.stdout.ReadString('\n')
		ch <- readResult{line, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return "", fmt.Errorf("sidecar: read reply: %w", r.err)
		}
		return r.line, nil
	case <-time.After(timeout):
		return "", fmt.Errorf("sidecar: reply timed out after %s", timeout)
	}
}

func (c *Client) spawnLocked() error {
	cmd := exec.Command(c.python, c.script)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = os.Stderr
	if len(c.env) > 0 {
		cmd.Env = append(os.Environ(), c.env...)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("sidecar: spawn %s: %w", c.script, err)
	}
	c.cmd, c.stdin, c.stdout = cmd, stdin, bufio.NewReader(stdout)
	log.Printf("sidecar: process started python=%s script=%s", c.python, c.script)
	return nil
}

func (c *Client) killLocked() {
	if c.cmd != nil && c.cmd.Process != nil {
		_ = c.stdin.Close()
		_ = c.cmd.Process.Kill()
		_ = c.cmd.Wait()
	}
	c.cmd, c.stdin, c.stdout = nil, nil, nil
}
