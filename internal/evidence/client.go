package evidence

// RemoteStore is the P1 settlement adapter (dahai80/fusion-evidence#2/#4):
// the content-addressed blob store authority moves to the fusion-evidence
// daemon's UDS JSON-RPC surface (evidence.publish_blob / recover_blob /
// add_hold / release_hold, v0.1.2). The local Store's file+DB machinery
// retires behind the same Publish/Recover signatures the RPC layer already
// consumes. Transport is newline-delimited JSON-RPC 2.0 over the daemon's
// UDS socket; auth is the daemon's 0600 token file (auto-generated
// server-side, never rotated). Declared sha256/length mismatches fail
// locally before any byte ships, and the daemon re-verifies (-32003).

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"
)

// RemoteStore talks to the fusion-evidence daemon at SockPath, authenticating
// with the token in TokenFile (0600, read per call).
type RemoteStore struct {
	SockPath  string
	TokenFile string
}

// maxRemotePublishBytes bounds the base64 payload shipped over the socket.
// The daemon streams to disk server-side; oversized evidence fails visible
// instead of buffering unbounded memory in this process.
const maxRemotePublishBytes = 64 << 20

type remoteError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *remoteError) Error() string {
	return fmt.Sprintf("evidence: fusion-evidence error %d: %s", e.Code, e.Message)
}

type remoteResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *remoteError    `json:"error"`
}

func (r *RemoteStore) token() (string, error) {
	if r.TokenFile == "" {
		return "", fmt.Errorf("evidence: fusion-evidence token file not configured")
	}
	raw, err := os.ReadFile(r.TokenFile)
	if err != nil {
		return "", fmt.Errorf("evidence: read token file: %w", err)
	}
	return strings.TrimSpace(string(raw)), nil
}

// call executes one newline-framed JSON-RPC request over a fresh UDS
// connection (the daemon handles one round trip per connection).
func (r *RemoteStore) call(ctx context.Context, method string, params any, result any) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", r.SockPath)
	if err != nil {
		return fmt.Errorf("evidence: fusion-evidence daemon unreachable at %s: %w", r.SockPath, err)
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if dl, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(dl); err != nil {
			return fmt.Errorf("evidence: set deadline: %w", err)
		}
	}
	line, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	if err != nil {
		return fmt.Errorf("evidence: encode request: %w", err)
	}
	if _, err := conn.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("evidence: write request: %w", err)
	}
	respRaw, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return fmt.Errorf("evidence: read response: %w", err)
	}
	var resp remoteResponse
	if err := json.Unmarshal([]byte(respRaw), &resp); err != nil {
		return fmt.Errorf("evidence: decode response: %w", err)
	}
	if resp.Error != nil {
		return resp.Error
	}
	if result != nil {
		if err := json.Unmarshal(resp.Result, result); err != nil {
			return fmt.Errorf("evidence: decode result: %w", err)
		}
	}
	return nil
}

// Publish ships the content to the fusion-evidence daemon. The declared
// sha256/length are verified locally first: a mismatch is the typed
// ErrEvidenceCorrupt and nothing leaves this process.
func (r *RemoteStore) Publish(ctx context.Context, in EvidenceInput) (string, error) {
	if in.TenantID == "" || in.Content == nil {
		return "", fmt.Errorf("%w: tenant and content are required", ErrInvalidInput)
	}
	if in.ExpectedSHA256 == "" || len(in.ExpectedSHA256) != 64 {
		return "", fmt.Errorf("%w: declared sha256 must be 64 hex chars", ErrInvalidInput)
	}
	if _, err := hex.DecodeString(in.ExpectedSHA256); err != nil {
		return "", fmt.Errorf("%w: declared sha256 is not hex", ErrInvalidInput)
	}
	data, err := io.ReadAll(io.LimitReader(in.Content, maxRemotePublishBytes+1))
	if err != nil {
		return "", fmt.Errorf("evidence: read content: %w", err)
	}
	if len(data) > maxRemotePublishBytes {
		return "", fmt.Errorf("evidence: content exceeds %d bytes; evidence publish fails visible", maxRemotePublishBytes)
	}
	if in.Length >= 0 && int64(len(data)) != in.Length {
		return "", fmt.Errorf("%w: declared length %d does not match content length %d", ErrEvidenceCorrupt, in.Length, len(data))
	}
	sum := sha256.Sum256(data)
	got := hex.EncodeToString(sum[:])
	if got != in.ExpectedSHA256 {
		return "", fmt.Errorf("%w: declared sha256 does not match content", ErrEvidenceCorrupt)
	}
	token, err := r.token()
	if err != nil {
		return "", err
	}
	var res struct {
		Digest string `json:"digest"`
		Bytes  int    `json:"bytes"`
	}
	params := map[string]any{
		"token":           token,
		"tenant_id":       in.TenantID,
		"content_b64":     base64.StdEncoding.EncodeToString(data),
		"expected_sha256": in.ExpectedSHA256,
		"expected_length": len(data),
		"hold_refs":       in.HoldRefs,
	}
	if err := r.call(ctx, "evidence.publish_blob", params, &res); err != nil {
		var rerr *remoteError
		if errors.As(err, &rerr) && rerr.Code == -32003 {
			return "", fmt.Errorf("%w: daemon rejected declared digest: %s", ErrEvidenceCorrupt, rerr.Message)
		}
		return "", err
	}
	return "sha256:" + res.Digest, nil
}

// Recover maps the daemon's typed recovery report onto the local
// RecoveryReport shape the RPC layer returns.
func (r *RemoteStore) Recover(ctx context.Context, now time.Time) (RecoveryReport, error) {
	var report RecoveryReport
	token, err := r.token()
	if err != nil {
		return report, err
	}
	var res struct {
		RemovedOrphans  []string `json:"removed_orphans"`
		GraceKept       []string `json:"grace_kept"`
		UnrecordedLoss  []string `json:"unrecorded_loss"`
		IncompletePurge []string `json:"incomplete_purge"`
	}
	if err := r.call(ctx, "evidence.recover_blob", map[string]any{"token": token, "now": now.UTC().Format(time.RFC3339)}, &res); err != nil {
		return report, err
	}
	return RecoveryReport{
		RemovedOrphans:  res.RemovedOrphans,
		GraceKept:       res.GraceKept,
		UnrecordedLoss:  res.UnrecordedLoss,
		IncompletePurge: res.IncompletePurge,
	}, nil
}

// Backend is the RPC-facing evidence surface: the local Store and the
// fusion-evidence RemoteStore both satisfy it. The P1 cutover swaps the
// implementation in main; the commercial RPC layer cannot tell the
// difference.
type Backend interface {
	Publish(ctx context.Context, in EvidenceInput) (string, error)
	Recover(ctx context.Context, now time.Time) (RecoveryReport, error)
}
