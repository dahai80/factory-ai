package harness

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
)

// Client is the P3 settlement adapter (issues #474/#479, fusion-harness):
// the fusion-harness daemon's gates CAS is the decision-concurrency
// authority for human approvals — exactly one decide wins per gate, the
// winner consumes the CAS token, and a double-decide loser gets a typed
// error. Persistence (SQLite rows, hash-chained events, price snapshots,
// the list verb) stays factory-ai-side; the gate is the single-winner
// primitive only. Transport is newline-delimited JSON-RPC 2.0 over the
// harness UDS socket (no transport auth — local same-uid daemon, matching
// the harness contract).
type Client struct {
	SockPath string
}

// NewClient returns a client for the harness daemon at sockPath.
func NewClient(sockPath string) *Client {
	return &Client{SockPath: sockPath}
}

// gateError is the harness error frame. The gates surface uses STRING codes
// (issue #479: "gate_error" so a double-decide loser can read why); other
// codes are the harness string vocabulary ("method_not_found",
// "invalid_params") or a numeric JSON-RPC code.
type gateError struct {
	Code    json.RawMessage `json:"code"`
	Message string          `json:"message"`
}

func (e *gateError) Error() string {
	return fmt.Sprintf("harness: gate error %s: %s", string(e.Code), e.Message)
}

// IsGateError reports whether the error is the harness gates CAS refusal
// vocabulary ("gate_error"): unknown gate, already-decided gate, or CAS
// token mismatch.
func IsGateError(err error) bool {
	var ge *gateError
	if errors.As(err, &ge) {
		return string(ge.Code) == `"gate_error"`
	}
	return false
}

type harnessResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *gateError      `json:"error"`
}

// call executes one newline-framed JSON-RPC request over a fresh UDS
// connection (harness is thread-per-connection; one round trip per conn
// keeps the client stateless and fail-visible).
func (c *Client) call(ctx context.Context, method string, params any, result any) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", c.SockPath)
	if err != nil {
		return fmt.Errorf("harness: daemon unreachable at %s: %w", c.SockPath, err)
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if dl, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(dl); err != nil {
			return fmt.Errorf("harness: set deadline: %w", err)
		}
	}
	line, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return fmt.Errorf("harness: encode request: %w", err)
	}
	if _, err := conn.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("harness: write request: %w", err)
	}
	respLine, readErr := bufio.NewReader(conn).ReadString('\n')
	if readErr != nil && !(errors.Is(readErr, io.EOF) && respLine != "") {
		return fmt.Errorf("harness: read harness response: %w", readErr)
	}
	var resp harnessResponse
	if err := json.Unmarshal([]byte(respLine), &resp); err != nil {
		return fmt.Errorf("harness: unparseable harness response %q: %w", respLine, err)
	}
	if resp.Error != nil {
		return resp.Error
	}
	if result != nil && len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, result); err != nil {
			return fmt.Errorf("harness: unexpected %s result shape: %w", method, err)
		}
	}
	return nil
}

// Create opens one human-approval gate. The returned CAS token is the
// deciding credential — it is returned exactly once and is NOT queryable;
// the caller persists it alongside the approval row.
func (c *Client) Create(ctx context.Context, ref string, payload map[string]any) (gateID, casToken string, err error) {
	if ref == "" {
		return "", "", fmt.Errorf("harness: gates.create requires a non-empty ref")
	}
	params := map[string]any{
		"gate_type": "human_approval",
		"ref":       ref,
		"payload":   payload,
	}
	var out struct {
		GateID   string `json:"gate_id"`
		CasToken string `json:"cas_token"`
	}
	if err := c.call(ctx, "gates.create", params, &out); err != nil {
		return "", "", err
	}
	if out.GateID == "" || out.CasToken == "" {
		return "", "", fmt.Errorf("harness: gates.create returned an incomplete gate (id=%q token=%t)", out.GateID, out.CasToken != "")
	}
	return out.GateID, out.CasToken, nil
}

// GateState mirrors gates.query / the gates.decide result: the
// post-decision state of one gate.
type GateState struct {
	GateID    string  `json:"gate_id"`
	State     string  `json:"state"`
	DecidedBy string  `json:"decided_by"`
	DecidedAt float64 `json:"decided_at"`
}

// Gate states returned by the harness.
const (
	StatePending  = "pending"
	StateApproved = "approved"
	StateRejected = "rejected"
)

// Query reads one gate's current state. An unknown gate is a gate error
// (the authority is in-memory; a harness restart drops its gates).
func (c *Client) Query(ctx context.Context, gateID string) (GateState, error) {
	var out GateState
	if err := c.call(ctx, "gates.query", map[string]any{"gate_id": gateID}, &out); err != nil {
		return GateState{}, err
	}
	return out, nil
}

// Decide performs the compare-and-swap decide: it succeeds only when
// cas_token matches the gate's current token and the gate is still pending;
// the winner consumes the token. decision is "approved" or "rejected" (the
// harness vocabulary — callers map from approve/reject).
func (c *Client) Decide(ctx context.Context, gateID, decision, actor, casToken string) (GateState, error) {
	if actor == "" {
		return GateState{}, fmt.Errorf("harness: gates.decide requires a non-empty actor")
	}
	if decision != StateApproved && decision != StateRejected {
		return GateState{}, fmt.Errorf("harness: decision must be %q or %q, got %q", StateApproved, StateRejected, decision)
	}
	var out GateState
	params := map[string]any{
		"gate_id":   gateID,
		"decision":  decision,
		"actor":     actor,
		"cas_token": casToken,
	}
	if err := c.call(ctx, "gates.decide", params, &out); err != nil {
		return GateState{}, err
	}
	return out, nil
}
