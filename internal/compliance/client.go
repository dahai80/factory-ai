package compliance

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// Client is the P2 settlement adapter (issue #62, fusion-guard): the
// deterministic compliance scanner authority lives in the guard daemon's
// guard.compliance.scan/approve/recheck/latest_pass surface (rules_v1
// shipped by the guard, verdicts persisted guard-side). The local
// Scanner/rules engine retired with this cutover. Transport is
// newline-delimited JSON-RPC 2.0 over the guard UDS socket; auth is the
// daemon's peercred check (same uid, no token) plus per-call tenant
// authorization. Wire shapes are field-for-field the pre-cutover
// compliance.* RPC contract.
type Client struct {
	SockPath string
}

// NewClient returns a client for the guard daemon at sockPath.
func NewClient(sockPath string) *Client {
	return &Client{SockPath: sockPath}
}

// guardError is the guard's JSON-RPC error frame. Code vocabulary is the
// guard's stable set: -32001 unauthorized, -32002 rate limited, -32012
// compliance denied (fail-closed policy), -32010 engine, plus the standard
// JSON-RPC codes. The wire message is intentionally generic (leak-safe);
// detail lives in the guard's logs only.
type guardError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *guardError) Error() string {
	return fmt.Sprintf("compliance: guard error %d: %s", e.Code, e.Message)
}

type guardResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *guardError     `json:"error"`
}

// call executes one newline-framed JSON-RPC request over a fresh UDS
// connection (guard is thread-per-connection; one round trip per conn keeps
// the client stateless and fail-visible).
func (c *Client) call(ctx context.Context, method string, params any, result any) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", c.SockPath)
	if err != nil {
		return fmt.Errorf("compliance: guard daemon unreachable at %s: %w", c.SockPath, err)
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if dl, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(dl); err != nil {
			return fmt.Errorf("compliance: set deadline: %w", err)
		}
	}
	line, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return fmt.Errorf("compliance: encode request: %w", err)
	}
	if _, err := conn.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("compliance: write request: %w", err)
	}
	respLine, readErr := bufio.NewReader(conn).ReadString('\n')
	if readErr != nil && !(errors.Is(readErr, io.EOF) && respLine != "") {
		return fmt.Errorf("compliance: read guard response: %w", readErr)
	}
	var resp guardResponse
	if err := json.Unmarshal([]byte(respLine), &resp); err != nil {
		return fmt.Errorf("compliance: unparseable guard response %q: %w", respLine, err)
	}
	if resp.Error != nil {
		return mapGuardError(resp.Error)
	}
	if result != nil && len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, result); err != nil {
			return fmt.Errorf("compliance: unexpected %s result shape: %w", method, err)
		}
	}
	return nil
}

// mapGuardError types the guard's denial codes. ComplianceDenied is the
// fail-closed policy verdict (block not approvable, unknown acknowledged
// review, expired/missing approval, latest_pass denial); it surfaces as a
// plain error chained to ErrNoValidPass so consumers branch on the
// pre-cutover sentinel. Transport-level denials (unauthorized) stay
// distinct and never masquerade as policy outcomes.
func mapGuardError(e *guardError) error {
	switch e.Code {
	case -32012:
		return fmt.Errorf("%w: guard compliance denied", ErrNoValidPass)
	case -32001:
		return fmt.Errorf("compliance: guard refused caller: unauthorized")
	case -32602:
		return fmt.Errorf("%w: guard rejected params", ErrInvalidScan)
	default:
		return &guardError{Code: e.Code, Message: e.Message}
	}
}

// artifactWire is the guard's artifact frame: base64 content instead of a
// stream reader.
type artifactWire struct {
	Name        string `json:"name"`
	ContentB64  string `json:"content_b64,omitempty"`
	SOWDeclared bool   `json:"sow_declared"`
}

// scanParams renders a ScanRequest into the guard's flat scan shape
// (tenant_id lifted to the request top level by the callers).
func scanParams(req ScanRequest) (map[string]any, error) {
	arts := make([]artifactWire, 0, len(req.Artifacts))
	for _, a := range req.Artifacts {
		aw := artifactWire{Name: a.Name, SOWDeclared: a.SOWDeclared}
		if a.Content != nil {
			raw, err := io.ReadAll(a.Content)
			if err != nil {
				return nil, fmt.Errorf("compliance: read artifact %s: %w", a.Name, err)
			}
			aw.ContentB64 = base64.StdEncoding.EncodeToString(raw)
		}
		arts = append(arts, aw)
	}
	return map[string]any{
		"action":         req.Action,
		"target":         req.Target,
		"policy_version": req.PolicyVersion,
		"approved_slots": req.ApprovedSlots,
		"observed_slots": req.ObservedSlots,
		"artifacts":      arts,
	}, nil
}

// Scan runs the guard's deterministic scan; the verdict is persisted
// guard-side so approve can only honor decisions a real server-side scan
// produced for the exact payload.
func (c *Client) Scan(ctx context.Context, req ScanRequest) (Verdict, error) {
	scan, err := scanParams(req)
	if err != nil {
		return Verdict{}, err
	}
	scan["tenant_id"] = req.TenantID
	var out Verdict
	if err := c.call(ctx, "guard.compliance.scan", scan, &out); err != nil {
		return Verdict{}, err
	}
	return out, nil
}

// Approve persists one human approval for the exact verdict the operator
// saw (guard-side persistence). Block verdicts are never approvable;
// acknowledged IDs must be a subset of the presented current review IDs.
func (c *Client) Approve(ctx context.Context, req ApprovalRequest) (Approval, error) {
	var out Approval
	params, err := json.Marshal(req)
	if err != nil {
		return out, fmt.Errorf("compliance: encode approval: %w", err)
	}
	var raw json.RawMessage = params
	if err := c.call(ctx, "guard.compliance.approve", raw, &out); err != nil {
		return out, err
	}
	return out, nil
}

// Recheck reruns the scan (any Tier 1 hit blocks) and diffs the current
// prompts against the guard-persisted approval for the identical payload.
func (c *Client) Recheck(ctx context.Context, req RecheckRequest) (Verdict, error) {
	scan, err := scanParams(req.Scan)
	if err != nil {
		return Verdict{}, err
	}
	params := map[string]any{
		"tenant_id": req.TenantID,
		"action":    req.Action,
		"target":    req.Target,
		"scan":      scan,
	}
	var out Verdict
	if err := c.call(ctx, "guard.compliance.recheck", params, &out); err != nil {
		return Verdict{}, err
	}
	return out, nil
}

// LatestPass is the fail-closed guard the operations begin methods use:
// guard.compliance.latest_pass compares the latest pass approval against
// the current policy and rules versions. Any denial (missing, expired, or
// version-mismatched approval) is an error — never a silent pass.
func (c *Client) LatestPass(ctx context.Context, tenantID, action, target, payloadHash, policyVersion, rulesVersion string, now time.Time) error {
	params := map[string]any{
		"tenant_id":      tenantID,
		"action":         action,
		"target":         target,
		"payload_hash":   payloadHash,
		"policy_version": policyVersion,
		"rules_version":  rulesVersion,
	}
	var out struct {
		Valid         bool   `json:"valid"`
		ValidUntil    int64  `json:"valid_until"`
		PolicyVersion string `json:"policy_version"`
		RulesVersion  string `json:"rules_version"`
	}
	if err := c.call(ctx, "guard.compliance.latest_pass", params, &out); err != nil {
		return err
	}
	if !out.Valid {
		return fmt.Errorf("%w: guard reported no valid pass for payload=%s", ErrNoValidPass, short(payloadHash))
	}
	if out.PolicyVersion != policyVersion || out.RulesVersion != rulesVersion {
		return fmt.Errorf("%w: version mismatch policy=%s/%s rules=%s/%s", ErrNoValidPass, out.PolicyVersion, policyVersion, out.RulesVersion, rulesVersion)
	}
	return nil
}

func short(s string) string {
	if len(s) > 12 {
		return s[:12]
	}
	return s
}
