package ownership

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client is the P5 settlement adapter (issue #137, fusion-identity):
// ownership authority lives in the identity daemon's
// /v1/ownership/declare + /v1/ownership/get surface. The local lease
// lifecycle (issue/renew/quarantine/drain/cutover) retired with this
// cutover — declare (monotonic epoch floor) and get (structured missing
// state) are the whole contract now. Auth is the shared service token
// (FUSION_IDENTITY_SERVICE_TOKEN on both sides), sent as a bearer header
// and never logged.
type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

// NewClient returns a client for the identity daemon at baseURL. The HTTP
// client defaults to a 15s overall timeout; every call also takes a ctx.
func NewClient(baseURL, token string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		Token:   token,
		HTTP:    &http.Client{Timeout: 15 * time.Second},
	}
}

// DeclareRequest is the declare payload (identity contract #137): a
// positive epoch declared for one resource ref under one tenant.
type DeclareRequest struct {
	TenantID     string `json:"tenant_id"`
	ResourceType string `json:"resource_type"`
	ResourceRef  string `json:"resource_ref"`
	Epoch        int64  `json:"epoch"`
}

// DeclareResult mirrors the identity declare response.
type DeclareResult struct {
	Declared     bool   `json:"declared"`
	OwnerTenant  string `json:"owner_tenant"`
	ResourceType string `json:"resource_type"`
	ResourceRef  string `json:"resource_ref"`
	Epoch        int64  `json:"epoch"`
	Floor        int64  `json:"floor"`
}

// EpochBelowFloorError is the identity 409 body: the presented epoch does
// not exceed the persisted floor (monotonicity, fail visible).
type EpochBelowFloorError struct {
	ResourceRef string
	Epoch       int64
	Floor       int64
}

func (e *EpochBelowFloorError) Error() string {
	return fmt.Sprintf("ownership: epoch %d below floor %d for %s", e.Epoch, e.Floor, e.ResourceRef)
}

// Declare registers one ownership generation. Mapped identity failures:
// 409 epoch_below_floor → *EpochBelowFloorError; 404 unknown tenant; 403
// tenant not active; 401 bad service token. Each is a typed error, never a
// silent retry.
func (c *Client) Declare(ctx context.Context, req DeclareRequest) (DeclareResult, error) {
	var out DeclareResult
	if req.TenantID == "" || req.ResourceType == "" || req.ResourceRef == "" || req.Epoch <= 0 {
		return out, fmt.Errorf("ownership: declare requires tenant_id, resource_type, resource_ref and a positive epoch")
	}
	body, err := json.Marshal(req)
	if err != nil {
		return out, fmt.Errorf("ownership: encode declare: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/ownership/declare", strings.NewReader(string(body)))
	if err != nil {
		return out, fmt.Errorf("ownership: build declare request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+c.Token)
	status, respBody, err := c.do(ctx, httpReq)
	if err != nil {
		return out, err
	}
	if status == http.StatusConflict {
		var env struct {
			Error string `json:"error"`
			Epoch int64  `json:"epoch"`
			Floor int64  `json:"floor"`
		}
		if json.Unmarshal(respBody, &env) == nil && env.Error == "epoch_below_floor" {
			log.Printf("ownership: declare epoch regression ref=%s epoch=%d floor=%d", req.ResourceRef, req.Epoch, env.Floor)
			return out, &EpochBelowFloorError{ResourceRef: req.ResourceRef, Epoch: req.Epoch, Floor: env.Floor}
		}
		return out, fmt.Errorf("ownership: identity conflict %d: %s", status, strings.TrimSpace(string(respBody)))
	}
	if status < 200 || status >= 300 {
		return out, identityError(status, respBody)
	}
	if err := json.Unmarshal(respBody, &out); err != nil {
		return out, fmt.Errorf("ownership: decode identity response: %w", err)
	}
	log.Printf("ownership: declared tenant=%s ref=%s epoch=%d floor=%d", req.TenantID, req.ResourceRef, out.Epoch, out.Floor)
	return out, nil
}

// GetResult mirrors the identity get response. A missing resource is a
// STRUCTURED state (Declared=false, Error="ownership_missing"), never a
// transport error — this is the red-team defect fix carried into the move.
type GetResult struct {
	Declared     bool   `json:"declared"`
	Error        string `json:"error,omitempty"`
	OwnerTenant  string `json:"owner_tenant,omitempty"`
	ResourceType string `json:"resource_type,omitempty"`
	ResourceRef  string `json:"resource_ref"`
	Epoch        int64  `json:"epoch,omitempty"`
	Floor        int64  `json:"floor"`
}

// Missing reports whether the result is the structured ownership_missing
// state rather than a live declaration.
func (r GetResult) Missing() bool { return !r.Declared && r.Error == "ownership_missing" }

// Get reads one resource's ownership state by ref.
func (c *Client) Get(ctx context.Context, resourceRef string) (GetResult, error) {
	if resourceRef == "" {
		return GetResult{}, fmt.Errorf("ownership: get requires resource_ref")
	}
	q := url.Values{"resource_ref": []string{resourceRef}}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/v1/ownership/get?"+q.Encode(), nil)
	if err != nil {
		return GetResult{}, fmt.Errorf("ownership: build get request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.Token)
	var out GetResult
	status, respBody, err := c.do(ctx, httpReq)
	if err != nil {
		return out, err
	}
	if status < 200 || status >= 300 {
		return out, identityError(status, respBody)
	}
	if err := json.Unmarshal(respBody, &out); err != nil {
		return out, fmt.Errorf("ownership: decode identity response: %w", err)
	}
	if out.Missing() {
		log.Printf("ownership: get structured missing ref=%s floor=%d", resourceRef, out.Floor)
	} else {
		log.Printf("ownership: get ref=%s owner=%s epoch=%d floor=%d", resourceRef, out.OwnerTenant, out.Epoch, out.Floor)
	}
	return out, nil
}

// do executes one request and returns the status plus the raw body (capped
// at 1 MiB). Status-to-error mapping stays with the callers so declare can
// give 409 its typed treatment.
func (c *Client) do(ctx context.Context, req *http.Request) (int, []byte, error) {
	resp, err := c.HTTP.Do(req.WithContext(ctx))
	if err != nil {
		return 0, nil, fmt.Errorf("ownership: identity daemon unreachable: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("ownership: read identity response: %w", err)
	}
	return resp.StatusCode, body, nil
}

// identityError maps a non-2xx identity status to a typed error envelope
// (FastAPI {"detail": ...} or a plain body).
func identityError(status int, body []byte) error {
	switch status {
	case http.StatusNotFound:
		return fmt.Errorf("ownership: identity refused: unknown tenant (404)")
	case http.StatusForbidden:
		return fmt.Errorf("ownership: identity refused: tenant not active (403)")
	case http.StatusUnauthorized:
		return fmt.Errorf("ownership: identity refused: invalid service token (401)")
	}
	var env struct {
		Detail json.RawMessage `json:"detail"`
	}
	msg := strings.TrimSpace(string(body))
	if json.Unmarshal(body, &env) == nil && len(env.Detail) > 0 {
		msg = string(env.Detail)
	}
	return fmt.Errorf("ownership: identity error %d: %s", status, msg)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
