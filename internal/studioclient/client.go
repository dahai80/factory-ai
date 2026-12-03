// Package studioclient is factory-ai's client for the agent-studio daemon:
// newline-framed JSON-RPC 2.0 over UDS with per-call dial, caller-chosen
// context deadlines, and the loopback key + JWT auth bootstrap shared with
// the readiness probes (contract: m1/recon-run-contract.md).
package studioclient

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"
)

// defaultKeyName is the loopback key label issued by EnsureAuth. Readiness
// keeps its historical "factory-ai-p3" label via NewNamed so no duplicate
// keys are issued for the same probe path.
const defaultKeyName = "factory-ai-m1"

// studioError is a JSON-RPC error envelope from the agent-studio daemon.
// The error string matches the historical probe detail format.
type studioError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *studioError) Error() string {
	return fmt.Sprintf("rpc error code=%d message=%q", e.Code, e.Message)
}

type studioResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *studioError    `json:"error"`
}

// RunResult is the inner result of teams.run_member. Status is the member
// run outcome (ok | capped | error per the run contract); capped/error are
// kill outcomes the caller records, not transport errors.
type RunResult struct {
	SubagentID  string `json:"subagent_id"`
	Member      string `json:"member"`
	Status      string `json:"status"`
	Summary     string `json:"summary"`
	ArtifactRef string `json:"artifact_ref"`
	TokensSpent int    `json:"tokens_spent"`
	Error       string `json:"error"`
}

// UsageRow is one teams.run_usage row: token counts per attempt, no USD.
type UsageRow struct {
	Attempt int    `json:"attempt"`
	Status  string `json:"status"`
	Usage   struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
}

// Client wraps one agent-studio UDS endpoint. It is safe for concurrent
// use; the auth cache is mutex-guarded.
type Client struct {
	socketPath string
	keyName    string

	// Auth state (agent-studio RPC auth enforcement): a loopback key is
	// issued once per process over the peer-uid-verified UDS
	// (apikey.loopback_create, pre-auth allowlisted for same-uid peers),
	// then exchanged for a JWT via auth.login. A rejected JWT is
	// re-logged-in with the cached key; the key is never re-issued.
	mu     sync.Mutex
	keyID  string
	key    string
	jwt    string
	jwtExp time.Time
}

// New builds a client for the agent-studio UDS at socketPath using the
// default "factory-ai-m1" loopback key name.
func New(socketPath string) *Client {
	return NewNamed(socketPath, defaultKeyName)
}

// NewNamed builds a client that requests the given loopback key name.
// Readiness passes "factory-ai-p3" to keep issuing the same key label it
// always has (controller ruling: no duplicate keys for the probe path).
func NewNamed(socketPath, keyName string) *Client {
	c := &Client{socketPath: socketPath, keyName: keyName}
	log.Printf("studioclient: ready socket=%s key_name=%s", socketPath, keyName)
	return c
}

// Call dials the agent-studio UDS and runs one newline-framed JSON-RPC 2.0
// call. The deadline comes from ctx alone — there is no hardcoded timeout,
// so callers pick per method (teams.run_member blocks for the whole run and
// needs a long deadline; probes keep their own short cap). result, when
// non-nil, receives the decoded result object. An error envelope decodes
// to *studioError.
func (c *Client) Call(ctx context.Context, method string, params map[string]any, result any) error {
	if params == nil {
		params = map[string]any{}
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", c.socketPath)
	if err != nil {
		return fmt.Errorf("dial %s: %w", c.socketPath, err)
	}
	defer conn.Close()
	// Honor cancelation during write/read even without a deadline: the
	// watchdog closes the conn, which unblocks the pending I/O.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if dl, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(dl); err != nil {
			return fmt.Errorf("set deadline: %w", err)
		}
	}
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  method,
		"params":  params,
	}
	line, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("encode request: %w", err)
	}
	if _, err := conn.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("write request: %w", err)
	}
	respLine, readErr := bufio.NewReader(conn).ReadString('\n')
	if readErr != nil && !(errors.Is(readErr, io.EOF) && strings.TrimSpace(respLine) != "") {
		return fmt.Errorf("read response: %w", readErr)
	}
	var resp studioResponse
	if err := json.Unmarshal([]byte(strings.TrimSpace(respLine)), &resp); err != nil {
		return fmt.Errorf("unparseable response %q: %w", strings.TrimSpace(respLine), err)
	}
	if resp.Error != nil {
		return resp.Error
	}
	if result != nil && len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, result); err != nil {
			return fmt.Errorf("unexpected %s result shape: %w", method, err)
		}
	}
	return nil
}

// EnsureAuth guarantees a cached, unexpired agent-studio JWT. The first
// call bootstraps credentials (loopback key issuance + auth.login); later
// calls only re-login when the cached JWT is at (or near) expiry. The key
// is never re-issued, so repeated calls do not litter the daemon key store.
func (c *Client) EnsureAuth(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.jwt != "" && time.Now().Before(c.jwtExp.Add(-30*time.Second)) {
		return nil
	}
	if c.key == "" {
		var created struct {
			Status    string `json:"status"`
			Message   string `json:"message"`
			KeyID     string `json:"key_id"`
			KeySecret string `json:"key_secret"`
		}
		if err := c.Call(ctx, "apikey.loopback_create", map[string]any{"name": c.keyName}, &created); err != nil {
			return err
		}
		if created.Status == "error" || created.KeySecret == "" {
			msg := created.Message
			if msg == "" {
				msg = "empty key_secret"
			}
			return fmt.Errorf("loopback key issuance failed: %s", msg)
		}
		c.keyID = created.KeyID
		c.key = created.KeySecret
		log.Printf("studioclient: loopback key issued key_name=%s key_id=%s", c.keyName, c.keyID)
	}
	var login struct {
		JWT       string `json:"jwt"`
		ExpiresAt int64  `json:"expires_at"`
	}
	if err := c.Call(ctx, "auth.login", map[string]any{"apikey": c.key}, &login); err != nil {
		return err
	}
	if login.JWT == "" {
		return fmt.Errorf("auth.login returned no jwt")
	}
	c.jwt = login.JWT
	if login.ExpiresAt > 0 {
		c.jwtExp = time.Unix(login.ExpiresAt, 0)
	} else {
		c.jwtExp = time.Now().Add(time.Hour)
	}
	return nil
}

// SetCachedAuth seeds the auth cache with a pre-existing key + JWT. It
// exists so callers migrating a previously issued key (and tests seeding a
// stale JWT to exercise the 401 re-login path) do not force a re-issue.
func (c *Client) SetCachedAuth(key, jwt string, exp time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.key = key
	c.jwt = jwt
	c.jwtExp = exp
}

// invalidateJWT drops the cached JWT so the next ensure re-logs-in with the
// cached key (no new key issuance).
func (c *Client) invalidateJWT() {
	c.mu.Lock()
	c.jwt = ""
	c.mu.Unlock()
}

// CallWithAuth runs method with the cached _auth JWT injected into params
// (the caller's map is not mutated). When no JWT is cached the call goes
// out unauthenticated — the daemon answers 401 and the retry bootstraps.
// A 401 response triggers exactly one re-auth (invalidate + EnsureAuth,
// re-login with the cached key) and one retry. teams.* business failures
// arriving as {"status":"error","message":...} inside a successful
// envelope are NOT handled here; the result-shaped methods below map them.
func (c *Client) CallWithAuth(ctx context.Context, method string, params map[string]any, result any) error {
	sent := make(map[string]any, len(params)+1)
	for k, v := range params {
		sent[k] = v
	}
	c.mu.Lock()
	jwt := c.jwt
	c.mu.Unlock()
	if jwt != "" {
		sent["_auth"] = map[string]any{"jwt": jwt}
	}
	err := c.Call(ctx, method, sent, result)
	var rpcErr *studioError
	if !errors.As(err, &rpcErr) || rpcErr.Code != 401 {
		return err
	}
	c.invalidateJWT()
	if authErr := c.EnsureAuth(ctx); authErr != nil {
		return fmt.Errorf("agent-studio auth bootstrap: %w", authErr)
	}
	c.mu.Lock()
	jwt = c.jwt
	c.mu.Unlock()
	sent["_auth"] = map[string]any{"jwt": jwt}
	return c.Call(ctx, method, sent, result)
}

// RunMember dispatches one member run via teams.run_member. It is
// SYNCHRONOUS: the call blocks until the member finishes, so ctx must
// carry a long deadline chosen by the caller. The brief is passed through
// verbatim (required fields per the spawn protocol: objective,
// output_format, tool_guidance, boundaries, token_budget, concurrency,
// depth). A {"status":"error","message":...} envelope inside a successful
// RPC maps to a Go error; a run ending capped/error stays a RunResult so
// the caller can record the kill outcome.
func (c *Client) RunMember(ctx context.Context, team, member, taskID string, brief map[string]any) (RunResult, error) {
	if err := c.EnsureAuth(ctx); err != nil {
		return RunResult{}, fmt.Errorf("agent-studio auth bootstrap: %w", err)
	}
	params := map[string]any{
		"team":    team,
		"member":  member,
		"task_id": taskID,
		"brief":   brief,
	}
	var env struct {
		Status  string    `json:"status"`
		Message string    `json:"message"`
		Result  RunResult `json:"result"`
	}
	if err := c.CallWithAuth(ctx, "teams.run_member", params, &env); err != nil {
		return RunResult{}, err
	}
	if env.Status != "" && env.Status != "ok" {
		return RunResult{}, fmt.Errorf("teams.run_member status %q: %s", env.Status, env.Message)
	}
	log.Printf("studioclient: run_member done team=%s member=%s task=%s status=%s tokens=%d", team, member, taskID, env.Result.Status, env.Result.TokensSpent)
	return env.Result, nil
}

// ErrTeamAlreadyRegistered reports that teams.register found the team
// already registered on this daemon. The studio team registry is in-memory
// per daemon process, so register is re-run before every dispatch and this
// outcome is tolerated by callers (plan ruling 10).
var ErrTeamAlreadyRegistered = errors.New("team already registered")

// RegisterTeam registers the team definition on the agent-studio daemon via
// teams.register. The definition is passed through verbatim (body-as-data:
// factory-ai owns the shape, the daemon validates it). A business failure
// arrives as {"status":"error","message":...} inside a successful RPC
// envelope; the "already registered" shape maps to ErrTeamAlreadyRegistered,
// any other status error or transport error returns as a plain error.
func (c *Client) RegisterTeam(ctx context.Context, definition map[string]any) error {
	if err := c.EnsureAuth(ctx); err != nil {
		return fmt.Errorf("agent-studio auth bootstrap: %w", err)
	}
	params := map[string]any{"definition": definition}
	var env struct {
		Status  string `json:"status"`
		Message string `json:"message"`
	}
	if err := c.CallWithAuth(ctx, "teams.register", params, &env); err != nil {
		return err
	}
	if env.Status != "" && env.Status != "ok" {
		if strings.Contains(strings.ToLower(env.Message), "already registered") {
			return fmt.Errorf("%w: %s", ErrTeamAlreadyRegistered, env.Message)
		}
		return fmt.Errorf("teams.register status %q: %s", env.Status, env.Message)
	}
	log.Printf("studioclient: register ok name=%v", definition["name"])
	return nil
}

// DisbandTeam removes the team from the agent-studio daemon registry via
// teams.disband (inboxes are kept). Used only to replace a stale
// definition before re-registering; a status error returns as an error.
func (c *Client) DisbandTeam(ctx context.Context, team string) error {
	if err := c.EnsureAuth(ctx); err != nil {
		return fmt.Errorf("agent-studio auth bootstrap: %w", err)
	}
	params := map[string]any{"team": team, "cleanup_inboxes": false}
	var env struct {
		Status  string `json:"status"`
		Message string `json:"message"`
	}
	if err := c.CallWithAuth(ctx, "teams.disband", params, &env); err != nil {
		return err
	}
	if env.Status != "" && env.Status != "ok" {
		return fmt.Errorf("teams.disband status %q: %s", env.Status, env.Message)
	}
	log.Printf("studioclient: disband ok team=%s", team)
	return nil
}

// ErrTaskDuplicate reports that teams.add_task found the task id already on
// the team board. Re-dispatch after a previous run re-creates the board task
// with the same id, so this outcome is tolerated by callers (plan ruling 10:
// the board task must exist before teams.run_member).
var ErrTaskDuplicate = errors.New("task already on board")

// AddTask creates one board task via teams.add_task. The harness run_member
// writes its result summary to the task board and fails with "unknown task"
// when the task_id is absent, so callers must add the task before every run.
// Only documented fields are sent (team, task_id, title, detail) — the daemon
// tolerates missing optional fields. A business failure arrives as
// {"status":"error","message":...} inside a successful RPC envelope; the
// "duplicate task id" shape maps to ErrTaskDuplicate, any other status error
// or transport error returns as a plain error.
func (c *Client) AddTask(ctx context.Context, team, taskID, title, detail string) error {
	if err := c.EnsureAuth(ctx); err != nil {
		return fmt.Errorf("agent-studio auth bootstrap: %w", err)
	}
	params := map[string]any{
		"team":    team,
		"task_id": taskID,
		"title":   title,
		"detail":  detail,
	}
	var env struct {
		Status  string `json:"status"`
		Message string `json:"message"`
	}
	if err := c.CallWithAuth(ctx, "teams.add_task", params, &env); err != nil {
		return err
	}
	if env.Status != "" && env.Status != "ok" {
		if strings.Contains(strings.ToLower(env.Message), "duplicate task id") {
			return fmt.Errorf("%w: %s", ErrTaskDuplicate, env.Message)
		}
		return fmt.Errorf("teams.add_task status %q: %s", env.Status, env.Message)
	}
	log.Printf("studioclient: add_task ok team=%s task=%s", team, taskID)
	return nil
}

// RunUsage fetches the token usage rows for one task via teams.run_usage.
// Token counts only — no USD cost; factory-ai applies its own pricing.
func (c *Client) RunUsage(ctx context.Context, team, taskID string) ([]UsageRow, error) {
	if err := c.EnsureAuth(ctx); err != nil {
		return nil, fmt.Errorf("agent-studio auth bootstrap: %w", err)
	}
	params := map[string]any{
		"team":    team,
		"task_id": taskID,
	}
	var env struct {
		Status  string     `json:"status"`
		Message string     `json:"message"`
		Usage   []UsageRow `json:"usage"`
	}
	if err := c.CallWithAuth(ctx, "teams.run_usage", params, &env); err != nil {
		return nil, err
	}
	if env.Status != "" && env.Status != "ok" {
		return nil, fmt.Errorf("teams.run_usage status %q: %s", env.Status, env.Message)
	}
	return env.Usage, nil
}
