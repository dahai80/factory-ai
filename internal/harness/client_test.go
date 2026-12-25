package harness

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/harness/testdaemon"
)

func newClient(t *testing.T) *Client {
	t.Helper()
	stub, err := testdaemon.Start(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stub.Close)
	return NewClient(stub.SockPath)
}

// TestClientGateLifecycle pins the client-side gates contract over the
// wire: create returns the one-time CAS token, decide wins once, the token
// is consumed, and the loser's decide is the typed gate error.
func TestClientGateLifecycle(t *testing.T) {
	c := newClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	gateID, token, err := c.Create(ctx, "apr-abc123", map[string]any{"action": "quote-approve"})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if gateID == "" || token == "" {
		t.Fatalf("incomplete gate: %q %q", gateID, token)
	}

	st, err := c.Query(ctx, gateID)
	if err != nil || st.State != StatePending {
		t.Fatalf("query: %+v %v", st, err)
	}

	won, err := c.Decide(ctx, gateID, StateApproved, "factory-ai", token)
	if err != nil || won.State != StateApproved || won.DecidedBy != "factory-ai" {
		t.Fatalf("winning decide: %+v %v", won, err)
	}

	// Loser: same token replay (already consumed) — gate error.
	_, err = c.Decide(ctx, gateID, StateRejected, "factory-ai", token)
	if err == nil || !IsGateError(err) {
		t.Fatalf("double decide must be gate error: %v", err)
	}

	// Unknown gate: gate error too.
	_, err = c.Query(ctx, "gate_missing")
	if err == nil || !IsGateError(err) {
		t.Fatalf("unknown gate must be gate error: %v", err)
	}

	// Bad decision vocabulary: refused client-side.
	if _, err := c.Decide(ctx, gateID, "approve", "factory-ai", token); err == nil || !strings.Contains(err.Error(), "approved") {
		t.Fatalf("bad vocabulary must fail: %v", err)
	}
}

// TestClientUnreachableFailsClosed pins the transport failure shape.
func TestClientUnreachableFailsClosed(t *testing.T) {
	c := NewClient("/tmp/factory-ai-test-no-such-harness.sock")
	if _, _, err := c.Create(context.Background(), "apr-x", nil); err == nil || !strings.Contains(err.Error(), "unreachable") {
		t.Fatalf("unreachable create: %v", err)
	}
}
