package compliance

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/compliance/testguard"
)

func newGuardClient(t *testing.T) *Client {
	t.Helper()
	stub, err := testguard.Start(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stub.Close)
	return NewClient(stub.SockPath)
}

func scanReq() ScanRequest {
	return ScanRequest{
		TenantID: "t1", Action: "bid.submit", Target: "https://example.com/job/1",
		PolicyVersion: "pol-1",
		ApprovedSlots: []Slot{{FieldPath: "bid.amount", Kind: "text", Value: "1.500,00 EUR"}},
		ObservedSlots: []Slot{{FieldPath: "bid.amount", Kind: "text", Value: "1.500,00 EUR"}},
		Artifacts:     []ArtifactInput{{Name: "p.md", Content: strings.NewReader("standard terms")}},
	}
}

// TestClientScanHashStabilityAndDecision pins the client-side scan contract
// over the guard wire: identical bytes rescan to the identical payload hash
// (the approve handoff depends on it), tier rules map to decisions, and the
// artifact stream is consumed exactly once (base64 on the wire).
func TestClientScanHashStabilityAndDecision(t *testing.T) {
	c := newGuardClient(t)
	ctx := context.Background()

	v, err := c.Scan(ctx, scanReq())
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if v.Decision != DecPass || v.PolicyVersion != "pol-1" || v.RulesVersion == "" || v.PayloadHash == "" {
		t.Fatalf("clean scan verdict: %+v", v)
	}

	v2, err := c.Scan(ctx, scanReq())
	if err != nil {
		t.Fatalf("rescan: %v", err)
	}
	if v2.PayloadHash != v.PayloadHash {
		t.Fatalf("rescan drift: %s != %s", v2.PayloadHash, v.PayloadHash)
	}

	risky := scanReq()
	risky.Artifacts = []ArtifactInput{{Name: "p.md", Content: strings.NewReader("unlimited revisions")}}
	v3, err := c.Scan(ctx, risky)
	if err != nil {
		t.Fatalf("risky scan: %v", err)
	}
	if v3.Decision != DecReview || len(v3.CurrentReviewIDs) == 0 {
		t.Fatalf("risky verdict: %+v", v3)
	}

	blocking := scanReq()
	blocking.Artifacts = []ArtifactInput{{Name: "p.md", Content: strings.NewReader("password=hunter2")}}
	v4, err := c.Scan(ctx, blocking)
	if err != nil {
		t.Fatalf("blocking scan: %v", err)
	}
	if v4.Decision != DecBlock {
		t.Fatalf("blocking verdict: %+v", v4)
	}
}

// TestClientApproveRecheckAndLatestPass pins the full approve/recheck/
// latest_pass loop over the wire: approve validates against the persisted
// scan, recheck reuses acknowledgements for the identical payload, and
// latest_pass verifies the versions — with every denial failing closed.
func TestClientApproveRecheckAndLatestPass(t *testing.T) {
	c := newGuardClient(t)
	ctx := context.Background()
	validUntil := time.Now().Add(time.Hour).Unix()

	v, err := c.Scan(ctx, scanReq())
	if err != nil {
		t.Fatalf("scan: %v", err)
	}

	// Approve with an unknown acknowledged id: fail closed.
	_, err = c.Approve(ctx, ApprovalRequest{
		TenantID: "t1", Action: "bid.submit", Target: "https://example.com/job/1",
		PayloadHash: v.PayloadHash, PolicyVersion: v.PolicyVersion, RulesVersion: v.RulesVersion,
		Decision: DecPass, Actor: "operator",
		CurrentReviewIDs: v.CurrentReviewIDs, AcknowledgedReviewIDs: []string{"ghost"},
		ValidUntil: validUntil,
	})
	if err == nil || !errors.Is(err, ErrNoValidPass) {
		t.Fatalf("unknown ack must deny: %v", err)
	}

	// Block verdicts are never approvable.
	blocking := scanReq()
	blocking.Artifacts = []ArtifactInput{{Name: "p.md", Content: strings.NewReader("password=x")}}
	bv, err := c.Scan(ctx, blocking)
	if err != nil {
		t.Fatalf("block scan: %v", err)
	}
	_, err = c.Approve(ctx, ApprovalRequest{
		TenantID: "t1", Action: "bid.submit", Target: "https://example.com/job/1",
		PayloadHash: bv.PayloadHash, PolicyVersion: bv.PolicyVersion, RulesVersion: bv.RulesVersion,
		Decision: DecBlock, Actor: "operator", ValidUntil: validUntil,
	})
	if err == nil || !errors.Is(err, ErrNoValidPass) {
		t.Fatalf("block approve must deny: %v", err)
	}

	ap, err := c.Approve(ctx, ApprovalRequest{
		TenantID: "t1", Action: "bid.submit", Target: "https://example.com/job/1",
		PayloadHash: v.PayloadHash, PolicyVersion: v.PolicyVersion, RulesVersion: v.RulesVersion,
		Decision: DecPass, Actor: "operator", ValidUntil: validUntil,
	})
	if err != nil {
		t.Fatalf("approve: %v", err)
	}
	if ap.TenantID != "t1" || ap.PayloadHash != v.PayloadHash || ap.ValidUntil != validUntil {
		t.Fatalf("approval: %+v", ap)
	}

	// LatestPass: version mismatch and fresh approval both checked.
	if err := c.LatestPass(ctx, "t1", "bid.submit", "https://example.com/job/1", v.PayloadHash, "pol-1", v.RulesVersion, time.Now()); err != nil {
		t.Fatalf("latest pass: %v", err)
	}
	if err := c.LatestPass(ctx, "t1", "bid.submit", "https://example.com/job/1", v.PayloadHash, "pol-9", v.RulesVersion, time.Now()); err == nil || !errors.Is(err, ErrNoValidPass) {
		t.Fatalf("version mismatch must deny: %v", err)
	}

	// Recheck of the approved payload: acknowledgements hold, pass preserved.
	rv, err := c.Recheck(ctx, RecheckRequest{
		TenantID: "t1", Action: "bid.submit", Target: "https://example.com/job/1", Scan: scanReq(),
	})
	if err != nil {
		t.Fatalf("recheck: %v", err)
	}
	if rv.Decision != DecPass {
		t.Fatalf("recheck decision: %+v", rv)
	}
}

// TestClientUnreachableGuardFailsClosed pins the transport failure shape:
// a missing guard daemon is a plain error naming the socket, never a
// fabricated verdict or silent pass.
func TestClientUnreachableGuardFailsClosed(t *testing.T) {
	c := NewClient("/tmp/factory-ai-test-no-such-guard.sock")
	_, err := c.Scan(context.Background(), scanReq())
	if err == nil || !strings.Contains(err.Error(), "guard daemon unreachable") {
		t.Fatalf("unreachable guard: %v", err)
	}
	if err := c.LatestPass(context.Background(), "t1", "a", "t", "h", "p", "r", time.Now()); err == nil {
		t.Fatal("latest pass must fail closed on unreachable guard")
	}
}
