package commercial

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDifferentIdempotencyKeyCannotRecreateHistoricalIntent(t *testing.T) {
	svc, _ := testService(t)
	if _, err := svc.CreateBid(context.Background(), bidRequest("bid-history", "opportunity-history", "account-a")); err != nil {
		t.Fatal(err)
	}
	replay := bidRequest("bid-history", "opportunity-history", "account-a")
	replay.IdempotencyKey = "mutation/different-key"
	if _, err := svc.CreateBid(context.Background(), replay); err == nil {
		t.Fatal("historical intent was overwritten through a new idempotency key")
	}
}

func TestReopenRequiresLatestPriorAndNoLiveOperation(t *testing.T) {
	svc, st := testService(t)
	publishBidPolicy(t, st, "account-a", 1)
	first, err := svc.CreateBid(context.Background(), bidRequest("bid-prior", "opportunity-prior", "account-a"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("reject-prior"), Kind: "bid", ID: first.ID, State: "rejected", ExpectedVersion: 0}); err != nil {
		t.Fatal(err)
	}
	second, err := reopenBid(t, svc, "bid-current", "opportunity-prior", "account-a", first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reopenBid(t, svc, "bid-stale-parent", "opportunity-prior", "account-a", first.ID); !errors.Is(err, ErrActiveIntent) {
		t.Fatalf("stale prior intent error=%v", err)
	}
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("reject-current"), Kind: "bid", ID: second.ID, State: "rejected", ExpectedVersion: 0}); err != nil {
		t.Fatal(err)
	}
	if _, err := reopenBid(t, svc, "bid-stale-parent", "opportunity-prior", "account-a", first.ID); !errors.Is(err, ErrPriorIntentRequired) {
		t.Fatalf("stale terminal prior intent error=%v", err)
	}
	if err := svc.createOperationPlaceholder(context.Background(), operationRequest{Mutation: mutation("prior-operation"), ID: "prior-operation", Kind: "bid", IntentID: second.ID, Action: "submit"}); err != nil {
		t.Fatal(err)
	}
	if _, err := reopenBid(t, svc, "bid-live-parent", "opportunity-prior", "account-a", second.ID); !errors.Is(err, ErrPendingOperation) {
		t.Fatalf("reopen with live prior operation error=%v", err)
	}
}

func TestAbandonRequiresEvidence(t *testing.T) {
	svc, _ := testService(t)
	bid, err := svc.CreateBid(context.Background(), bidRequest("bid-abandon", "opportunity-abandon", "account-a"))
	if err != nil {
		t.Fatal(err)
	}
	withoutEvidence := mutation("abandon-without-evidence")
	withoutEvidence.EvidenceRef = ""
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: withoutEvidence, Kind: "bid", ID: bid.ID, State: "abandoned", ExpectedVersion: 0}); !errors.Is(err, ErrEvidenceRequired) {
		t.Fatalf("abandon without evidence error=%v", err)
	}
}

func TestExpiredPolicyDoesNotAuthorizeReopen(t *testing.T) {
	svc, st := testService(t)
	publishBidPolicy(t, st, "account-a", 1)
	bid, err := svc.CreateBid(context.Background(), bidRequest("bid-policy-expiry", "opportunity-policy-expiry", "account-a"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("policy-expiry-reject"), Kind: "bid", ID: bid.ID, State: "rejected", ExpectedVersion: 0}); err != nil {
		t.Fatal(err)
	}
	req := bidRequest("bid-policy-expiry-reopen", "opportunity-policy-expiry", "account-a")
	req.PriorIntentID = bid.ID
	req.ReopenPolicy = publishPolicyKey("account-a", 1)
	req.Now = req.Now.Add(5000 * time.Second)
	if _, err := svc.CreateBid(context.Background(), req); err == nil {
		t.Fatal("expired policy authorized bid reopen")
	}
}
