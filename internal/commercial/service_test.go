package commercial

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/accesspolicy"
	"github.com/dahai80/factory-ai/internal/store"
)

func testService(t *testing.T) (*Service, *store.Store) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "commercial.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	return New(st, accesspolicy.New(st)), st
}

func mutation(id string) Mutation {
	return Mutation{TenantID: "tenant-1", Actor: "operator-1", EvidenceRef: "evidence/" + id, IdempotencyKey: "mutation/" + id, Now: time.Unix(1000, 0)}
}

func bidRequest(id, opportunity, account string) BidRequest {
	return BidRequest{Mutation: mutation(id), ID: id, OpportunityID: opportunity, AccountID: account, Platform: "freelancer"}
}

func publishBidPolicy(t *testing.T, st *store.Store, account string, version int64) {
	t.Helper()
	key := publishPolicyKey(account, version)
	_, err := accesspolicy.New(st).Publish(context.Background(), version-1, accesspolicy.Policy{PolicyKey: key, Mode: "execute", AllowedOrigins: []string{"https://www.freelancer.com"}, AllowedFields: []string{"bid"}, RetentionDays: 30, ModelScope: accesspolicy.ModelScope{NoLLM: true}, EvidenceRef: "evidence/policy", ReviewedBy: "operator-1", ReviewedAt: 100, ExpiresAt: 5000})
	if err != nil {
		t.Fatal(err)
	}
}

func publishPolicyKey(account string, version int64) accesspolicy.PolicyKey {
	return accesspolicy.PolicyKey{TenantID: "tenant-1", Platform: "freelancer", AccountID: account, Channel: "api", Action: "bid", Version: version}
}

func reopenBid(t *testing.T, svc *Service, id, opportunity, account, prior string) (Intent, error) {
	t.Helper()
	req := bidRequest(id, opportunity, account)
	req.PriorIntentID = prior
	req.ReopenPolicy = accesspolicy.PolicyKey{TenantID: "tenant-1", Platform: "freelancer", AccountID: account, Channel: "api", Action: "bid", Version: 1}
	return svc.CreateBid(context.Background(), req)
}

func TestBidTerminalExceptionsRequirePriorIntentAndPolicy(t *testing.T) {
	svc, st := testService(t)
	publishBidPolicy(t, st, "account-a", 1)
	for _, state := range []string{"rejected", "expired", "lost", "withdrawn", "abandoned"} {
		t.Run(state, func(t *testing.T) {
			opportunity := "opportunity-" + state
			first, err := svc.CreateBid(context.Background(), bidRequest("bid-first-"+state, opportunity, "account-a"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("close-" + state), Kind: "bid", ID: first.ID, State: state, ExpectedVersion: first.Version}); err != nil {
				t.Fatal(err)
			}
			withoutPrior := bidRequest("bid-no-prior-"+state, opportunity, "account-a")
			if _, err := svc.CreateBid(context.Background(), withoutPrior); !errors.Is(err, ErrPriorIntentRequired) {
				t.Fatalf("reopen without prior error=%v", err)
			}
			second, err := reopenBid(t, svc, "bid-second-"+state, opportunity, "account-a", first.ID)
			if err != nil || second.Version != 0 {
				t.Fatalf("reopened bid=%+v error=%v", second, err)
			}
		})
	}
}

func TestActiveBidIsExclusiveAcrossAccountsAndConcurrentWriters(t *testing.T) {
	svc, _ := testService(t)
	if _, err := svc.CreateBid(context.Background(), bidRequest("bid-a", "opportunity-shared", "account-a")); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateBid(context.Background(), bidRequest("bid-b", "opportunity-shared", "account-b")); !errors.Is(err, ErrActiveIntent) {
		t.Fatalf("cross-account active bid error=%v", err)
	}
	first, err := svc.CreateBid(context.Background(), bidRequest("bid-awarded", "opportunity-awarded", "account-a"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("submit-award"), Kind: "bid", ID: first.ID, State: "submitted", ExpectedVersion: 0}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("award"), Kind: "bid", ID: first.ID, State: "awarded", ExpectedVersion: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := reopenBid(t, svc, "bid-after-award", "opportunity-awarded", "account-a", first.ID); !errors.Is(err, ErrActiveIntent) {
		t.Fatalf("awarded bid reopen error=%v", err)
	}

	path := filepath.Join(t.TempDir(), "race.db")
	one, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close()
	if err := one.Migrate(); err != nil {
		t.Fatal(err)
	}
	two, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer two.Close()
	services := []*Service{New(one, nil), New(two, nil)}
	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for i, service := range services {
		wg.Add(1)
		go func(i int, service *Service) {
			defer wg.Done()
			<-start
			_, err := service.CreateBid(context.Background(), bidRequest(fmt.Sprintf("bid-race-%d", i), "opportunity-race", fmt.Sprintf("account-%d", i)))
			errs <- err
		}(i, service)
	}
	close(start)
	wg.Wait()
	close(errs)
	successes, conflicts := 0, 0
	for err := range errs {
		if err == nil {
			successes++
		} else if errors.Is(err, ErrActiveIntent) {
			conflicts++
		} else {
			t.Fatalf("unexpected concurrent create error=%v", err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("concurrent creates successes=%d conflicts=%d", successes, conflicts)
	}
}

func TestMutationIdempotencyAndVersionConflict(t *testing.T) {
	svc, _ := testService(t)
	req := bidRequest("bid-idempotent", "opportunity-idempotent", "account-a")
	first, err := svc.CreateBid(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.CreateBid(context.Background(), req)
	if err != nil || second != first {
		t.Fatalf("idempotent create=%+v first=%+v error=%v", second, first, err)
	}
	changed := req
	changed.AccountID = "account-b"
	if _, err := svc.CreateBid(context.Background(), changed); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("changed idempotency payload error=%v", err)
	}
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("stale"), Kind: "bid", ID: first.ID, State: "submitted", ExpectedVersion: 1}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale transition error=%v", err)
	}
}

func TestAcceptedDeliveryPermanentlyOccupiesMilestone(t *testing.T) {
	svc, _ := testService(t)
	created, err := svc.CreateDelivery(context.Background(), DeliveryRequest{Mutation: mutation("delivery-1"), ID: "delivery-1", MilestoneID: "milestone-1", Round: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		state   string
		version int64
	}{{"awaiting_delivery", 0}, {"artifact_uploaded", 1}, {"pending_acceptance", 2}, {"client_accepted", 3}} {
		created, err = svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("delivery-" + step.state), Kind: "delivery", ID: created.ID, State: step.state, ExpectedVersion: step.version})
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("accepted-regression"), Kind: "delivery", ID: created.ID, State: "rejected", ExpectedVersion: 4}); !errors.Is(err, ErrAcceptedImmutable) {
		t.Fatalf("accepted regression error=%v", err)
	}
	if _, err := svc.Freeze(context.Background(), FreezeRequest{Mutation: mutation("accepted-freeze"), Kind: "delivery", ID: created.ID, ExpectedVersion: 4, Reason: "late dispute"}); !errors.Is(err, ErrAcceptedImmutable) {
		t.Fatalf("accepted freeze error=%v", err)
	}
	if _, err := svc.CreateDelivery(context.Background(), DeliveryRequest{Mutation: mutation("delivery-2"), ID: "delivery-2", MilestoneID: "milestone-1", Round: 2}); !errors.Is(err, ErrActiveIntent) {
		t.Fatalf("new round after acceptance error=%v", err)
	}
}

func TestRejectedDeliveryCanOpenNextRoundOnlyAfterOperationsClose(t *testing.T) {
	svc, _ := testService(t)
	delivery, err := svc.CreateDelivery(context.Background(), DeliveryRequest{Mutation: mutation("delivery-round-1"), ID: "delivery-round-1", MilestoneID: "milestone-round", Round: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.createOperationPlaceholder(context.Background(), operationRequest{Mutation: mutation("operation-1"), ID: "operation-1", Kind: "delivery", IntentID: delivery.ID, Action: "submit"}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("reject-pending"), Kind: "delivery", ID: delivery.ID, State: "rejected", ExpectedVersion: 0}); !errors.Is(err, ErrPendingOperation) {
		t.Fatalf("rejection with live operation error=%v", err)
	}
	rejectWithoutEvidence := mutation("reject-no-evidence")
	rejectWithoutEvidence.EvidenceRef = ""
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: rejectWithoutEvidence, Kind: "delivery", ID: delivery.ID, State: "rejected", ExpectedVersion: 0}); !errors.Is(err, ErrEvidenceRequired) {
		t.Fatalf("rejection without evidence error=%v", err)
	}
}

func TestDeliveryFreezeBlocksLateResultsButNotNewMilestone(t *testing.T) {
	svc, _ := testService(t)
	delivery, err := svc.CreateDelivery(context.Background(), DeliveryRequest{Mutation: mutation("delivery-freeze"), ID: "delivery-freeze", MilestoneID: "milestone-old", Round: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Freeze(context.Background(), FreezeRequest{Mutation: mutation("freeze"), Kind: "delivery", ID: delivery.ID, ExpectedVersion: 0, Reason: "client dispute"}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("late-accept"), Kind: "delivery", ID: delivery.ID, State: "client_accepted", ExpectedVersion: 0}); !errors.Is(err, ErrFrozen) {
		t.Fatalf("late result unfroze delivery error=%v", err)
	}
	if _, err := svc.CreateDelivery(context.Background(), DeliveryRequest{Mutation: mutation("delivery-new-scope"), ID: "delivery-new-scope", MilestoneID: "milestone-new", Round: 1}); err != nil {
		t.Fatalf("scope change did not create independent milestone: %v", err)
	}
}

func TestExternalActionTargetAndOperationEffectKeys(t *testing.T) {
	svc, _ := testService(t)
	first, err := svc.CreateExternalAction(context.Background(), ExternalActionRequest{Mutation: mutation("external-1"), ID: "external-1", TargetRef: "HTTPS://EXAMPLE.COM/repo/issues/1", ActionType: "claim"})
	if err != nil {
		t.Fatal(err)
	}
	if first.TargetRef != "https://example.com/repo/issues/1" {
		t.Fatalf("normalized target=%q", first.TargetRef)
	}
	if _, err := svc.CreateExternalAction(context.Background(), ExternalActionRequest{Mutation: mutation("external-2"), ID: "external-2", TargetRef: "https://example.com/repo/issues/1", ActionType: "publish"}); err != nil {
		t.Fatalf("different action was incorrectly deduped: %v", err)
	}
	if _, err := svc.CreateExternalAction(context.Background(), ExternalActionRequest{Mutation: mutation("external-3"), ID: "external-3", TargetRef: "https://example.com/repo/issues/1", ActionType: "claim"}); !errors.Is(err, ErrActiveIntent) {
		t.Fatalf("duplicate external effect error=%v", err)
	}
	if err := svc.createOperationPlaceholder(context.Background(), operationRequest{Mutation: mutation("operation-upload"), ID: "operation-upload", Kind: "external", IntentID: first.ID, Action: "upload"}); err != nil {
		t.Fatal(err)
	}
	if err := svc.createOperationPlaceholder(context.Background(), operationRequest{Mutation: mutation("operation-notify"), ID: "operation-notify", Kind: "external", IntentID: first.ID, Action: "notify"}); !errors.Is(err, ErrPendingOperation) {
		t.Fatalf("second live operation error=%v", err)
	}
}

func TestBidReopenRejectsAnotherTenantsPolicy(t *testing.T) {
	svc, st := testService(t)
	publishBidPolicy(t, st, "account-a", 1)
	key := accesspolicy.PolicyKey{TenantID: "tenant-other", Platform: "freelancer", AccountID: "account-a", Channel: "api", Action: "bid", Version: 1}
	if _, err := accesspolicy.New(st).Publish(context.Background(), 0, accesspolicy.Policy{PolicyKey: key, Mode: "execute", RetentionDays: 30, ModelScope: accesspolicy.ModelScope{NoLLM: true}, EvidenceRef: "evidence/other-policy", ReviewedBy: "operator-other", ReviewedAt: 100, ExpiresAt: 5000}); err != nil {
		t.Fatal(err)
	}
	first, err := svc.CreateBid(context.Background(), bidRequest("bid-cross-tenant-first", "opportunity-cross-tenant", "account-a"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Transition(context.Background(), TransitionRequest{Mutation: mutation("cross-tenant-close"), Kind: "bid", ID: first.ID, State: "rejected", ExpectedVersion: 0}); err != nil {
		t.Fatal(err)
	}
	req := bidRequest("bid-cross-tenant-reopen", "opportunity-cross-tenant", "account-a")
	req.PriorIntentID = first.ID
	req.ReopenPolicy = key
	if _, err := svc.CreateBid(context.Background(), req); err == nil {
		t.Fatal("another tenant's policy authorized bid reopen")
	}
}

func TestOperationReservationIdempotentReplay(t *testing.T) {
	svc, st := testService(t)
	bid, err := svc.CreateBid(context.Background(), bidRequest("bid-operation-replay", "opportunity-operation-replay", "account-a"))
	if err != nil {
		t.Fatal(err)
	}
	req := operationRequest{Mutation: mutation("operation-replay"), ID: "operation-replay", Kind: "bid", IntentID: bid.ID, Action: "submit"}
	if err := svc.createOperationPlaceholder(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if err := svc.createOperationPlaceholder(context.Background(), req); err != nil {
		t.Fatalf("identical reservation replay: %v", err)
	}
	var operationRows, eventRows int
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM operation WHERE tenant_id = 'tenant-1' AND id = 'operation-replay'").Scan(&operationRows); err != nil {
		t.Fatal(err)
	}
	if operationRows != 1 {
		t.Fatalf("operation rows=%d, want 1", operationRows)
	}
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM commercial_event WHERE aggregate_kind = 'operation' AND aggregate_id = 'operation-replay'").Scan(&eventRows); err != nil {
		t.Fatal(err)
	}
	if eventRows != 1 {
		t.Fatalf("operation events=%d, want 1", eventRows)
	}
}

func TestProductionRegistrationIdentityAndIdempotency(t *testing.T) {
	svc, _ := testService(t)
	req := ProductionRequest{Mutation: mutation("production-1"), RunID: "run-1", MilestoneID: "milestone-1", ContractVersion: 2, BuildVersion: 3, InputHash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	first, err := svc.RegisterProduction(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.RegisterProduction(context.Background(), req)
	if err != nil || second != first {
		t.Fatalf("idempotent production=%+v first=%+v error=%v", second, first, err)
	}
	duplicate := req
	duplicate.Mutation = mutation("production-2")
	duplicate.RunID = "run-2"
	if _, err := svc.RegisterProduction(context.Background(), duplicate); !errors.Is(err, ErrProductionExists) {
		t.Fatalf("duplicate production identity error=%v", err)
	}
}
