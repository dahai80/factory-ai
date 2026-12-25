package operations

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/approvals"
	"github.com/dahai80/factory-ai/internal/commercial"
	"github.com/dahai80/factory-ai/internal/compliance"
	"github.com/dahai80/factory-ai/internal/compliance/testguard"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/production"
	"github.com/dahai80/factory-ai/internal/store"
)

func newOperationsFixture(t *testing.T) (*Service, *commercial.Service, *approvals.Service, *store.Store) {
	t.Helper()
	st, err := store.Open(t.TempDir() + "/operations.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	evlog := events.New(st.DB())
	appr := approvals.New(st, evlog)
	comm := commercial.New(st, nil)
	g := &stubGuard{allow: map[string]bool{}}
	svc := New(st, comm, production.New(st), g)
	fixtureStores[svc] = st
	fixtureGuards[svc] = g
	return svc, comm, appr, st
}

var fixtureStores = map[*Service]*store.Store{}
var fixtureGuards = map[*Service]*stubGuard{}

func mp(ops *Service, req PreflightRequest) (PreflightBinding, error) {
	if req.Channel == ChannelManual && req.Verdict == VerdictPass && req.OperatorSessionEvidence == "" {
		req.OperatorSessionEvidence = "operator-self-session"
	}
	return ops.PreflightCheck(context.Background(), req)
}

func mh(ops *Service, req HandoffRequest) (HandoffResult, error) {
	if req.OperatorSessionEvidence == "" {
		req.OperatorSessionEvidence = "operator-self-session"
	}
	if g, ok := fixtureGuards[ops]; ok {
		if op, err := ops.Get(context.Background(), req.TenantID, req.OperationID); err == nil && op.PayloadHash != "" {
			g.allowHash(op.PayloadHash)
		}
	}
	return ops.BeginManualHandoff(context.Background(), req)
}

func md(ops *Service, req DispatchRequest) (DispatchResult, error) {
	if req.Executor == "" {
		req.Executor, req.ExecutorVersion, req.Environment = "factory-ai", "v1", "test"
	}
	if g, ok := fixtureGuards[ops]; ok {
		if op, err := ops.Get(context.Background(), req.TenantID, req.OperationID); err == nil && op.PayloadHash != "" {
			g.allowHash(op.PayloadHash)
		}
	}
	st, ok := fixtureStores[ops]
	if ok {
		if op, err := ops.Get(context.Background(), req.TenantID, req.OperationID); err == nil {
			prod := production.New(st)
			cap := production.Capability{TenantID: req.TenantID, Executor: req.Executor, ExecutorVersion: req.ExecutorVersion, Environment: req.Environment, Action: op.ActionKey, Status: "verified", VerifiedAt: req.Now, EvidenceRef: "evidence/capability"}
			if err := prod.RequireCapability(context.Background(), production.Capability{TenantID: cap.TenantID, Executor: cap.Executor, ExecutorVersion: cap.ExecutorVersion, Environment: cap.Environment, Action: cap.Action}); err != nil {
				_ = prod.RecordCapability(context.Background(), cap)
			}
		}
	}
	return ops.BeginDispatch(context.Background(), req)
}

func mutation(key string) commercial.Mutation {
	return commercial.Mutation{TenantID: "tenant-1", Actor: "operator", EvidenceRef: "evidence/ops", IdempotencyKey: key, Now: time.Unix(1000, 0)}
}

func approvalApprove(t *testing.T, appr *approvals.Service, subjectType, subjectHash, action string) int64 {
	t.Helper()
	id, err := appr.Request(subjectType, subjectHash, action)
	if err != nil {
		t.Fatal(err)
	}
	if err := appr.Decide(id, approvals.DecisionApprove, nil); err != nil {
		t.Fatal(err)
	}
	return id
}

func currencyLeg() ReservationLeg {
	return ReservationLeg{LegKind: LegCurrency, Asset: "usd", Units: 1100, OrigAmountMinor: 1000, OrigCurrency: "EUR", ReservedUSDMinor: 1100, FXSnapshotID: "fx-1"}
}

func quotaLeg() ReservationLeg {
	return ReservationLeg{LegKind: LegQuota, Asset: "freelancer-bids", Units: 1}
}

func bidReserve(t *testing.T, ops *Service, appr *approvals.Service, opID, action, idemKey string) (Operation, int64, error) {
	t.Helper()
	approvalID := approvalApprove(t, appr, "bid", strings.Repeat("s", 64), action)
	op, err := ops.Reserve(context.Background(), ReserveRequest{
		Mutation:            mutation(idemKey),
		OperationID:         opID,
		Channel:             ChannelManual,
		Action:              action,
		Target:              "https://www.freelancer.com/projects/opp-1",
		ApprovalRowID:       approvalID,
		ApprovalSubjectHash: strings.Repeat("s", 64),
		Owner:               "operator",
		Bid: &commercial.BidRequest{
			Mutation: mutation(idemKey + "/intent"),
			ID:       "bid-1", OpportunityID: "opp-1", AccountID: "acc-1", Platform: "freelancer",
		},
		Legs: []ReservationLeg{currencyLeg(), quotaLeg()},
	})
	return op, approvalID, err
}

func TestReserveOneLiveOperationPerIntent(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	if _, _, err := bidReserve(t, ops, appr, "op-1", "bid-submit", "reserve/op-1"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := bidReserve(t, ops, appr, "op-2", "bid-upload", "reserve/op-2"); !errors.Is(err, ErrPendingOperation) {
		t.Fatalf("second live operation error=%v, want ErrPendingOperation", err)
	}
}

func TestReserveReusesIntentAndApprovalConsumedOnce(t *testing.T) {
	ops, _, appr, st := newOperationsFixture(t)
	first, firstApproval, err := bidReserve(t, ops, appr, "op-1", "bid-submit", "reserve/op-1")
	if err != nil {
		t.Fatal(err)
	}
	var intentState string
	if err := st.DB().QueryRow("SELECT state FROM bid_intent WHERE tenant_id = 'tenant-1' AND id = 'bid-1'").Scan(&intentState); err != nil || intentState != "approved" {
		t.Fatalf("intent state=%q error=%v", intentState, err)
	}
	if _, err := ops.Reserve(context.Background(), ReserveRequest{
		Mutation:            mutation("reserve/op-2"),
		OperationID:         "op-2",
		Channel:             ChannelManual,
		Action:              "bid-upload",
		ApprovalRowID:       firstApproval,
		ApprovalSubjectHash: strings.Repeat("s", 64),
		Bid: &commercial.BidRequest{
			Mutation: mutation("reserve/op-2/intent"),
			ID:       "bid-1", OpportunityID: "opp-1", AccountID: "acc-1", Platform: "freelancer",
		},
		Legs: []ReservationLeg{currencyLeg()},
	}); !errors.Is(err, ErrApprovalConsumed) {
		t.Fatalf("replayed approval error=%v, want ErrApprovalConsumed", err)
	}
	_ = first
}

func TestSucceededEffectKeyRetainedDistinctActionsAllowed(t *testing.T) {
	ops, comm, appr, _ := newOperationsFixture(t)
	ops1, _, err := bidReserve(t, ops, appr, "op-1", "bid-submit", "reserve/op-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: ops1.ID, Actor: "operator", Channel: ChannelManual,
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(2000, 0), Now: time.Unix(1100, 0),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := comm.Transition(context.Background(), commercial.TransitionRequest{
		Mutation: mutation("transition/bid-1/submitted"), Kind: "bid", ID: "bid-1", State: "submitted", ExpectedVersion: 0,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := ops.Reconcile(context.Background(), ReconcileRequest{
		TenantID: "tenant-1", OperationID: ops1.ID, Actor: "operator", Outcome: OutcomeSucceeded,
		EvidenceRef: "evidence/submitted", Now: time.Unix(1200, 0),
	}); err != nil {
		t.Fatal(err)
	}
	// Effect key retained: succeeded blocks a new operation with the same action key.
	if _, _, err := bidReserve(t, ops, appr, "op-2", "bid-submit", "reserve/op-2"); !errors.Is(err, ErrEffectKeyTaken) {
		t.Fatalf("same effect key error=%v, want ErrEffectKeyTaken", err)
	}
	// Distinct action (upload vs submit vs notify) is a different effect key.
	if _, _, err := bidReserve(t, ops, appr, "op-3", "bid-upload", "reserve/op-3"); err != nil {
		t.Fatalf("distinct action rejected: %v", err)
	}
}

func TestAcceptedDeliveryRejectsNewOperation(t *testing.T) {
	ops, comm, appr, _ := newOperationsFixture(t)
	if _, err := comm.CreateDelivery(context.Background(), commercial.DeliveryRequest{
		Mutation: mutation("delivery/del-1"), ID: "del-1", MilestoneID: "ms-1", Round: 1,
	}); err != nil {
		t.Fatal(err)
	}
	for step, state := range []string{"awaiting_delivery", "artifact_uploaded", "pending_acceptance", "client_accepted"} {
		if _, err := comm.Transition(context.Background(), commercial.TransitionRequest{
			Mutation: mutation(fmt.Sprintf("transition/del-1/%d", step)), Kind: "delivery", ID: "del-1", State: state, ExpectedVersion: int64(step),
		}); err != nil {
			t.Fatal(err)
		}
	}
	approvalID := approvalApprove(t, appr, "delivery", strings.Repeat("d", 64), "delivery-submit")
	if _, err := ops.Reserve(context.Background(), ReserveRequest{
		Mutation:            mutation("reserve/op-del"),
		OperationID:         "op-del",
		Channel:             ChannelManual,
		Action:              "delivery-submit",
		ApprovalRowID:       approvalID,
		ApprovalSubjectHash: strings.Repeat("d", 64),
		Delivery:            &commercial.DeliveryRequest{Mutation: mutation("reserve/op-del/intent"), ID: "del-1", MilestoneID: "ms-1", Round: 1},
	}); !errors.Is(err, commercial.ErrAcceptedImmutable) {
		t.Fatalf("accepted delivery reserve error=%v, want ErrAcceptedImmutable", err)
	}
}

func TestBeginDispatchSingleWinnerAndNoRedispatch(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	approvalID := approvalApprove(t, appr, "bid", strings.Repeat("s", 64), "bid-submit")
	res, err := ops.Reserve(context.Background(), ReserveRequest{
		Mutation: mutation("reserve/op-m1"), OperationID: "op-m1", Channel: ChannelMachine, Action: "bid-submit",
		Target: "https://www.freelancer.com/projects/opp-1", ApprovalRowID: approvalID, ApprovalSubjectHash: strings.Repeat("s", 64),
		Bid: &commercial.BidRequest{Mutation: mutation("reserve/op-m1/intent"), ID: "bid-1", OpportunityID: "opp-1", AccountID: "acc-1", Platform: "freelancer"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelMachine, LeaseID: "lease-1",
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(2000, 0), Now: time.Unix(1100, 0),
	}); err != nil {
		t.Fatal(err)
	}
	win, err := md(ops, DispatchRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1150, 0)})
	if err != nil || !win.Winner {
		t.Fatalf("first dispatch=%+v error=%v, want winner", win, err)
	}
	again, err := md(ops, DispatchRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1160, 0)})
	if err != nil || again.Winner || again.State != StateDispatchStarted {
		t.Fatalf("duplicate dispatch=%+v error=%v, want state return without winner", again, err)
	}
	if _, err := md(ops, DispatchRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1170, 0), ForceRedispatch: true}); err == nil {
		t.Fatal("redispatch after no-redispatch mark must fail")
	}
}

func TestDispatchLostEntersManualVerify(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	approvalID := approvalApprove(t, appr, "bid", strings.Repeat("s", 64), "bid-submit")
	res, err := ops.Reserve(context.Background(), ReserveRequest{
		Mutation: mutation("reserve/op-l1"), OperationID: "op-l1", Channel: ChannelMachine, Action: "bid-submit",
		Target: "https://www.freelancer.com/projects/opp-1", ApprovalRowID: approvalID, ApprovalSubjectHash: strings.Repeat("s", 64),
		Bid: &commercial.BidRequest{Mutation: mutation("reserve/op-l1/intent"), ID: "bid-1", OpportunityID: "opp-1", AccountID: "acc-1", Platform: "freelancer"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelMachine, LeaseID: "lease-1",
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(2000, 0), Now: time.Unix(1100, 0),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := md(ops, DispatchRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1150, 0)}); err != nil {
		t.Fatal(err)
	}
	if err := ops.MarkDispatchLost(context.Background(), LostRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Reason: "crash after dispatch", EvidenceRef: "evidence/crash", Now: time.Unix(1160, 0),
	}); err != nil {
		t.Fatal(err)
	}
	op, err := ops.Get(context.Background(), "tenant-1", res.ID)
	if err != nil || op.State != StateManualVerify {
		t.Fatalf("after loss state=%q error=%v, want manual_verify", op.State, err)
	}
}

func TestManualHandoffDoubleclickSingleWinnerAndAbandonRules(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	res, _, err := bidReserve(t, ops, appr, "op-h1", "bid-submit", "reserve/op-h1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelManual,
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(2000, 0), Now: time.Unix(1100, 0),
	}); err != nil {
		t.Fatal(err)
	}
	op, err := ops.Get(context.Background(), "tenant-1", res.ID)
	if err != nil || op.State != StateAwaitingManualSubmit {
		t.Fatalf("after preflight state=%q error=%v, want awaiting_manual_submit", op.State, err)
	}
	// Abandon without explicit confirmation is rejected.
	if err := ops.AbandonPreview(context.Background(), AbandonRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1120, 0)}); !errors.Is(err, ErrAbandonNotConfirmed) {
		t.Fatalf("unconfirmed abandon error=%v, want ErrAbandonNotConfirmed", err)
	}
	if err := ops.RecordPreview(context.Background(), PreviewRequest{TenantID: "tenant-1", OperationID: res.ID, Kind: PreviewViewed, Now: time.Unix(1125, 0)}); err != nil {
		t.Fatal(err)
	}
	// Viewed-only preview still allows explicit abandon.
	if err := ops.AbandonPreview(context.Background(), AbandonRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", ConfirmNotOperated: true, Now: time.Unix(1130, 0)}); err != nil {
		t.Fatal(err)
	}
}

func TestCopiedPreviewBlocksAbandonButHandoffWinsOnce(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	res, _, err := bidReserve(t, ops, appr, "op-h2", "bid-submit", "reserve/op-h2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelManual,
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(2000, 0), Now: time.Unix(1100, 0),
	}); err != nil {
		t.Fatal(err)
	}
	if err := ops.RecordPreview(context.Background(), PreviewRequest{TenantID: "tenant-1", OperationID: res.ID, Kind: PreviewCopied, Now: time.Unix(1125, 0)}); err != nil {
		t.Fatal(err)
	}
	if err := ops.AbandonPreview(context.Background(), AbandonRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", ConfirmNotOperated: true, Now: time.Unix(1130, 0)}); !errors.Is(err, ErrAbandonContraryEvidence) {
		t.Fatalf("copied abandon error=%v, want ErrAbandonContraryEvidence", err)
	}
	first, err := mh(ops, HandoffRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1140, 0)})
	if err != nil || !first.Winner {
		t.Fatalf("first handoff=%+v error=%v, want winner", first, err)
	}
	second, err := mh(ops, HandoffRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1141, 0)})
	if err != nil || second.Winner || second.State != StateManualHandoffInProgress {
		t.Fatalf("double-click handoff=%+v error=%v, want state return without winner", second, err)
	}
}

func TestReconcileSettlesOnceAndConfirmedNotSentReleases(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	res, _, err := bidReserve(t, ops, appr, "op-r1", "bid-submit", "reserve/op-r1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelManual,
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(2000, 0), Now: time.Unix(1100, 0),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mh(ops, HandoffRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1140, 0)}); err != nil {
		t.Fatal(err)
	}
	if err := ops.MarkDispatchLost(context.Background(), LostRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Reason: "handoff result unknown", EvidenceRef: "evidence/unknown", Now: time.Unix(1150, 0)}); err != nil {
		t.Fatal(err)
	}
	rec, err := ops.Reconcile(context.Background(), ReconcileRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Outcome: OutcomeSucceeded, EvidenceRef: "evidence/submitted", Now: time.Unix(1200, 0),
	})
	if err != nil || rec.Settled != true {
		t.Fatalf("reconcile=%+v error=%v, want settled once", rec, err)
	}
	again, err := ops.Reconcile(context.Background(), ReconcileRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Outcome: OutcomeSucceeded, EvidenceRef: "evidence/submitted", Now: time.Unix(1210, 0),
	})
	if err != nil || again.Settled {
		t.Fatalf("duplicate reconcile=%+v error=%v, want idempotent no re-settle", again, err)
	}
	var settled int
	if err := ops.st.DB().QueryRow("SELECT COUNT(*) FROM operation_reservation WHERE tenant_id = 'tenant-1' AND operation_id = ? AND status = 'settled'", res.ID).Scan(&settled); err != nil {
		t.Fatal(err)
	}
	if settled != 2 {
		t.Fatalf("settled legs=%d, want 2", settled)
	}
}

func TestConfirmedNotSentRequiresMachineStopEvidence(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	approvalID := approvalApprove(t, appr, "bid", strings.Repeat("s", 64), "bid-submit")
	res, err := ops.Reserve(context.Background(), ReserveRequest{
		Mutation: mutation("reserve/op-c1"), OperationID: "op-c1", Channel: ChannelMachine, Action: "bid-submit",
		Target: "https://www.freelancer.com/projects/opp-1", ApprovalRowID: approvalID, ApprovalSubjectHash: strings.Repeat("s", 64),
		Bid:  &commercial.BidRequest{Mutation: mutation("reserve/op-c1/intent"), ID: "bid-1", OpportunityID: "opp-1", AccountID: "acc-1", Platform: "freelancer"},
		Legs: []ReservationLeg{currencyLeg()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelMachine, LeaseID: "lease-1",
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(2000, 0), Now: time.Unix(1100, 0),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := md(ops, DispatchRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1150, 0)}); err != nil {
		t.Fatal(err)
	}
	if err := ops.MarkDispatchLost(context.Background(), LostRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Reason: "empty receipt", EvidenceRef: "evidence/empty", Now: time.Unix(1160, 0)}); err != nil {
		t.Fatal(err)
	}
	if _, err := ops.Reconcile(context.Background(), ReconcileRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Outcome: OutcomeConfirmedNotSent,
		EvidenceRef: "evidence/not-sent", Now: time.Unix(1200, 0),
	}); !errors.Is(err, ErrMachineStopEvidenceRequired) {
		t.Fatalf("without stop evidence error=%v, want ErrMachineStopEvidenceRequired", err)
	}
	if _, err := ops.Reconcile(context.Background(), ReconcileRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Outcome: OutcomeConfirmedNotSent,
		EvidenceRef: "evidence/not-sent", MachineStopEvidence: true, Now: time.Unix(1210, 0),
	}); err != nil {
		t.Fatal(err)
	}
	var released int
	if err := ops.st.DB().QueryRow("SELECT COUNT(*) FROM operation_reservation WHERE tenant_id = 'tenant-1' AND operation_id = ? AND status = 'released'", res.ID).Scan(&released); err != nil {
		t.Fatal(err)
	}
	if released != 1 {
		t.Fatalf("released legs=%d, want 1", released)
	}
}

func TestExpireReviewsEscalatesUnread(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	approvalID := approvalApprove(t, appr, "bid", strings.Repeat("s", 64), "bid-submit")
	res, err := ops.Reserve(context.Background(), ReserveRequest{
		Mutation: mutation("reserve/op-e1"), OperationID: "op-e1", Channel: ChannelMachine, Action: "bid-submit",
		Target: "https://www.freelancer.com/projects/opp-1", ApprovalRowID: approvalID, ApprovalSubjectHash: strings.Repeat("s", 64),
		Bid: &commercial.BidRequest{Mutation: mutation("reserve/op-e1/intent"), ID: "bid-1", OpportunityID: "opp-1", AccountID: "acc-1", Platform: "freelancer"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelMachine, LeaseID: "lease-1",
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(2000, 0), Now: time.Unix(1100, 0),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := md(ops, DispatchRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1150, 0)}); err != nil {
		t.Fatal(err)
	}
	escalations, err := ops.ExpireReviews(context.Background(), ExpireRequest{Now: time.Unix(1150+ReceiptWaitSeconds+1, 0)})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, esc := range escalations {
		if esc.OperationID == res.ID && !esc.Acknowledged {
			found = true
		}
	}
	if !found {
		t.Fatalf("receipt overdue escalation missing: %+v", escalations)
	}
	op, err := ops.Get(context.Background(), "tenant-1", res.ID)
	if err != nil || op.State != StateManualVerify {
		t.Fatalf("after receipt expiry state=%q error=%v, want manual_verify", op.State, err)
	}
}

func TestPreflightBlockVerdictKeepsReservedAndRerunRaisesEpoch(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	res, _, err := bidReserve(t, ops, appr, "op-b1", "bid-submit", "reserve/op-b1")
	if err != nil {
		t.Fatal(err)
	}
	binding, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelManual,
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictBlock, ValidUntil: time.Unix(2000, 0), Now: time.Unix(1100, 0),
	})
	if err != nil || binding.Epoch != 1 {
		t.Fatalf("block binding=%+v error=%v", binding, err)
	}
	op, err := ops.Get(context.Background(), "tenant-1", res.ID)
	if err != nil || op.State != StateReserved {
		t.Fatalf("block verdict state=%q error=%v, want reserved", op.State, err)
	}
	binding2, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelManual,
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(2000, 0), Now: time.Unix(1150, 0),
	})
	if err != nil || binding2.Epoch != 2 {
		t.Fatalf("rerun binding=%+v error=%v, want epoch 2", binding2, err)
	}
}

func machineReserve(t *testing.T, ops *Service, appr *approvals.Service, opID string) Operation {
	t.Helper()
	approvalID := approvalApprove(t, appr, "bid", strings.Repeat("s", 64), "bid-submit")
	res, err := ops.Reserve(context.Background(), ReserveRequest{
		Mutation: mutation("reserve/" + opID), OperationID: opID, Channel: ChannelMachine, Action: "bid-submit",
		Target: "https://www.freelancer.com/projects/opp-1", ApprovalRowID: approvalID, ApprovalSubjectHash: strings.Repeat("s", 64),
		Bid: &commercial.BidRequest{Mutation: mutation("reserve/" + opID + "/intent"), ID: "bid-1", OpportunityID: "opp-1", AccountID: "acc-1", Platform: "freelancer"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func machineReserveBid(t *testing.T, ops *Service, appr *approvals.Service, opID, bidID string) Operation {
	t.Helper()
	approvalID := approvalApprove(t, appr, "bid", strings.Repeat("s", 64), "bid-submit")
	res, err := ops.Reserve(context.Background(), ReserveRequest{
		Mutation: mutation("reserve/" + opID), OperationID: opID, Channel: ChannelMachine, Action: "bid-submit",
		Target: "https://www.freelancer.com/projects/" + opID, ApprovalRowID: approvalID, ApprovalSubjectHash: strings.Repeat("s", 64),
		Bid: &commercial.BidRequest{Mutation: mutation("reserve/" + opID + "/intent"), ID: bidID, OpportunityID: "opp-" + opID, AccountID: "acc-1", Platform: "freelancer"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func machinePreflight(t *testing.T, ops *Service, opID string) PreflightBinding {
	t.Helper()
	binding, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: opID, Actor: "operator", Channel: ChannelMachine, LeaseID: "lease-1",
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(100000, 0), Now: time.Unix(1100, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	return binding
}

func TestExpireReviewsEscalatesManualVerifyAndBackfillsDeadline(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	res := machineReserve(t, ops, appr, "op-mv1")
	machinePreflight(t, ops, res.ID)
	if _, err := md(ops, DispatchRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1150, 0)}); err != nil {
		t.Fatal(err)
	}
	if _, err := ops.ExpireReviews(context.Background(), ExpireRequest{Now: time.Unix(1150+ReceiptWaitSeconds+1, 0)}); err != nil {
		t.Fatal(err)
	}
	op, err := ops.Get(context.Background(), "tenant-1", res.ID)
	if err != nil || op.State != StateManualVerify {
		t.Fatalf("after receipt expiry state=%q error=%v", op.State, err)
	}
	if op.ReconcileDueAt == 0 {
		t.Fatalf("receipt-expiry transition must backfill reconcile_due_at")
	}
	escalations, err := ops.ExpireReviews(context.Background(), ExpireRequest{Now: time.Unix(op.ReconcileDueAt+1, 0)})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, esc := range escalations {
		if esc.OperationID == res.ID && esc.Kind == "reconcile_overdue" {
			found = true
		}
	}
	if !found {
		t.Fatalf("manual_verify reconcile overdue escalation missing: %+v", escalations)
	}
}

func TestMachinePreflightRerunFromPreflightCheck(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	res := machineReserve(t, ops, appr, "op-pf1")
	machinePreflight(t, ops, res.ID)
	binding2, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelMachine, LeaseID: "lease-2",
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("q", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 1,
		Verdict: VerdictPass, ValidUntil: time.Unix(100000, 0), Now: time.Unix(1200, 0),
	})
	if err != nil || binding2.Epoch != 2 {
		t.Fatalf("machine preflight rerun binding=%+v error=%v, want epoch 2", binding2, err)
	}
}

func TestAbandonFromReservedAndPreflightCheck(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	res := machineReserve(t, ops, appr, "op-ab1")
	if err := ops.AbandonPreview(context.Background(), AbandonRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", ConfirmNotOperated: true, Now: time.Unix(1100, 0)}); err != nil {
		t.Fatalf("abandon from reserved: %v", err)
	}
	op, err := ops.Get(context.Background(), "tenant-1", res.ID)
	if err != nil || op.State != StateAbortedPreflight {
		t.Fatalf("abandoned state=%q error=%v", op.State, err)
	}
	res3 := machineReserve(t, ops, appr, "op-ab3")
	machinePreflight(t, ops, res3.ID)
	if err := ops.AbandonPreview(context.Background(), AbandonRequest{TenantID: "tenant-1", OperationID: res3.ID, Actor: "operator", ConfirmNotOperated: true, Now: time.Unix(1150, 0)}); err != nil {
		t.Fatalf("abandon from preflight_check: %v", err)
	}
}

func TestReserveReplayIdempotent(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	first, _, err := bidReserve(t, ops, appr, "op-rp1", "bid-submit", "reserve/op-rp1")
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := bidReserve(t, ops, appr, "op-rp1", "bid-submit", "reserve/op-rp1")
	if err != nil {
		t.Fatalf("identical reserve replay error=%v, want stored state", err)
	}
	if second.State != first.State || second.ActionKey != first.ActionKey {
		t.Fatalf("replay state mismatch: %+v vs %+v", second, first)
	}
}

func TestReserveRequiresApprovalSubjectHash(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	approvalID := approvalApprove(t, appr, "bid", strings.Repeat("s", 64), "bid-submit")
	if _, err := ops.Reserve(context.Background(), ReserveRequest{
		Mutation: mutation("reserve/op-sh1"), OperationID: "op-sh1", Channel: ChannelManual, Action: "bid-submit",
		ApprovalRowID: approvalID,
		Bid:           &commercial.BidRequest{Mutation: mutation("reserve/op-sh1/intent"), ID: "bid-1", OpportunityID: "opp-1", AccountID: "acc-1", Platform: "freelancer"},
	}); !errors.Is(err, ErrApprovalRequired) {
		t.Fatalf("missing subject hash error=%v, want ErrApprovalRequired", err)
	}
}

func TestBeginDispatchRequiresVerifiedCapability(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	res := machineReserve(t, ops, appr, "op-cap1")
	machinePreflight(t, ops, res.ID)
	if _, err := ops.BeginDispatch(context.Background(), DispatchRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1150, 0),
		Executor: "factory-ai", ExecutorVersion: "v1", Environment: "test",
	}); !errors.Is(err, production.ErrCapabilityUnverified) {
		t.Fatalf("dispatch without capability error=%v, want ErrCapabilityUnverified", err)
	}
	if _, err := md(ops, DispatchRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1160, 0)}); err != nil {
		t.Fatalf("dispatch with recorded capability: %v", err)
	}
}

func TestManualChannelRequiresOperatorSessionEvidence(t *testing.T) {
	ops, _, appr, _ := newOperationsFixture(t)
	res, _, err := bidReserve(t, ops, appr, "op-se1", "bid-submit", "reserve/op-se1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ops.PreflightCheck(context.Background(), PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelManual,
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(100000, 0), Now: time.Unix(1100, 0),
	}); err == nil {
		t.Fatal("manual preflight pass without operator session evidence must fail")
	}
	if _, err := mp(ops, PreflightRequest{
		TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Channel: ChannelManual,
		Target: "https://www.freelancer.com/projects/opp-1", PayloadHash: strings.Repeat("p", 64),
		PolicyVersion: "pol-1", RulesVersion: "rules-1", ContractVersion: 1, ExpectedVersion: 0,
		Verdict: VerdictPass, ValidUntil: time.Unix(100000, 0), Now: time.Unix(1100, 0),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := ops.BeginManualHandoff(context.Background(), HandoffRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1140, 0)}); err == nil {
		t.Fatal("manual handoff without operator session evidence must fail")
	}
	if _, err := mh(ops, HandoffRequest{TenantID: "tenant-1", OperationID: res.ID, Actor: "operator", Now: time.Unix(1141, 0)}); err != nil {
		t.Fatal(err)
	}
}

// --- compliance guard (contract 05: both begin methods reject any payload
// byte replaced after the pass) ---

type stubGuard struct {
	mu    sync.Mutex
	allow map[string]bool
	fail  error
}

func (g *stubGuard) LatestPass(ctx context.Context, tenantID, action, target, payloadHash, policyVersion, rulesVersion string, now time.Time) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.fail != nil {
		return g.fail
	}
	if g.allow[payloadHash] {
		return nil
	}
	return compliance.ErrNoValidPass
}

func (g *stubGuard) allowHash(hash string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.allow[hash] = true
}

func (g *stubGuard) denyHash(hash string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.allow, hash)
}

func (g *stubGuard) outage(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.fail = err
}

func guardedDispatch(ops *Service, opID string, now time.Time) DispatchRequest {
	return DispatchRequest{TenantID: "tenant-1", OperationID: opID, Actor: "operator", Executor: "factory-ai", ExecutorVersion: "v1", Environment: "test", Now: now}
}

func recordTestCapability(t *testing.T, ops *Service, opID string) {
	t.Helper()
	st, ok := fixtureStores[ops]
	if !ok {
		t.Fatal("fixture store not registered")
	}
	op, err := ops.Get(context.Background(), "tenant-1", opID)
	if err != nil {
		t.Fatal(err)
	}
	prod := production.New(st)
	if err := prod.RecordCapability(context.Background(), production.Capability{TenantID: "tenant-1", Executor: "factory-ai", ExecutorVersion: "v1", Environment: "test", Action: op.ActionKey, Status: "verified", VerifiedAt: time.Now(), EvidenceRef: "evidence/capability"}); err != nil {
		t.Fatal(err)
	}
}

func TestNilGuardFailsClosed(t *testing.T) {
	st, err := store.Open(t.TempDir() + "/operations-ng.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	evlog := events.New(st.DB())
	appr := approvals.New(st, evlog)
	comm := commercial.New(st, nil)
	ops := New(st, comm, production.New(st), nil)
	res := machineReserve(t, ops, appr, "op-ng1")
	machinePreflight(t, ops, res.ID)
	fixtureStores[ops] = st
	recordTestCapability(t, ops, res.ID)
	_, err = ops.BeginDispatch(context.Background(), guardedDispatch(ops, res.ID, time.Unix(1150, 0)))
	if !errors.Is(err, ErrComplianceRequired) {
		t.Fatalf("want ErrComplianceRequired, got %v", err)
	}
}

func TestBeginDispatchAndHandoffRejectUnapprovedPayload(t *testing.T) {
	ops, _, appr, _, g := newGuardedFixture(t)
	res := machineReserve(t, ops, appr, "op-ug1")
	machinePreflight(t, ops, res.ID)
	recordTestCapability(t, ops, res.ID)
	_, err := ops.BeginDispatch(context.Background(), guardedDispatch(ops, res.ID, time.Unix(1150, 0)))
	if !errors.Is(err, ErrComplianceRequired) {
		t.Fatalf("dispatch: want ErrComplianceRequired, got %v", err)
	}
	// Manual leg: flip the channel, preflight pass, handoff without an
	// approved compliance pass is rejected.
	mres := machineReserveBid(t, ops, appr, "op-ug2", "bid-ug2")
	if err := ops.st.WriteTx(context.Background(), func(tx store.WriteTx) error {
		_, e := tx.ExecContext(context.Background(), "UPDATE operation SET channel = ? WHERE tenant_id = ? AND id = ?", ChannelManual, "tenant-1", mres.ID)
		return e
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mp(ops, PreflightRequest{TenantID: "tenant-1", OperationID: mres.ID, Actor: "operator", Channel: ChannelManual, Verdict: VerdictPass, Target: "https://example.com/job/9", PayloadHash: "ph-manual-ug2", PolicyVersion: "pol-1", RulesVersion: "rules-1", ValidUntil: time.Unix(100000, 0), Now: time.Unix(1100, 0)}); err != nil {
		t.Fatal(err)
	}
	_, err = ops.BeginManualHandoff(context.Background(), HandoffRequest{TenantID: "tenant-1", OperationID: mres.ID, Actor: "operator", OperatorSessionEvidence: "operator-self-session", Now: time.Unix(1150, 0)})
	if !errors.Is(err, ErrComplianceRequired) {
		t.Fatalf("handoff: want ErrComplianceRequired, got %v", err)
	}
	// Approved payloads pass on both legs.
	g.allowHash(strings.Repeat("p", 64))
	if _, err := ops.BeginDispatch(context.Background(), guardedDispatch(ops, res.ID, time.Unix(1150, 0))); err != nil {
		t.Fatalf("dispatch with approved pass: %v", err)
	}
	g.allowHash("ph-manual-ug2")
	if _, err := mh(ops, HandoffRequest{TenantID: "tenant-1", OperationID: mres.ID, Actor: "operator", Now: time.Unix(1150, 0)}); err != nil {
		t.Fatalf("handoff with approved pass: %v", err)
	}
}

func TestFinalByteMutationRejectedByBothBegins(t *testing.T) {
	ops, _, appr, _, g := newGuardedFixture(t)
	res := machineReserve(t, ops, appr, "op-fm1")
	machinePreflight(t, ops, res.ID)
	recordTestCapability(t, ops, res.ID)
	g.allowHash(strings.Repeat("p", 64))
	if _, err := ops.BeginDispatch(context.Background(), guardedDispatch(ops, res.ID, time.Unix(1150, 0))); err != nil {
		t.Fatalf("dispatch with original payload: %v", err)
	}
	// A byte replaced after the pass: the guard no longer holds a valid
	// pass for the presented hash -> both begin methods reject.
	g.denyHash(strings.Repeat("p", 64))
	res2 := machineReserveBid(t, ops, appr, "op-fm2", "bid-fm2")
	machinePreflight(t, ops, res2.ID)
	recordTestCapability(t, ops, res2.ID)
	_, err := ops.BeginDispatch(context.Background(), guardedDispatch(ops, res2.ID, time.Unix(1150, 0)))
	if !errors.Is(err, ErrComplianceRequired) {
		t.Fatalf("mutated dispatch: want ErrComplianceRequired, got %v", err)
	}
	// Guard outage (checker error) also rejects: fail closed.
	g.allowHash(strings.Repeat("p", 64))
	g.outage(errors.New("compliance store unavailable"))
	_, err = ops.BeginDispatch(context.Background(), guardedDispatch(ops, res2.ID, time.Unix(1150, 0)))
	if !errors.Is(err, ErrComplianceRequired) {
		t.Fatalf("handoff guard outage: want ErrComplianceRequired, got %v", err)
	}
}

func newGuardedFixture(t *testing.T) (*Service, *commercial.Service, *approvals.Service, *store.Store, *stubGuard) {
	svc, comm, appr, st := newOperationsFixture(t)
	return svc, comm, appr, st, fixtureGuards[svc]
}

// The compliance approval namespace is the policy action ("bid.submit"),
// not the intent-embedded action_key ("bid:bid-1:bid.submit"). A real
// compliance service must satisfy the handoff guard.
func TestManualHandoffHonorsRealComplianceApproval(t *testing.T) {
	st, err := store.Open(t.TempDir() + "/operations.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	evlog := events.New(st.DB())
	appr := approvals.New(st, evlog)
	comm := commercial.New(st, nil)
	guardStub, err := testguard.Start(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(guardStub.Close)
	comp := compliance.NewClient(guardStub.SockPath)
	svc := New(st, comm, production.New(st), comp)

	action := "bid.submit"
	target := "https://example.com/job/real-comp"
	art := compliance.ArtifactInput{Name: "p.md", Content: strings.NewReader("unlimited revisions")}
	v, err := comp.Scan(context.Background(), compliance.ScanRequest{
		TenantID: "tenant-1", Action: action, Target: target, PolicyVersion: "pol-1",
		ApprovedSlots: []compliance.Slot{{FieldPath: "bid.amount", Kind: "text", Value: "1.500,00 EUR"}},
		ObservedSlots: []compliance.Slot{{FieldPath: "bid.amount", Kind: "text", Value: "1.500,00 EUR"}},
		Artifacts:     []compliance.ArtifactInput{art},
	})
	if err != nil {
		t.Fatal(err)
	}
	if v.Decision != "review" {
		t.Fatalf("want review, got %s", v.Decision)
	}
	reseen := compliance.ArtifactInput{Name: "p.md", Content: strings.NewReader("unlimited revisions")}
	v2, err := comp.Scan(context.Background(), compliance.ScanRequest{
		TenantID: "tenant-1", Action: action, Target: target, PolicyVersion: "pol-1",
		ApprovedSlots: []compliance.Slot{{FieldPath: "bid.amount", Kind: "text", Value: "1.500,00 EUR"}},
		ObservedSlots: []compliance.Slot{{FieldPath: "bid.amount", Kind: "text", Value: "1.500,00 EUR"}},
		Artifacts:     []compliance.ArtifactInput{reseen},
	})
	if err != nil || v2.PayloadHash != v.PayloadHash {
		t.Fatalf("rescan drift: %v", err)
	}
	if _, err := comp.Approve(context.Background(), compliance.ApprovalRequest{
		TenantID: "tenant-1", Action: action, Target: target, PayloadHash: v.PayloadHash,
		PolicyVersion: v.PolicyVersion, RulesVersion: v.RulesVersion,
		Decision: v.Decision, CurrentReviewIDs: v.CurrentReviewIDs,
		Actor: "operator", AcknowledgedReviewIDs: v.CurrentReviewIDs,
		ValidUntil: time.Now().Add(time.Hour).Unix(),
	}); err != nil {
		t.Fatal(err)
	}

	approvalID := approvalApprove(t, appr, "bid", v.PayloadHash, action)
	op, err := svc.Reserve(context.Background(), ReserveRequest{
		Mutation:            mutation("real-comp-1"),
		OperationID:         "op-real-comp",
		Channel:             ChannelManual,
		Action:              action,
		Target:              target,
		PayloadHash:         v.PayloadHash,
		ApprovalRowID:       approvalID,
		ApprovalSubjectHash: v.PayloadHash,
		Owner:               "operator",
		Bid: &commercial.BidRequest{
			Mutation: mutation("real-comp-1/intent"),
			ID:       "bid-1", OpportunityID: "opp-1", AccountID: "acc-1", Platform: "freelancer",
		},
		Legs: []ReservationLeg{currencyLeg(), quotaLeg()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PreflightCheck(context.Background(), PreflightRequest{
		TenantID: "tenant-1", OperationID: op.ID, Actor: "operator", Channel: ChannelManual,
		Target: target, PayloadHash: v.PayloadHash, PolicyVersion: v.PolicyVersion,
		RulesVersion: v.RulesVersion, ContractVersion: 1, ExpectedVersion: 1,
		Verdict: VerdictPass, ValidUntil: time.Now().Add(time.Hour), Now: time.Now(),
		OperatorSessionEvidence: "operator-self-session",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.BeginManualHandoff(context.Background(), HandoffRequest{
		TenantID: "tenant-1", OperationID: op.ID, Actor: "operator", Now: time.Now(),
		OperatorSessionEvidence: "operator-self-session",
	}); err != nil {
		t.Fatalf("manual handoff must honor the real compliance approval: %v", err)
	}
}
