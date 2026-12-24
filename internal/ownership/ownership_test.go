package ownership

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

func newFixture(t *testing.T) (*Service, *store.Store) {
	t.Helper()
	st, err := store.Open(t.TempDir() + "/own.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	return New(st), st
}

func issue(t *testing.T, svc *Service, key, owner string, epoch int64, now time.Time) Resource {
	t.Helper()
	res, err := svc.Issue(context.Background(), IssueRequest{
		TenantID: "t1", Type: TypeAccount, Key: key, Owner: owner, Publisher: PublisherLegacy,
		Epoch: epoch, LeaseSeconds: 604800, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestIssueSetsActiveAndLease(t *testing.T) {
	svc, _ := newFixture(t)
	now := time.Unix(1000, 0)
	res := issue(t, svc, "freelancer:acc-1", "legacy-watcher", 5, now)
	if res.Status != StatusActive || res.Epoch != 5 || res.Owner != "legacy-watcher" {
		t.Fatalf("bad resource %+v", res)
	}
	if res.LeaseUntil != now.Unix()+604800 {
		t.Fatalf("lease=%d want %d", res.LeaseUntil, now.Unix()+604800)
	}
	// Epoch floor advanced to the issued epoch.
	floor, err := svc.floor(context.Background(), "t1", TypeAccount, "freelancer:acc-1")
	if err != nil || floor != 5 {
		t.Fatalf("floor=%d err=%v", floor, err)
	}
}

func TestAuthorizeRequiresActiveOwnerValidLeaseAndDeclaration(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(2000, 0)
	issue(t, svc, "freelancer:acc-1", "legacy-watcher", 5, now)

	// Happy path: declaration snapshot matches DB.
	snap := Snapshot{Type: TypeAccount, Key: "freelancer:acc-1", Owner: "legacy-watcher", Epoch: 5, Publisher: PublisherLegacy, Status: StatusActive, LeaseUntil: now.Unix() + 604800}
	if err := svc.Authorize(ctx, AuthorizeRequest{TenantID: "t1", Snapshot: snap, Now: now.Add(30 * time.Second)}); err != nil {
		t.Fatalf("authorize: %v", err)
	}

	// Missing declaration.
	missing := snap
	missing.Key = "freelancer:acc-9"
	if err := svc.Authorize(ctx, AuthorizeRequest{TenantID: "t1", Snapshot: missing, Now: now}); err == nil {
		t.Fatal("missing declaration must deny")
	}
	// Corrupt declaration (fields disagree with DB).
	bad := snap
	bad.Owner = "someone-else"
	if err := svc.Authorize(ctx, AuthorizeRequest{TenantID: "t1", Snapshot: bad, Now: now}); err == nil {
		t.Fatal("mismatched declaration must deny")
	}
	// Expired lease.
	if err := svc.Authorize(ctx, AuthorizeRequest{TenantID: "t1", Snapshot: snap, Now: now.Add(604800 * time.Second)}); err == nil {
		t.Fatal("expired lease must deny")
	}
	// Wrong epoch (rolled-back declaration).
	rolled := snap
	rolled.Epoch = 4
	if err := svc.Authorize(ctx, AuthorizeRequest{TenantID: "t1", Snapshot: rolled, Now: now}); err == nil {
		t.Fatal("rolled-back declaration must deny")
	}
}

func TestExpiredOwnerCannotSelfRenew(t *testing.T) {
	svc, _ := newFixture(t)
	now := time.Unix(1000, 0)
	issue(t, svc, "freelancer:acc-1", "legacy-watcher", 5, now)
	// After expiry, same owner same epoch cannot renew.
	_, err := svc.Renew(context.Background(), RenewRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "legacy-watcher", Epoch: 5, LeaseSeconds: 604800, Now: now.Add(604800 * time.Second)})
	if err == nil {
		t.Fatal("expired owner must not self-renew")
	}
	// Wrong owner cannot renew.
	if _, err := svc.Renew(context.Background(), RenewRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "other", Epoch: 5, LeaseSeconds: 60, Now: now.Add(10 * time.Second)}); err == nil {
		t.Fatal("non-owner must not renew")
	}
	// Valid owner renews only extending, never shortening below now+1.
	res, err := svc.Renew(context.Background(), RenewRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "legacy-watcher", Epoch: 5, LeaseSeconds: 604800, Now: now.Add(10 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	if res.LeaseUntil != now.Unix()+10+604800 {
		t.Fatalf("renewed lease=%d", res.LeaseUntil)
	}
}

func TestOldPublisherLargerEpochCannotWin(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	// Legacy generation 5 active.
	issue(t, svc, "freelancer:acc-1", "legacy-watcher", 5, now)
	// Cutover: revoke old generation, raise floor.
	if err := svc.Revoke(context.Background(), RevokeRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Actor: "operator", Reason: "cutover", Now: now}); err != nil {
		t.Fatal(err)
	}
	floor, _ := svc.floor(ctx, "t1", TypeAccount, "freelancer:acc-1")
	if floor < 5 {
		t.Fatalf("floor must be >= revoked epoch, got %d", floor)
	}
	// Old publisher returns with a larger epoch: rejected because epoch must
	// exceed the floor AND be issued by the sole publisher after cutover.
	_, err := svc.Issue(context.Background(), IssueRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "legacy-watcher", Publisher: PublisherLegacy, Epoch: 99, LeaseSeconds: 604800, Now: now})
	if err == nil {
		t.Fatal("legacy publisher must not issue after revocation")
	}
	// New sole publisher issues the next generation.
	res, err := svc.Issue(context.Background(), IssueRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "factory-ai", Publisher: PublisherFactoryAI, Epoch: 6, LeaseSeconds: 90, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if res.Epoch != 6 || res.Status != StatusActive {
		t.Fatalf("bad new generation %+v", res)
	}
	// Old publisher retry still denied.
	if _, err := svc.Issue(context.Background(), IssueRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "legacy-watcher", Publisher: PublisherLegacy, Epoch: 100, LeaseSeconds: 604800, Now: now}); err == nil {
		t.Fatal("legacy publisher retry must fail after cutover")
	}
}

func TestDrainingUnownedQuarantinedDenyNewEffects(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	issue(t, svc, "freelancer:acc-1", "legacy-watcher", 5, now)
	snap := func() Snapshot {
		return Snapshot{Type: TypeAccount, Key: "freelancer:acc-1", Owner: "legacy-watcher", Epoch: 5, Publisher: PublisherLegacy, Status: StatusActive, LeaseUntil: now.Unix() + 604800}
	}
	// Draining denies new effect authorization.
	if err := svc.BeginDrain(context.Background(), DrainRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Actor: "operator", Now: now}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Authorize(ctx, AuthorizeRequest{TenantID: "t1", Snapshot: snap(), Now: now}); err == nil {
		t.Fatal("draining must deny new effects")
	}
	// Renewal still allowed while draining (in-flight tasks need lease).
	if _, err := svc.Renew(context.Background(), RenewRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "legacy-watcher", Epoch: 5, LeaseSeconds: 60, Now: now.Add(time.Second)}); err != nil {
		t.Fatalf("draining must allow lease renewal: %v", err)
	}
	// Unowned denies.
	if err := svc.Revoke(context.Background(), RevokeRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Actor: "operator", Reason: "drain done", Now: now}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Authorize(ctx, AuthorizeRequest{TenantID: "t1", Snapshot: snap(), Now: now}); err == nil {
		t.Fatal("unowned must deny")
	}
	// Quarantined denies and forbids automatic takeover.
	if err := svc.Quarantine(context.Background(), QuarantineRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Actor: "operator", Reason: "crash loop", Now: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Issue(context.Background(), IssueRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "factory-ai", Publisher: PublisherFactoryAI, Epoch: 7, LeaseSeconds: 90, Now: now}); err == nil {
		t.Fatal("quarantined resource must not be auto-taken over")
	}
}

func TestCutoverRequiresAllSteps(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	issue(t, svc, "freelancer:acc-1", "legacy-watcher", 5, now)

	// Incomplete cutover: CompleteCutover must deny.
	if _, err := svc.CompleteCutover(ctx, CutoverRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Now: now}); err == nil {
		t.Fatal("incomplete cutover must deny")
	}

	cut := CutoverRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Now: now}
	for _, step := range []string{StepInventory, StepBackupReconcile, StepShadowMatch, StepAcquisitionStop, StepDrainTasks, StepSchedulesDisabled, StepOldRevoked, StepCredentialIsolated, StepNegativeControls} {
		if err := svc.RecordStep(ctx, cut, step); err != nil {
			t.Fatalf("step %s: %v", step, err)
		}
	}
	res, err := svc.CompleteCutover(ctx, cut)
	if err != nil {
		t.Fatalf("complete cutover: %v", err)
	}
	if res.Status != StatusUnowned {
		t.Fatalf("after cutover resource must be unowned pending new issue, got %s", res.Status)
	}
	// After cutover the legacy publisher is permanently disqualified.
	if _, err := svc.Issue(context.Background(), IssueRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "legacy-watcher", Publisher: PublisherLegacy, Epoch: 6, LeaseSeconds: 604800, Now: now}); err == nil {
		t.Fatal("legacy publisher must not issue after cutover")
	}
	// Shadow comparison: read-only match against DB.
	issue(t, svc, "freelancer:acc-2", "legacy-watcher", 3, now)
	match := Snapshot{Type: TypeAccount, Key: "freelancer:acc-2", Owner: "legacy-watcher", Epoch: 3, Publisher: PublisherLegacy, Status: StatusActive, LeaseUntil: now.Unix() + 604800}
	if err := svc.CompareShadow(ctx, CutoverRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-2", Now: now}, match); err != nil {
		t.Fatalf("shadow match: %v", err)
	}
	mismatch := match
	mismatch.Epoch = 2
	if err := svc.CompareShadow(ctx, CutoverRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-2", Now: now}, mismatch); err == nil {
		t.Fatal("shadow mismatch must deny")
	}
}

func TestRollbackSingleResourceOnly(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	issue(t, svc, "freelancer:acc-1", "legacy-watcher", 5, now)
	issue(t, svc, "freelancer:acc-2", "legacy-watcher", 7, now)

	if err := svc.Rollback(ctx, RollbackRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Actor: "operator", Reason: "new endpoint regression", NewEndpointOwner: "factory-ai", Epoch: 6, Now: now}); err != nil {
		t.Fatal(err)
	}
	r1, _ := svc.Get(ctx, "t1", TypeAccount, "freelancer:acc-1")
	if r1.Status != StatusUnowned {
		t.Fatalf("rolled-back resource must be unowned pending restore, got %s", r1.Status)
	}
	// The other resource is untouched.
	r2, _ := svc.Get(ctx, "t1", TypeAccount, "freelancer:acc-2")
	if r2.Status != StatusActive || r2.Epoch != 7 || r2.Owner != "legacy-watcher" {
		t.Fatalf("rollback leaked to other resource: %+v", r2)
	}
	// Rollback raise the floor past the new endpoint's epoch so it cannot return.
	r1f, _ := svc.floor(ctx, "t1", TypeAccount, "freelancer:acc-1")
	if r1f < 6 {
		t.Fatalf("rollback floor=%d must cover new endpoint epoch", r1f)
	}
}

// H1: Rollback must reject a non-positive epoch and must cover the
// currently-held epoch even when the request epoch is stale.
func TestRollbackCoversCurrentEpochAndRejectsInvalidEpoch(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	issue(t, svc, "freelancer:acc-1", "legacy-watcher", 5, now)
	// Epoch 0 request: rejected, resource untouched.
	err := svc.Rollback(ctx, RollbackRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Epoch: 0, Actor: "op", Now: now})
	if !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("epoch 0 rollback: want ErrInvalidRequest, got %v", err)
	}
	res, err := svc.Get(ctx, "t1", TypeAccount, "freelancer:acc-1")
	if err != nil || res.Status != StatusActive || res.Owner != "legacy-watcher" {
		t.Fatalf("rollback epoch 0 must not mutate: %+v err=%v", res, err)
	}
	// Stale request epoch below the held epoch: floor still covers the holder.
	if err := svc.Rollback(ctx, RollbackRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Epoch: 3, Actor: "op", Now: now}); err != nil {
		t.Fatal(err)
	}
	floor, err := svc.floor(ctx, "t1", TypeAccount, "freelancer:acc-1")
	if err != nil || floor != 5 {
		t.Fatalf("floor=%d err=%v (must cover held epoch 5)", floor, err)
	}
	// The rolled-back endpoint cannot re-issue at its exact prior epoch.
	if _, err := svc.Issue(ctx, IssueRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "factory-ai", Publisher: PublisherFactoryAI, Epoch: 5, Now: now}); !errors.Is(err, ErrEpochBelowFloor) {
		t.Fatalf("re-issue at epoch 5: want ErrEpochBelowFloor, got %v", err)
	}
}

// M2: CompleteCutover must refuse a quarantined resource; explicit operator
// Reset is the only exit from quarantine.
func TestCompleteCutoverRefusesQuarantinedAndResetRestores(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	issue(t, svc, "freelancer:acc-1", "legacy-watcher", 5, now)
	for _, step := range RequiredSteps {
		if err := svc.RecordStep(ctx, CutoverRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1"}, step); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.Quarantine(ctx, QuarantineRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Actor: "op", Reason: "anomaly", Now: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CompleteCutover(ctx, CutoverRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Now: now}); !errors.Is(err, ErrStatusDenied) {
		t.Fatalf("cutover on quarantined: want ErrStatusDenied, got %v", err)
	}
	// Reset is the operator's explicit un-quarantine back to unowned.
	if err := svc.Reset(ctx, ResetRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Actor: "op", Now: now}); err != nil {
		t.Fatal(err)
	}
	res, err := svc.Get(ctx, "t1", TypeAccount, "freelancer:acc-1")
	if err != nil || res.Status != StatusUnowned {
		t.Fatalf("reset: %+v err=%v", res, err)
	}
	// Cutover completes after reset (steps were journaled before quarantine).
	if _, err := svc.CompleteCutover(ctx, CutoverRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Now: now}); err != nil {
		t.Fatal(err)
	}
}

// M3: legacy disqualification holds even when the resource row is gone but
// the floor row carries the flag.
func TestLegacyDisqualifiedSurvivesResourceRowLoss(t *testing.T) {
	svc, st := newFixture(t)
	ctx := context.Background()
	now := time.Unix(1000, 0)
	issue(t, svc, "freelancer:acc-1", "legacy-watcher", 5, now)
	if err := svc.Revoke(ctx, RevokeRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Actor: "op", Reason: "test", Now: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.DB().Exec("DELETE FROM ownership_resource WHERE tenant_id = 't1' AND resource_type = ? AND resource_key = ?", TypeAccount, "freelancer:acc-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Issue(ctx, IssueRequest{TenantID: "t1", Type: TypeAccount, Key: "freelancer:acc-1", Owner: "legacy-watcher", Publisher: PublisherLegacy, Epoch: 9, Now: now}); !errors.Is(err, ErrPublisherDenied) {
		t.Fatalf("legacy re-issue without resource row: want ErrPublisherDenied, got %v", err)
	}
}
