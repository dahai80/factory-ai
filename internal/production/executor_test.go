package production

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/commercial"
	"github.com/dahai80/factory-ai/internal/store"
)

type fakeBackend struct {
	mu        sync.Mutex
	starts    int
	cancels   int
	lookups   int
	facts     map[CorrelationKey]RunFact
	startErr  error
	startRef  RunRef
	startHook func(context.Context) error
}

func (b *fakeBackend) Start(_ context.Context, req StartRequest) (RunRef, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.starts++
	hook := b.startHook
	b.mu.Unlock()
	if hook != nil {
		if err := hook(context.Background()); err != nil {
			b.mu.Lock()
			defer b.mu.Unlock()
			return RunRef{}, err
		}
	}
	b.mu.Lock()
	if b.startErr != nil {
		return RunRef{}, b.startErr
	}
	if b.startRef.ExecutorRunID != "" {
		return b.startRef, nil
	}
	return RunRef{ExecutorRunID: "executor-" + req.RunID, Executor: req.Executor, Correlation: req.Correlation()}, nil
}

func (b *fakeBackend) Lookup(_ context.Context, key CorrelationKey) (RunFact, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lookups++
	if fact, ok := b.facts[key]; ok {
		return fact, nil
	}
	return RunFact{Correlation: key, State: RunAbsent}, nil
}

func (b *fakeBackend) Cancel(_ context.Context, key CorrelationKey) (CancelFact, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cancels++
	return CancelFact{Correlation: key, Requested: true, Acknowledged: true, Terminal: true}, nil
}

func newExecutorFixture(t *testing.T) (*Service, *fakeBackend, string) {
	t.Helper()
	dir := t.TempDir()
	path := dir + "/production.db"
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	backend := &fakeBackend{facts: make(map[CorrelationKey]RunFact)}
	svc := New(st)
	svc.RegisterExecutor("cowork", backend)
	registerProduction(t, st, "run-1")
	freezeFixture(t, svc, "run-1", dir+"_runs")
	return svc, backend, path
}

// freezeFixture freezes the manifest and isolation root the Start gate
// requires; tests that exercise the gate call Register/PrepareIsolation
// themselves on a fresh fixture instead.
func freezeFixture(t *testing.T, svc *Service, runID, runsRoot string) {
	t.Helper()
	_, err := svc.Register(context.Background(), RegistrationRequest{
		TenantID: "tenant-1", RunID: runID,
		MilestoneID: "milestone-" + runID, ContractVersion: 1, BuildVersion: 1,
		Owner: "operator", Executor: "cowork",
		SOWHash:                   strings.Repeat("c", 64),
		InputHash:                 strings.Repeat("a", 64),
		DependencyDeclarationHash: strings.Repeat("d", 64),
		BaseImageDigest:           "sha256:" + strings.Repeat("e", 64),
		Platform:                  TargetPlatform{OS: "linux", Arch: "arm64", Libc: "glibc", RuntimeABI: "go1.26"},
		BudgetReservationID:       "reservation-1",
		CorrelationID:             "corr-" + runID,
		Now:                       time.Unix(2000, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PrepareIsolation(context.Background(), "tenant-1", runID, runsRoot); err != nil {
		t.Fatal(err)
	}
}

func registerProduction(t *testing.T, st *store.Store, runID string) {
	t.Helper()
	_, err := commercial.New(st, nil).RegisterProduction(context.Background(), commercial.ProductionRequest{
		Mutation: commercial.Mutation{TenantID: "tenant-1", Actor: "operator", EvidenceRef: "evidence/production", IdempotencyKey: "register/" + runID, Now: time.Unix(1000, 0)},
		RunID:    runID, MilestoneID: "milestone-" + runID, ContractVersion: 1, BuildVersion: 1,
		InputHash: strings.Repeat("a", 64),
	})
	if err != nil {
		t.Fatal(err)
	}
}

func startRequest(runID string) StartRequest {
	return StartRequest{
		TenantID: "tenant-1", RunID: runID, ContractVersion: 1, MilestoneID: "milestone-" + runID,
		BuildVersion: 1, Executor: "cowork", BudgetReservationID: "reservation-1",
		InputHash: strings.Repeat("a", 64), PolicyBindingHash: strings.Repeat("b", 64),
	}
}

func TestCorrelationStartIdempotencyAndConflictingInput(t *testing.T) {
	svc, backend, _ := newExecutorFixture(t)
	req := startRequest("run-1")
	first, err := svc.Start(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.Start(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if first != second || backend.starts != 1 {
		t.Fatalf("start refs=%+v/%+v backend starts=%d, want one", first, second, backend.starts)
	}
	conflict := req
	conflict.PolicyBindingHash = strings.Repeat("c", 64)
	if _, err := svc.Start(context.Background(), conflict); !errors.Is(err, ErrCorrelationConflict) {
		t.Fatalf("different input error=%v, want ErrCorrelationConflict", err)
	}
	if backend.starts != 1 {
		t.Fatalf("conflicting input reached executor %d times", backend.starts)
	}
}

func TestCancelBeforeStartSurvivesRestartAndBlocksLateStarts(t *testing.T) {
	svc, backend, _ := newExecutorFixture(t)
	key := CorrelationKey{TenantID: "tenant-1", RunID: "run-1"}
	cancel, err := svc.Cancel(context.Background(), key)
	if err != nil || !cancel.Requested || !cancel.Tombstoned {
		t.Fatalf("cancel-before-start=%+v error=%v", cancel, err)
	}
	restarted := New(svc.st)
	restarted.RegisterExecutor("cowork", backend)
	for i := 0; i < 2; i++ {
		if _, err := restarted.Start(context.Background(), startRequest("run-1")); !errors.Is(err, ErrCancelled) {
			t.Fatalf("late start %d error=%v, want ErrCancelled", i, err)
		}
	}
	if backend.starts != 0 {
		t.Fatalf("tombstoned run executed %d times", backend.starts)
	}
	if _, err := restarted.Cancel(context.Background(), key); err != nil {
		t.Fatalf("duplicate cancel: %v", err)
	}
	if backend.cancels != 0 {
		t.Fatalf("tombstone without executor must not call backend, got %d", backend.cancels)
	}
}

func TestStartTransportLossRequiresLookupAndNeverRetries(t *testing.T) {
	svc, backend, _ := newExecutorFixture(t)
	backend.startErr = errors.New("connection lost after submit")
	backend.startHook = func(context.Context) error {
		return svc.st.DB().Ping()
	}
	if _, err := svc.Start(context.Background(), startRequest("run-1")); !errors.Is(err, ErrStartUnknown) {
		t.Fatalf("start error=%v, want ErrStartUnknown", err)
	}
	fact, err := svc.Lookup(context.Background(), CorrelationKey{TenantID: "tenant-1", RunID: "run-1"})
	if err != nil || fact.State != RunUnknown {
		t.Fatalf("lookup=%+v error=%v, want unknown local fact", fact, err)
	}
	if _, err := svc.Start(context.Background(), startRequest("run-1")); !errors.Is(err, ErrStartUnknown) {
		t.Fatalf("blind retry error=%v, want ErrStartUnknown", err)
	}
	if backend.starts != 1 || backend.lookups != 1 {
		t.Fatalf("backend starts=%d lookups=%d, want 1/1", backend.starts, backend.lookups)
	}
}

func TestLateTerminalFactDoesNotUnfreezeOrQualifyDelivery(t *testing.T) {
	svc, backend, _ := newExecutorFixture(t)
	key := CorrelationKey{TenantID: "tenant-1", RunID: "run-1"}
	backend.startHook = func(context.Context) error {
		_, err := svc.Cancel(context.Background(), key)
		return err
	}
	if _, err := svc.Start(context.Background(), startRequest("run-1")); !errors.Is(err, ErrStartUnknown) {
		t.Fatalf("cancel racing start error=%v, want ErrStartUnknown", err)
	}
	backend.facts[key] = RunFact{Correlation: key, State: RunTerminal, TerminalState: "ok", FinalCostMinor: 1250, EvidenceRef: "evidence/late"}
	fact, err := svc.Lookup(context.Background(), key)
	if err != nil || fact.State != RunTerminal || fact.FinalCostMinor != 1250 || !fact.CancelRequested {
		t.Fatalf("late fact=%+v error=%v", fact, err)
	}
	var frozen int
	if err := svc.st.DB().QueryRow("SELECT cancelled_tombstone FROM production_correlation WHERE tenant_id = ? AND run_id = ?", key.TenantID, key.RunID).Scan(&frozen); err != nil {
		t.Fatal(err)
	}
	if frozen != 1 {
		t.Fatal("late terminal result removed cancellation tombstone")
	}
}

func TestStartTerminalStateReturnsOriginalRun(t *testing.T) {
	svc, backend, _ := newExecutorFixture(t)
	key := CorrelationKey{TenantID: "tenant-1", RunID: "run-1"}
	first, err := svc.Start(context.Background(), startRequest("run-1"))
	if err != nil {
		t.Fatal(err)
	}
	backend.facts[key] = RunFact{Correlation: key, State: RunTerminal, ExecutorRunID: first.ExecutorRunID, TerminalState: "ok", FinalCostMinor: 900, EvidenceRef: "evidence/done"}
	fact, err := svc.Lookup(context.Background(), key)
	if err != nil || fact.State != RunTerminal {
		t.Fatalf("lookup=%+v error=%v, want terminal", fact, err)
	}
	again, err := svc.Start(context.Background(), startRequest("run-1"))
	if err != nil {
		t.Fatalf("start after terminal: %v", err)
	}
	if again != first || backend.starts != 1 {
		t.Fatalf("replay ref=%+v starts=%d, want original run, one backend start", again, backend.starts)
	}
}

func TestCancelDoesNotClobberRecordedTerminalFacts(t *testing.T) {
	svc, backend, _ := newExecutorFixture(t)
	key := CorrelationKey{TenantID: "tenant-1", RunID: "run-1"}
	ref, err := svc.Start(context.Background(), startRequest("run-1"))
	if err != nil {
		t.Fatal(err)
	}
	backend.facts[key] = RunFact{Correlation: key, State: RunTerminal, ExecutorRunID: ref.ExecutorRunID, TerminalState: "ok", FinalCostMinor: 1250, EvidenceRef: "evidence/late"}
	if _, err := svc.Lookup(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Cancel(context.Background(), key); err != nil {
		t.Fatalf("cancel after terminal: %v", err)
	}
	var terminalState, evidence string
	var cost int64
	if err := svc.st.DB().QueryRow("SELECT terminal_state, final_cost_minor, evidence_ref FROM production_correlation WHERE tenant_id = ? AND run_id = ?", key.TenantID, key.RunID).Scan(&terminalState, &cost, &evidence); err != nil {
		t.Fatal(err)
	}
	if terminalState != "ok" || cost != 1250 || evidence != "evidence/late" {
		t.Fatalf("terminal facts clobbered: state=%q cost=%d evidence=%q, want ok/1250/evidence/late", terminalState, cost, evidence)
	}
}

func TestConcurrentServiceInstancesShareDurableStartClaim(t *testing.T) {
	_, backend, path := newExecutorFixture(t)
	secondStore, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer secondStore.Close()
	if err := secondStore.Migrate(); err != nil {
		t.Fatal(err)
	}
	firstStore, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer firstStore.Close()
	entered := make(chan struct{})
	release := make(chan struct{})
	backend.startHook = func(context.Context) error {
		close(entered)
		<-release
		return nil
	}
	first := New(firstStore)
	second := New(secondStore)
	first.RegisterExecutor("cowork", backend)
	second.RegisterExecutor("cowork", backend)
	firstResult := make(chan error, 1)
	go func() {
		_, err := first.Start(context.Background(), startRequest("run-1"))
		firstResult <- err
	}()
	<-entered
	if _, err := second.Start(context.Background(), startRequest("run-1")); !errors.Is(err, ErrStartUnknown) {
		t.Fatalf("second service duplicated in-flight start: %v", err)
	}
	close(release)
	if err := <-firstResult; err != nil {
		t.Fatal(err)
	}
	if backend.starts != 1 {
		t.Fatalf("cross-service backend starts=%d, want 1", backend.starts)
	}
}

func TestConcurrentStartsCallBackendOnce(t *testing.T) {
	svc, backend, _ := newExecutorFixture(t)
	start := make(chan struct{})
	errs := make(chan error, 8)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := svc.Start(context.Background(), startRequest("run-1"))
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil && !errors.Is(err, ErrStartUnknown) {
			t.Errorf("concurrent start: %v", err)
		}
	}
	if backend.starts != 1 {
		t.Fatalf("backend starts=%d, want 1", backend.starts)
	}
}
