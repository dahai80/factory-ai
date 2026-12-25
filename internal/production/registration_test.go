package production

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

func freezeRequest(runID string) RegistrationRequest {
	return RegistrationRequest{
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
	}
}

func freezeWith(t *testing.T, svc *Service, req RegistrationRequest) Manifest {
	t.Helper()
	manifest, err := svc.Register(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

func TestRegisterRejectsInvalidRegistration(t *testing.T) {
	svc, _, _ := newExecutorFixture(t)
	cases := map[string]func(*RegistrationRequest){
		"missing owner":        func(r *RegistrationRequest) { r.Owner = "" },
		"unsupported executor": func(r *RegistrationRequest) { r.Executor = "nosuch" },
		"missing sow hash":     func(r *RegistrationRequest) { r.SOWHash = "" },
		"short input hash":     func(r *RegistrationRequest) { r.InputHash = "abc" },
		"missing platform":     func(r *RegistrationRequest) { r.Platform.OS = "" },
		"missing budget":       func(r *RegistrationRequest) { r.BudgetReservationID = "" },
		"missing correlation":  func(r *RegistrationRequest) { r.CorrelationID = "" },
	}
	for name, mutate := range cases {
		req := freezeRequest("run-reg-" + name)
		mutate(&req)
		if _, err := svc.Register(context.Background(), req); !errors.Is(err, ErrRegistrationInvalid) {
			t.Fatalf("%s: expected ErrRegistrationInvalid, got %v", name, err)
		}
	}
}

func TestRegisterFreezeIdempotentAndDuplicateIdentity(t *testing.T) {
	svc, _, _ := newExecutorFixture(t)
	req := freezeRequest("run-freeze")
	first := freezeWith(t, svc, req)
	// Same identity and same managed inputs: idempotent, zero additional runs.
	second, err := svc.Register(context.Background(), req)
	if err != nil || second != first {
		t.Fatalf("idempotent manifest=%+v first=%+v error=%v", second, first, err)
	}
	// Changed managed inputs on the same identity: rejected — a linked
	// immutable build version must be registered instead.
	changed := req
	changed.InputHash = strings.Repeat("9", 64)
	if _, err := svc.Register(context.Background(), changed); !errors.Is(err, ErrProductionExists) {
		t.Fatalf("changed inputs on frozen identity: expected ErrProductionExists, got %v", err)
	}
}

func TestChangedInputsCreateLinkedBuildVersionRetainingCost(t *testing.T) {
	svc, _, _ := newExecutorFixture(t)
	req := freezeRequest("run-linked")
	first := freezeWith(t, svc, req)
	// Mark cost on the first manifest as a prior run would.
	if err := svc.RecordCost(context.Background(), first.Key(), 5000); err != nil {
		t.Fatal(err)
	}
	next := req
	next.BuildVersion = 0 // let the service allocate the next linked version
	next.InputHash = strings.Repeat("9", 64)
	next.RunID = "run-linked-2"
	manifest, err := svc.Register(context.Background(), next)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.BuildVersion != first.BuildVersion+1 {
		t.Fatalf("expected linked build version %d, got %d", first.BuildVersion+1, manifest.BuildVersion)
	}
	if manifest.PriorBuildVersion != first.BuildVersion {
		t.Fatalf("expected prior build version %d, got %d", first.BuildVersion, manifest.PriorBuildVersion)
	}
	if manifest.CumulativeCostMinor != 5000 {
		t.Fatalf("expected cumulative cost retained 5000, got %d", manifest.CumulativeCostMinor)
	}
}

func TestStartRequiresFrozenRegistrationAndIsolation(t *testing.T) {
	// Self-contained fixture: commercial production_run registered, but no
	// frozen manifest and no isolation root.
	path := t.TempDir() + "/gate.db"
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
	if _, err := svc.Start(context.Background(), startRequest("run-1")); !errors.Is(err, ErrRegistrationRequired) {
		t.Fatalf("expected ErrRegistrationRequired without manifest, got %v", err)
	}
	if _, err := svc.Register(context.Background(), freezeRequest("run-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Start(context.Background(), startRequest("run-1")); !errors.Is(err, ErrIsolationRequired) {
		t.Fatalf("expected ErrIsolationRequired without isolation, got %v", err)
	}
	if _, err := svc.PrepareIsolation(context.Background(), "tenant-1", "run-1", path+"_runs"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Start(context.Background(), startRequest("run-1")); err != nil {
		t.Fatalf("expected start to proceed with registration+isolation, got %v", err)
	}
}

func TestManifestLookupByRun(t *testing.T) {
	svc, _, _ := newExecutorFixture(t)
	req := freezeRequest("run-lookup")
	frozen := freezeWith(t, svc, req)
	manifest, err := svc.Manifest(context.Background(), "tenant-1", "run-lookup")
	if err != nil {
		t.Fatal(err)
	}
	if manifest != frozen {
		t.Fatalf("manifest=%+v frozen=%+v", manifest, frozen)
	}
	if _, err := svc.Manifest(context.Background(), "tenant-1", "missing"); !errors.Is(err, ErrRegistrationRequired) {
		t.Fatalf("expected ErrRegistrationRequired for unknown run, got %v", err)
	}
}

func TestPrepareIsolationFreshRootsAndNoAmbientCredentials(t *testing.T) {
	svc, _, _ := newExecutorFixture(t)
	root := t.TempDir()
	manifest, err := svc.PrepareIsolation(context.Background(), "tenant-1", "run-iso", root)
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{manifest.Workspace, manifest.Dependencies, manifest.Cache, manifest.Temp} {
		if dir == "" {
			t.Fatal("isolation manifest has empty directory")
		}
	}
	if manifest.Env["HOME"] == "" || strings.Contains(manifest.Env["HOME"], "/Users/") {
		t.Fatalf("HOME must be redirected into the run root, got %q", manifest.Env["HOME"])
	}
	for key := range manifest.Env {
		upper := strings.ToUpper(key)
		if strings.Contains(upper, "TOKEN") || strings.Contains(upper, "SECRET") || strings.Contains(upper, "KEY") || strings.Contains(upper, "PASSWORD") {
			t.Fatalf("isolation env carries ambient credential var %q", key)
		}
	}
	// A second prepare on the same identity must not reuse the dirty root.
	if _, err := svc.PrepareIsolation(context.Background(), "tenant-1", "run-iso", root); !errors.Is(err, ErrIsolationDirty) {
		t.Fatalf("expected ErrIsolationDirty on prepared root, got %v", err)
	}
}

func TestCheckOriginDeniesCommercialAndUnapproved(t *testing.T) {
	svc, _, _ := newExecutorFixture(t)
	for _, origin := range []string{"pypi.org", "files.pythonhosted.org", "proxy.golang.org"} {
		if err := svc.CheckOrigin(origin); err != nil {
			t.Fatalf("approved origin %s denied: %v", origin, err)
		}
	}
	for _, origin := range []string{"www.freelancer.com", "www.upwork.com", "evil.example"} {
		if err := svc.CheckOrigin(origin); !errors.Is(err, ErrOriginDenied) {
			t.Fatalf("origin %s: expected ErrOriginDenied, got %v", origin, err)
		}
	}
}

func TestDependencyLockImmutableAndLimits(t *testing.T) {
	svc, _, _ := newExecutorFixture(t)
	identity := freezeRequest("run-deps").Identity()
	lock := DependencyLockRequest{
		Identity: identity,
		Entries: []DependencyEntry{
			{Name: "requests", Version: "2.32.0", Origin: "pypi.org", SHA256: strings.Repeat("1", 64), Kind: "declared", Bytes: 50000},
			{Name: "click", Version: "8.1.7", Origin: "pypi.org", SHA256: strings.Repeat("2", 64), Kind: "declared", Bytes: 200000},
		},
	}
	if err := svc.LockDependencies(context.Background(), lock); err != nil {
		t.Fatal(err)
	}
	// Same build version, different content: immutable.
	changed := lock
	changed.Entries = lock.Entries[:1]
	if err := svc.LockDependencies(context.Background(), changed); !errors.Is(err, ErrDependencyLockConflict) {
		t.Fatalf("expected ErrDependencyLockConflict, got %v", err)
	}
	// Unapproved origin and malformed hash reject.
	bad := lock
	bad.Entries = []DependencyEntry{{Name: "x", Version: "1", Origin: "evil.example", SHA256: strings.Repeat("3", 64), Kind: "declared"}}
	if err := svc.LockDependencies(context.Background(), bad); !errors.Is(err, ErrOriginDenied) {
		t.Fatalf("expected ErrOriginDenied, got %v", err)
	}
	bad.Entries[0].Origin = "pypi.org"
	bad.Entries[0].SHA256 = "nothex"
	if err := svc.LockDependencies(context.Background(), bad); !errors.Is(err, ErrRegistrationInvalid) {
		t.Fatalf("expected ErrRegistrationInvalid for bad hash, got %v", err)
	}
}

func TestDependencyAdditionCapPerMilestoneIgnoresRunIDs(t *testing.T) {
	svc, _, _ := newExecutorFixture(t)
	identity := freezeRequest("run-cap").Identity()
	lock := DependencyLockRequest{Identity: identity, Entries: []DependencyEntry{
		{Name: "base", Version: "1", Origin: "pypi.org", SHA256: strings.Repeat("1", 64), Kind: "declared", Bytes: 10},
	}}
	if err := svc.LockDependencies(context.Background(), lock); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := svc.RecordDependencyAddition(ctx, "tenant-1", identity.MilestoneID, "run-cap", "dep-one", strings.Repeat("a", 64), time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	// A different run ID on the same milestone does not reset the cap.
	if err := svc.RecordDependencyAddition(ctx, "tenant-1", identity.MilestoneID, "run-cap-2", "dep-two", strings.Repeat("b", 64), time.Unix(2, 0)); err != nil {
		t.Fatal(err)
	}
	if err := svc.RecordDependencyAddition(ctx, "tenant-1", identity.MilestoneID, "run-cap-3", "dep-three", strings.Repeat("c", 64), time.Unix(3, 0)); !errors.Is(err, ErrDependencyCapExceeded) {
		t.Fatalf("expected ErrDependencyCapExceeded, got %v", err)
	}
	// Duplicate of the same addition is idempotent.
	if err := svc.RecordDependencyAddition(ctx, "tenant-1", identity.MilestoneID, "run-cap", "dep-one", strings.Repeat("a", 64), time.Unix(4, 0)); err != nil {
		t.Fatalf("duplicate addition should be idempotent, got %v", err)
	}
}

func TestScanGateBlocksMissingExpiredAndBlockingFindings(t *testing.T) {
	svc, _, _ := newExecutorFixture(t)
	identity := freezeRequest("run-scan").Identity()
	ctx := context.Background()
	// Missing scan blocks.
	if err := svc.RequireScan(ctx, identity, time.Unix(100, 0)); !errors.Is(err, ErrScanRequired) {
		t.Fatalf("expected ErrScanRequired, got %v", err)
	}
	// Incomplete snapshot (no offline empty proof) blocks.
	incomplete := ScanSnapshot{Identity: identity, Scanner: "trivy", ScannerVersion: "0.50", DatabaseChecksum: strings.Repeat("f", 64), SyncedAt: time.Unix(10, 0), ExpiresAt: time.Unix(200, 0), Findings: []ScanFinding{}}
	if err := svc.RecordScan(ctx, incomplete); !errors.Is(err, ErrScanRequired) {
		t.Fatalf("expected ErrScanRequired for snapshot without offline proof, got %v", err)
	}
	// Expired database blocks.
	expired := incomplete
	expired.OfflineEmptyProof = true
	expired.ExpiresAt = time.Unix(50, 0)
	if err := svc.RecordScan(ctx, expired); err != nil {
		t.Fatal(err)
	}
	if err := svc.RequireScan(ctx, identity, time.Unix(100, 0)); !errors.Is(err, ErrScanRequired) {
		t.Fatalf("expected ErrScanRequired for expired snapshot, got %v", err)
	}
	// Fresh clean snapshot passes.
	clean := ScanSnapshot{Identity: identity, Scanner: "trivy", ScannerVersion: "0.50", DatabaseChecksum: strings.Repeat("f", 64), SyncedAt: time.Unix(10, 0), ExpiresAt: time.Unix(200, 0), OfflineEmptyProof: true, Findings: []ScanFinding{}}
	if err := svc.RecordScan(ctx, clean); err != nil {
		t.Fatal(err)
	}
	if err := svc.RequireScan(ctx, identity, time.Unix(100, 0)); err != nil {
		t.Fatalf("clean snapshot should pass, got %v", err)
	}
	// New high-risk finding blocks; unchanged low-severity does not.
	blocked := clean
	blocked.Findings = []ScanFinding{{ID: "CVE-1", Severity: "high", Status: "new"}}
	if err := svc.RecordScan(ctx, blocked); err != nil {
		t.Fatal(err)
	}
	if err := svc.RequireScan(ctx, identity, time.Unix(150, 0)); !errors.Is(err, ErrScanFindingBlocked) {
		t.Fatalf("expected ErrScanFindingBlocked, got %v", err)
	}
}
