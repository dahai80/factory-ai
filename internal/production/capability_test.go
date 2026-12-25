package production

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCapabilityRequiresExactVerifiedExecutionEnvironment(t *testing.T) {
	svc, _, _ := newExecutorFixture(t)
	base := Capability{TenantID: "tenant-1", Executor: "cowork", ExecutorVersion: "1.2.3", Environment: "test-macos-arm64", Action: "cancel", Status: "verified", VerifiedAt: time.Unix(1000, 0), EvidenceRef: "evidence/capability"}
	if err := svc.RequireCapability(context.Background(), base); !errors.Is(err, ErrCapabilityUnverified) {
		t.Fatalf("unrecorded capability error=%v", err)
	}
	if err := svc.RecordCapability(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	if err := svc.RequireCapability(context.Background(), base); err != nil {
		t.Fatalf("recorded capability: %v", err)
	}
	otherVersion := base
	otherVersion.ExecutorVersion = "1.2.4"
	if err := svc.RequireCapability(context.Background(), otherVersion); !errors.Is(err, ErrCapabilityUnverified) {
		t.Fatalf("different executor version inherited verification: %v", err)
	}
	for _, status := range []string{"unverified", "unsupported"} {
		record := base
		record.Executor = "local-" + status
		record.Status = status
		if err := svc.RecordCapability(context.Background(), record); err != nil {
			t.Fatal(err)
		}
		if err := svc.RequireCapability(context.Background(), record); !errors.Is(err, ErrCapabilityUnverified) {
			t.Fatalf("status %s admitted unattended execution: %v", status, err)
		}
	}
}

func TestCancelRegisteredWithoutExecutorIDUsesCorrelation(t *testing.T) {
	svc, backend, _ := newExecutorFixture(t)
	req := startRequest("run-1")
	started := make(chan struct{})
	release := make(chan struct{})
	backend.startHook = func(context.Context) error {
		close(started)
		<-release
		return nil
	}
	startResult := make(chan error, 1)
	go func() {
		_, err := svc.Start(context.Background(), req)
		startResult <- err
	}()
	<-started
	fact, err := svc.Cancel(context.Background(), req.Correlation())
	if err != nil || !fact.Requested || !fact.Acknowledged {
		t.Fatalf("cancel without executor run id=%+v error=%v", fact, err)
	}
	if backend.cancels != 1 {
		t.Fatalf("backend cancels=%d, want 1", backend.cancels)
	}
	close(release)
	if err := <-startResult; !errors.Is(err, ErrStartUnknown) {
		t.Fatalf("raced start error=%v, want lookup-required unknown", err)
	}
}
