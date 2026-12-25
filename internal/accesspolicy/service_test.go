package accesspolicy

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

func testPolicy(key PolicyKey) Policy {
	return Policy{
		PolicyKey:      key,
		Mode:           "read",
		AllowedOrigins: []string{"https://source.invalid"},
		AllowedFields:  []string{"title", "budget"},
		RetentionDays:  30,
		ModelScope:     ModelScope{NoLLM: true},
		EvidenceRef:    "evidence/review-1",
		ReviewedBy:     "operator-1",
		ReviewedAt:     100,
		ExpiresAt:      1000,
	}
}

func testKey() PolicyKey {
	return PolicyKey{TenantID: "tenant-1", Platform: "example", AccountID: "account-1", Channel: "api", Action: "read", Version: 1}
}

func newService(t *testing.T) (*Service, *store.Store) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "policy.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	return New(st), st
}

func TestPublishIndependentConnectionsAllowOneActiveVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "policy.db")
	first, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if err := first.Migrate(); err != nil {
		t.Fatal(err)
	}
	second, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	one, two := New(first), New(second)
	key := testKey()
	if _, err := one.Publish(context.Background(), 0, testPolicy(key)); err != nil {
		t.Fatal(err)
	}
	key.Version = 2
	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, svc := range []*Service{one, two} {
		wg.Add(1)
		go func(svc *Service) {
			defer wg.Done()
			<-start
			_, err := svc.Publish(context.Background(), 1, testPolicy(key))
			errs <- err
		}(svc)
	}
	close(start)
	wg.Wait()
	close(errs)
	succeeded, conflicted := 0, 0
	for err := range errs {
		if err == nil {
			succeeded++
		} else if errors.Is(err, ErrVersionConflict) {
			conflicted++
		} else {
			t.Fatalf("unexpected publish error: %v", err)
		}
	}
	if succeeded != 1 || conflicted != 1 {
		t.Fatalf("publish results succeeded=%d conflicts=%d, want 1 each", succeeded, conflicted)
	}
	var active int
	if err := first.DB().QueryRow("SELECT COUNT(*) FROM access_policy WHERE status = 'active'").Scan(&active); err != nil {
		t.Fatal(err)
	}
	if active != 1 {
		t.Fatalf("active policy rows=%d, want 1", active)
	}
}

func TestPublishWrongExpectedVersionLeavesPriorActive(t *testing.T) {
	svc, st := newService(t)
	key := testKey()
	if _, err := svc.Publish(context.Background(), 0, testPolicy(key)); err != nil {
		t.Fatal(err)
	}
	next := testPolicy(key)
	next.Version = 2
	if _, err := svc.Publish(context.Background(), 0, next); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale publish error=%v, want ErrVersionConflict", err)
	}
	policy, err := svc.Authorize(context.Background(), key, time.Unix(500, 0))
	if err != nil || policy.Version != 1 {
		t.Fatalf("prior policy authorization version=%d error=%v", policy.Version, err)
	}
	var retired int
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM access_policy WHERE status = 'retired'").Scan(&retired); err != nil {
		t.Fatal(err)
	}
	if retired != 0 {
		t.Fatalf("retired rows=%d after stale publish", retired)
	}
}

func TestPublishRollbackRestoresPriorActive(t *testing.T) {
	svc, st := newService(t)
	key := testKey()
	if _, err := svc.Publish(context.Background(), 0, testPolicy(key)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.DB().Exec(`CREATE TRIGGER reject_second_policy BEFORE INSERT ON access_policy WHEN NEW.version = 2 BEGIN SELECT RAISE(ABORT, 'injected insert failure'); END`); err != nil {
		t.Fatal(err)
	}
	next := testPolicy(key)
	next.Version = 2
	if _, err := svc.Publish(context.Background(), 1, next); err == nil {
		t.Fatal("publish succeeded, want injected insert failure")
	}
	var status string
	if err := st.DB().QueryRow("SELECT status FROM access_policy WHERE version = 1").Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "active" {
		t.Fatalf("prior status=%q after rollback, want active", status)
	}
}

func TestAuthorizeStrictExpiryRevocationAndNoFallback(t *testing.T) {
	svc, st := newService(t)
	key := testKey()
	if _, err := svc.Publish(context.Background(), 0, testPolicy(key)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Authorize(context.Background(), key, time.Unix(1000, 0)); !errors.Is(err, ErrPolicyExpired) {
		t.Fatalf("expiry equality error=%v, want ErrPolicyExpired", err)
	}
	next := testPolicy(key)
	next.Version = 2
	next.Mode = "execute"
	if _, err := svc.Publish(context.Background(), 1, next); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Authorize(context.Background(), key, time.Unix(500, 0)); !errors.Is(err, ErrPolicyNotFound) {
		t.Fatalf("retired version error=%v, want no active-version fallback", err)
	}
	now := int64(400)
	if _, err := st.DB().Exec("UPDATE access_policy SET status = 'revoked', revoked_at = ? WHERE version = 2", now); err != nil {
		t.Fatal(err)
	}
	key.Version = 2
	if _, err := svc.Authorize(context.Background(), key, time.Unix(500, 0)); !errors.Is(err, ErrPolicyRevoked) {
		t.Fatalf("revoked error=%v, want ErrPolicyRevoked", err)
	}
	key.Version = 1
	if _, err := svc.Authorize(context.Background(), key, time.Unix(500, 0)); !errors.Is(err, ErrPolicyNotFound) {
		t.Fatalf("fallback after revocation error=%v, want no fallback", err)
	}
}

func TestActionsNeverInheritPermissions(t *testing.T) {
	svc, _ := newService(t)
	for _, mode := range []string{"disabled", "manual", "read", "prepare", "execute"} {
		key := testKey()
		key.Action = mode
		draft := testPolicy(key)
		draft.Mode = mode
		if _, err := svc.Publish(context.Background(), 0, draft); err != nil {
			t.Fatal(err)
		}
	}
	for _, requested := range []string{"disabled", "manual", "read", "prepare", "execute"} {
		key := testKey()
		key.Action = requested
		policy, err := svc.Authorize(context.Background(), key, time.Unix(500, 0))
		if err != nil {
			t.Fatal(err)
		}
		if policy.Mode != requested || policy.Action != requested {
			t.Fatalf("requested=%q got action=%q mode=%q", requested, policy.Action, policy.Mode)
		}
	}
	key := testKey()
	key.Action = "read"
	key.Version = 2
	if _, err := svc.Authorize(context.Background(), key, time.Unix(500, 0)); !errors.Is(err, ErrPolicyNotFound) {
		t.Fatalf("unpublished action version error=%v", err)
	}
}

func TestPublishRejectsUnreviewedAndInvalidPolicy(t *testing.T) {
	svc, _ := newService(t)
	draft := testPolicy(testKey())
	draft.ReviewedBy = ""
	if _, err := svc.Publish(context.Background(), 0, draft); err == nil {
		t.Fatal("unreviewed policy published")
	}
	draft = testPolicy(testKey())
	draft.Mode = "inherit"
	if _, err := svc.Publish(context.Background(), 0, draft); err == nil {
		t.Fatal("inherit mode published")
	}
}

func TestSensitiveWriteChecksSecureDeleteOnItsConnection(t *testing.T) {
	svc, st := newService(t)
	write, err := st.WriteDB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := write.ExecContext(context.Background(), "PRAGMA secure_delete=OFF"); err != nil {
		t.Fatal(err)
	}
	if err := write.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Publish(context.Background(), 0, testPolicy(testKey())); !errors.Is(err, ErrSensitiveWriteUnsafe) {
		t.Fatalf("publish error=%v, want secure_delete rejection", err)
	}
	var count int
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM access_policy").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("policy rows=%d after secure_delete rejection", count)
	}
}

func TestPublishUsesCurrentUTCSecondsForReviewTime(t *testing.T) {
	svc, _ := newService(t)
	draft := testPolicy(testKey())
	draft.ReviewedAt = time.Now().Unix() + 60
	if _, err := svc.Publish(context.Background(), 0, draft); err == nil {
		t.Fatal("future review time accepted")
	}
}

func TestAuthorizeReturnsIndependentSlices(t *testing.T) {
	svc, _ := newService(t)
	if _, err := svc.Publish(context.Background(), 0, testPolicy(testKey())); err != nil {
		t.Fatal(err)
	}
	policy, err := svc.Authorize(context.Background(), testKey(), time.Unix(500, 0))
	if err != nil {
		t.Fatal(err)
	}
	policy.AllowedFields[0] = "credential"
	second, err := svc.Authorize(context.Background(), testKey(), time.Unix(500, 0))
	if err != nil {
		t.Fatal(err)
	}
	if second.AllowedFields[0] != "title" {
		t.Fatalf("stored fields mutated through returned policy: %v", second.AllowedFields)
	}
}

func TestReadPoolDoesNotSerializeBehindWriter(t *testing.T) {
	svc, st := newService(t)
	if _, err := svc.Publish(context.Background(), 0, testPolicy(testKey())); err != nil {
		t.Fatal(err)
	}
	if st.WriteDB() == st.ReadDB() {
		t.Fatal("write and read pools are the same handle")
	}
}

func TestSQLiteForeignKeysForPolicyReferences(t *testing.T) {
	_, st := newService(t)
	_, err := st.DB().Exec(`INSERT INTO retention_reference (tenant_id, reference_id, original_sha256, field_name, purpose, policy_tenant_id, policy_platform, policy_account_id, policy_channel, policy_action, policy_version, created_at, minimum_retention_until) VALUES ('tenant-1', 'ref-orphan', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'title', 'quote', 'tenant-1', 'missing', 'account-1', 'api', 'read', 1, 1, 2)`)
	if err == nil {
		t.Fatal("orphan retention reference accepted")
	}
}
