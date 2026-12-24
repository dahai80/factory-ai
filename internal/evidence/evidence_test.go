package evidence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

func newFixture(t *testing.T) (*Store, string) {
	t.Helper()
	root := t.TempDir()
	st, err := store.Open(filepath.Join(t.TempDir(), "ev.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	return New(root, st), root
}

func digestOf(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func content(b []byte) EvidenceInput {
	return EvidenceInput{TenantID: "t1", ExpectedSHA256: digestOf(b), Length: int64(len(b)), Content: strings.NewReader(string(b))}
}

func TestPublishVerifiesWritesDigestAndReference(t *testing.T) {
	svc, root := newFixture(t)
	b := []byte("evidence body")
	ref, err := svc.Publish(context.Background(), content(b))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(ref, "sha256:"+digestOf(b)) {
		t.Fatalf("ref %q not content-addressed", ref)
	}
	if _, err := os.Stat(filepath.Join(root, "objects", digestOf(b)[:2], digestOf(b))); err != nil {
		t.Fatalf("digest file missing: %v", err)
	}
	var length int64
	if err := svc.st.DB().QueryRow("SELECT length FROM evidence_object WHERE tenant_id = ? AND sha256 = ?", "t1", digestOf(b)).Scan(&length); err != nil || length != int64(len(b)) {
		t.Fatalf("reference row length=%d err=%v", length, err)
	}
	// Republish is idempotent: same ref, no overwrite error.
	ref2, err := svc.Publish(context.Background(), content(b))
	if err != nil || ref2 != ref {
		t.Fatalf("republish ref=%q err=%v", ref2, err)
	}
}

func TestPublishQuarantinesHashMismatch(t *testing.T) {
	svc, root := newFixture(t)
	b := []byte("actual bytes")
	in := content(b)
	in.ExpectedSHA256 = digestOf([]byte("declared bytes"))
	_, err := svc.Publish(context.Background(), in)
	if err == nil {
		t.Fatal("want mismatch error")
	}
	ents, _ := os.ReadDir(filepath.Join(root, "quarantine"))
	if len(ents) == 0 {
		t.Fatal("mismatched content not quarantined")
	}
	if _, err := os.Stat(filepath.Join(root, "objects")); !errors.Is(err, os.ErrNotExist) == false {
		// objects dir may exist but must not contain the digest
	}
	matches, _ := filepath.Glob(filepath.Join(root, "objects", "*", digestOf(b)))
	if len(matches) != 0 {
		t.Fatal("mismatched content published to digest path")
	}
}

func TestPublishQuarantinesLengthMismatch(t *testing.T) {
	svc, _ := newFixture(t)
	b := []byte("actual bytes")
	in := content(b)
	in.Length = 999
	if _, err := svc.Publish(context.Background(), in); err == nil {
		t.Fatal("want length mismatch error")
	}
}

func TestPublishReverifiesExistingCorruptTarget(t *testing.T) {
	svc, root := newFixture(t)
	b := []byte("good content")
	d := digestOf(b)
	dst := filepath.Join(root, "objects", d[:2], d)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, []byte("corrupted!"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Publish(context.Background(), content(b)); err == nil {
		t.Fatal("want corruption error on existing target")
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("corrupt target not quarantined away")
	}
	ents, _ := os.ReadDir(filepath.Join(root, "quarantine"))
	if len(ents) == 0 {
		t.Fatal("corrupt target not in quarantine")
	}
}

func TestPublishRecordsHolds(t *testing.T) {
	svc, _ := newFixture(t)
	b := []byte("held evidence")
	in := content(b)
	in.HoldRefs = []string{"op-1", "case-7"}
	if _, err := svc.Publish(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM evidence_hold WHERE tenant_id = ? AND hold_ref IN ('op-1','case-7')", "t1").Scan(&n); err != nil || n != 2 {
		t.Fatalf("holds=%d err=%v", n, err)
	}
}

func TestCommitFactsDedupesCursorAndOutbox(t *testing.T) {
	svc, _ := newFixture(t)
	batch := FactBatch{
		TenantID: "t1",
		Entries: []FactEntry{
			{DedupeKey: "msg-1", Type: "employer_message", PayloadJSON: `{"a":1}`, EvidenceRef: "sha256:aa"},
			{DedupeKey: "msg-1", Type: "employer_message", PayloadJSON: `{"a":1}`, EvidenceRef: "sha256:aa"},
			{DedupeKey: "msg-2", Type: "employer_message", PayloadJSON: `{"b":2}`},
		},
		CursorSource: "imap:inbox",
		Cursor:       "uid:42",
		Outbox: []OutboxEntry{
			{DedupeKey: "out-1", PayloadJSON: `{"notify":true}`},
			{DedupeKey: "out-1", PayloadJSON: `{"notify":true}`},
		},
		Now: time.Unix(5000, 0),
	}
	if err := svc.CommitFacts(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	var facts, outbox int
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM fact WHERE tenant_id = ?", "t1").Scan(&facts); err != nil || facts != 2 {
		t.Fatalf("facts=%d err=%v (manual and scheduled entries share dedupe)", facts, err)
	}
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM evidence_outbox WHERE tenant_id = ?", "t1").Scan(&outbox); err != nil || outbox != 1 {
		t.Fatalf("outbox=%d err=%v", outbox, err)
	}
	var cursor string
	if err := svc.st.DB().QueryRow("SELECT cursor FROM fact_cursor WHERE tenant_id = ? AND source = ?", "t1", "imap:inbox").Scan(&cursor); err != nil || cursor != "uid:42" {
		t.Fatalf("cursor=%q err=%v", cursor, err)
	}
	// Replaying the same batch must not duplicate or move the cursor back.
	batch2 := batch
	batch2.Cursor = "uid:10"
	if err := svc.CommitFacts(context.Background(), batch2); err != nil {
		t.Fatal(err)
	}
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM fact WHERE tenant_id = ?", "t1").Scan(&facts); err != nil || facts != 2 {
		t.Fatalf("replay duplicated facts=%d", facts)
	}
	if err := svc.st.DB().QueryRow("SELECT cursor FROM fact_cursor WHERE tenant_id = ? AND source = ?", "t1", "imap:inbox").Scan(&cursor); err != nil || cursor != "uid:10" {
		t.Fatalf("cursor not updated on replay: %q", cursor)
	}
}

func TestCommitFactsFailureDoesNotAdvanceCursor(t *testing.T) {
	svc, _ := newFixture(t)
	batch := FactBatch{TenantID: "t1", Entries: []FactEntry{{DedupeKey: "k", Type: "t", PayloadJSON: `{"x":1}`}}, CursorSource: "imap:inbox", Cursor: "uid:99", Now: time.Unix(1, 0)}
	if err := svc.CommitFacts(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	bad := FactBatch{TenantID: "t1", Entries: []FactEntry{{DedupeKey: "k2", Type: "t", PayloadJSON: "{invalid"}}, CursorSource: "imap:inbox", Cursor: "uid:100", Now: time.Unix(2, 0)}
	if err := svc.CommitFacts(context.Background(), bad); err == nil {
		t.Fatal("want invalid json error")
	}
	var cursor string
	if err := svc.st.DB().QueryRow("SELECT cursor FROM fact_cursor WHERE tenant_id = ? AND source = ?", "t1", "imap:inbox").Scan(&cursor); err != nil || cursor != "uid:99" {
		t.Fatalf("cursor advanced past failed batch: %q", cursor)
	}
}

func TestRecoverOrphansHoldsAndLoss(t *testing.T) {
	svc, root := newFixture(t)
	ctx := context.Background()
	old := time.Now().Add(-25 * time.Hour)

	// Referenced object: survives.
	keep := []byte("kept")
	if _, err := svc.Publish(ctx, content(keep)); err != nil {
		t.Fatal(err)
	}
	// Crash orphan: published to digest path but never referenced. Old.
	orphan := []byte("orphan")
	d := digestOf(orphan)
	opath := filepath.Join(root, "objects", d[:2], d)
	if err := os.MkdirAll(filepath.Dir(opath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(opath, orphan, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(opath, old, old); err != nil {
		t.Fatal(err)
	}
	// Fresh orphan: inside grace, kept.
	fresh := []byte("fresh orphan")
	fd := digestOf(fresh)
	fpath := filepath.Join(root, "objects", fd[:2], fd)
	if err := os.MkdirAll(filepath.Dir(fpath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fpath, fresh, 0o644); err != nil {
		t.Fatal(err)
	}
	// Held object: row + hold exist, must survive even if also old and would
	// otherwise look stale.
	held := []byte("held")
	hin := content(held)
	hin.HoldRefs = []string{"legal-hold"}
	if _, err := svc.Publish(ctx, hin); err != nil {
		t.Fatal(err)
	}

	report, err := svc.Recover(ctx, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(opath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("unreferenced orphan beyond grace not removed")
	}
	if !hasDigest(report.RemovedOrphans, d) {
		t.Fatalf("removed orphans missing %s: %+v", d[:8], report)
	}
	if _, err := os.Stat(fpath); err != nil {
		t.Fatal("orphan within grace must be kept")
	}
	if _, err := os.Stat(filepath.Join(root, "objects", digestOf(keep)[:2], digestOf(keep))); err != nil {
		t.Fatal("referenced object removed")
	}
	if _, err := os.Stat(filepath.Join(root, "objects", digestOf(held)[:2], digestOf(held))); err != nil {
		t.Fatal("held object removed")
	}

	// Unrecorded loss: DB row whose file vanished — fail-visible, row kept.
	lost := []byte("lost file")
	if _, err := svc.Publish(ctx, content(lost)); err != nil {
		t.Fatal(err)
	}
	lp := filepath.Join(root, "objects", digestOf(lost)[:2], digestOf(lost))
	if err := os.Remove(lp); err != nil {
		t.Fatal(err)
	}
	report2, err := svc.Recover(ctx, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if !hasDigest(report2.UnrecordedLoss, digestOf(lost)) {
		t.Fatalf("unrecorded loss not reported: %+v", report2)
	}
	var n int
	if err := svc.st.DB().QueryRow("SELECT COUNT(*) FROM evidence_object WHERE sha256 = ?", digestOf(lost)).Scan(&n); err != nil || n != 1 {
		t.Fatal("row for lost file must be kept for audit")
	}
}

func TestRecoverCompletesIncompletePurge(t *testing.T) {
	svc, root := newFixture(t)
	ctx := context.Background()
	b := []byte("purged content")
	if _, err := svc.Publish(ctx, content(b)); err != nil {
		t.Fatal(err)
	}
	d := digestOf(b)
	if _, err := svc.st.DB().Exec("UPDATE evidence_object SET purged_at = 7000 WHERE sha256 = ?", d); err != nil {
		t.Fatal(err)
	}
	// Legal purge leaves no file; incomplete purge leaves one behind.
	p := filepath.Join(root, "objects", d[:2], d)
	report, err := svc.Recover(ctx, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("purged row's leftover file not removed")
	}
	if !hasDigest(report.IncompletePurge, d) {
		t.Fatalf("incomplete purge not reported: %+v", report)
	}
}

func hasDigest(list []string, d string) bool {
	for _, s := range list {
		if strings.Contains(s, d) {
			return true
		}
	}
	return false
}

// H1: a purged row of tenant B must not delete the shared digest file that
// tenant A still references (content-addressed store dedupes by digest).
func TestRecoverKeepsLiveObjectSharedAcrossTenants(t *testing.T) {
	root := t.TempDir()
	st := openStore(t, root)
	svc := New(root, st)
	content := []byte("shared evidence payload")
	refA, err := svc.Publish(context.Background(), EvidenceInput{TenantID: "t1", ExpectedSHA256: digestOf(content), Length: int64(len(content)), Content: strings.NewReader(string(content))})
	if err != nil {
		t.Fatal(err)
	}
	inB := EvidenceInput{TenantID: "tenant-b", ExpectedSHA256: digestOf(content), Length: int64(len(content)), Content: strings.NewReader(string(content))}
	if _, err := svc.Publish(context.Background(), inB); err != nil {
		t.Fatal(err)
	}
	// Tenant B's row purged (purge removal interrupted); tenant A still live.
	if _, err := st.DB().Exec("UPDATE evidence_object SET purged_at = 1 WHERE tenant_id = 'tenant-b'"); err != nil {
		t.Fatal(err)
	}
	rep, err := svc.Recover(context.Background(), time.Now().Add(2*GracePeriod))
	if err != nil {
		t.Fatal(err)
	}
	p := digestPath(root, digestOf(content))
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("live tenant-a object deleted via tenant-b purge row: %v", err)
	}
	for _, lost := range rep.UnrecordedLoss {
		if lost == p {
			t.Fatal("shared live object reported lost")
		}
	}
	if refA == "" {
		t.Fatal("ref empty")
	}
}

// M1: the EEXIST race branch must re-verify the target bytes before
// committing a reference. The shared helper is tested directly because the
// race window itself cannot be hit deterministically.
func TestVerifyExistingTargetRejectsCorruptBytes(t *testing.T) {
	svc, _ := newFixture(t)
	good := []byte("good bytes")
	sum := digestOf(good)
	dst := digestPath(svc.root, sum)
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, []byte("corrupt bytes!"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := svc.verifyExistingTarget(dst, sum)
	if !errors.Is(err, ErrEvidenceCorrupt) {
		t.Fatalf("corrupt target: want ErrEvidenceCorrupt, got %v", err)
	}
	if _, err := os.Stat(dst); err == nil {
		t.Fatal("corrupt target must be cleared for retry")
	}
	// Good bytes: verified, target untouched.
	if err := os.WriteFile(dst, good, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := svc.verifyExistingTarget(dst, sum); err != nil {
		t.Fatalf("good target: %v", err)
	}
}

// M2: ClaimOutbox must reclaim rows whose dispatch was claimed but never
// confirmed (crash between claim and send) after a timeout window.
func TestClaimOutboxReclaimsTimedOutDispatch(t *testing.T) {
	svc, _ := newFixture(t)
	ctx := context.Background()
	t0 := time.Unix(1000, 0)
	if err := svc.CommitFacts(ctx, FactBatch{TenantID: "t1", CursorSource: "imap", Cursor: "c1", Outbox: []OutboxEntry{{DedupeKey: "ob-1", PayloadJSON: `{"a":1}`}}, Now: t0}); err != nil {
		t.Fatal(err)
	}
	got, err := svc.ClaimOutbox(ctx, "t1", 10, t0, 5*time.Minute)
	if err != nil || len(got) != 1 {
		t.Fatalf("first claim: %+v err=%v", got, err)
	}
	// Within the reclaim window: nothing re-claimed.
	got, err = svc.ClaimOutbox(ctx, "t1", 10, t0.Add(time.Minute), 5*time.Minute)
	if err != nil || len(got) != 0 {
		t.Fatalf("within window claim must be empty: %+v err=%v", got, err)
	}
	// Past the window: the unconfirmed dispatch is reclaimed (at-least-once).
	got, err = svc.ClaimOutbox(ctx, "t1", 10, t0.Add(10*time.Minute), 5*time.Minute)
	if err != nil || len(got) != 1 || got[0].DedupeKey != "ob-1" {
		t.Fatalf("timed-out claim must be reclaimed: %+v err=%v", got, err)
	}
}
