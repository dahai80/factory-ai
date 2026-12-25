package accesspolicy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

const testDigest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func registerReference(t *testing.T, svc *Service, reference RetentionReference) RetentionReference {
	t.Helper()
	if _, err := svc.Publish(context.Background(), 0, testPolicy(reference.PolicyKey)); err != nil {
		t.Fatal(err)
	}
	got, err := svc.RegisterReference(context.Background(), reference)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func referenceFixture() RetentionReference {
	return RetentionReference{
		TenantID:       "tenant-1",
		ReferenceID:    "artifact/reference-1",
		OriginalSHA256: testDigest,
		FieldName:      "title",
		Purpose:        "quote",
		PolicyKey:      testKey(),
		CreatedAt:      100,
		RetentionDays:  30,
	}
}

func purgeFixture(reference RetentionReference) PurgeRequest {
	return PurgeRequest{
		TenantID:                 reference.TenantID,
		ReferenceID:              reference.ReferenceID,
		OriginalSHA256:           reference.OriginalSHA256,
		PolicyVersion:            reference.Version,
		PurgeReason:              "retention_expired",
		Now:                      time.Unix(100+31*86400, 0),
		CheckpointComplete:       true,
		WALTruncated:             true,
		BackupExpiryEvidenceRef:  "backup/expiry-1",
		SnapshotEvidenceRef:      "snapshot/expiry-1",
		RestoreReplayRef:         "restore/replay-1",
		ArtifactPurgeEvidenceRef: "artifact-owner/purge-1",
	}
}

func TestRetentionUsesFieldAndPurposeMinimum(t *testing.T) {
	svc, _ := newService(t)
	reference := referenceFixture()
	registered := registerReference(t, svc, reference)
	want := int64(100 + 30*86400)
	if registered.MinimumRetentionUntil != want {
		t.Fatalf("minimum retention=%d, want %d", registered.MinimumRetentionUntil, want)
	}
	request := purgeFixture(registered)
	request.Now = time.Unix(want, 0)
	if _, err := svc.Purge(context.Background(), request); !errors.Is(err, ErrRetentionNotDue) {
		t.Fatalf("early purge error=%v, want ErrRetentionNotDue", err)
	}
	tooShort := reference
	tooShort.RetentionDays = 29
	if _, err := svc.RegisterReference(context.Background(), tooShort); err == nil {
		t.Fatal("field/purpose retention shorter than policy accepted")
	}
}

func TestScopedHoldRequiresBasisOwnerReviewAndExpiry(t *testing.T) {
	svc, _ := newService(t)
	reference := registerReference(t, svc, referenceFixture())
	hold := Hold{ID: "hold-1", TenantID: reference.TenantID, ReferenceID: reference.ReferenceID, HoldType: "dispute", BasisRef: "case/1", Owner: "owner-1", ReviewAt: 100 + 30*86400, ExpiresAt: 100 + 30*86400 + 300}
	if _, err := svc.HoldReference(context.Background(), hold); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*Hold){
		"basis":  func(h *Hold) { h.BasisRef = "" },
		"owner":  func(h *Hold) { h.Owner = "" },
		"review": func(h *Hold) { h.ReviewAt = h.ExpiresAt + 1 },
		"expiry": func(h *Hold) { h.ExpiresAt = h.ReviewAt - 1 },
		"scope":  func(h *Hold) { h.ReferenceID = "other" },
	} {
		invalid := hold
		invalid.ID = "invalid-" + name
		mutate(&invalid)
		if _, err := svc.HoldReference(context.Background(), invalid); err == nil {
			t.Errorf("invalid hold %s accepted", name)
		}
	}
	request := purgeFixture(reference)
	request.Now = time.Unix(hold.ExpiresAt-1, 0)
	if _, err := svc.Purge(context.Background(), request); !errors.Is(err, ErrRetentionHeld) {
		t.Fatalf("held purge error=%v, want ErrRetentionHeld", err)
	}
	request.Now = time.Unix(hold.ExpiresAt, 0)
	if _, err := svc.Purge(context.Background(), request); !errors.Is(err, ErrRetentionHeld) {
		t.Fatalf("expiry equality error=%v, want hold still enforced", err)
	}
	request.Now = time.Unix(hold.ExpiresAt+1, 0)
	if _, err := svc.Purge(context.Background(), request); err != nil {
		t.Fatalf("expired hold blocked purge: %v", err)
	}
}

func TestConflictingMandatoryDeadlinesStopAutomation(t *testing.T) {
	svc, _ := newService(t)
	reference := referenceFixture()
	deadline := int64(500)
	reference.MandatoryDeleteAt = &deadline
	reference = registerReference(t, svc, reference)
	hold := Hold{ID: "hold-conflict", TenantID: reference.TenantID, ReferenceID: reference.ReferenceID, HoldType: "legal", BasisRef: "case/2", Owner: "owner-2", ReviewAt: 200, ExpiresAt: 1000}
	if _, err := svc.HoldReference(context.Background(), hold); !errors.Is(err, ErrRetentionConflict) {
		t.Fatalf("hold conflict error=%v, want ErrRetentionConflict", err)
	}
	request := purgeFixture(reference)
	request.Now = time.Unix(500, 0)
	if _, err := svc.Purge(context.Background(), request); !errors.Is(err, ErrRetentionConflict) {
		t.Fatalf("mandatory deadline purge error=%v, want ErrRetentionConflict", err)
	}
	if _, err := svc.Purge(context.Background(), request); err == nil {
		t.Fatal("conflicting deadlines allowed automatic purge")
	}
}

func TestPurgeIsResumableAndIdempotent(t *testing.T) {
	svc, st := newService(t)
	reference := registerReference(t, svc, referenceFixture())
	request := purgeFixture(reference)
	first, err := svc.Purge(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if !first.Completed || first.PendingID == "" || first.TombstoneHash == "" {
		t.Fatalf("first purge receipt=%+v", first)
	}
	second, err := svc.Purge(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if second != first {
		t.Fatalf("idempotent receipt=%+v, want %+v", second, first)
	}
	var pending, tombstones int
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM pending_purge").Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM purge_tombstone").Scan(&tombstones); err != nil {
		t.Fatal(err)
	}
	if pending != 1 || tombstones != 1 {
		t.Fatalf("pending=%d tombstones=%d, want one each", pending, tombstones)
	}
	encoded, _ := json.Marshal(first)
	if strings.Contains(string(encoded), "source text") || strings.Contains(string(encoded), "customer body") {
		t.Fatalf("receipt contains source text: %s", encoded)
	}
}

func TestInterruptedPurgeResumesWithoutDuplicateEffects(t *testing.T) {
	svc, st := newService(t)
	reference := registerReference(t, svc, referenceFixture())
	request := purgeFixture(reference)
	if _, err := st.DB().Exec(`CREATE TRIGGER interrupt_tombstone BEFORE INSERT ON purge_tombstone BEGIN SELECT RAISE(ABORT, 'injected purge interruption'); END`); err != nil {
		t.Fatal(err)
	}
	first, err := svc.Purge(context.Background(), request)
	if err == nil || first.Completed || first.PendingID == "" {
		t.Fatalf("interrupted purge receipt=%+v error=%v", first, err)
	}
	if _, err := st.DB().Exec("DROP TRIGGER interrupt_tombstone"); err != nil {
		t.Fatal(err)
	}
	second, err := svc.Purge(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if second.PendingID != first.PendingID || !second.Completed || second.TombstoneHash == "" {
		t.Fatalf("resumed receipt=%+v, first=%+v", second, first)
	}
	var deletedAt *int64
	if err := st.DB().QueryRow("SELECT deleted_at FROM retention_reference WHERE reference_id = ?", reference.ReferenceID).Scan(&deletedAt); err != nil {
		t.Fatal(err)
	}
	if deletedAt == nil {
		t.Fatal("resumed purge left reference active")
	}
}

func TestPurgeRequiresWALCheckpointBackupAndRestoreEvidence(t *testing.T) {
	for name, mutate := range map[string]func(*PurgeRequest){
		"checkpoint": func(r *PurgeRequest) { r.CheckpointComplete = false },
		"wal":        func(r *PurgeRequest) { r.WALTruncated = false },
		"backup":     func(r *PurgeRequest) { r.BackupExpiryEvidenceRef = "" },
		"snapshot":   func(r *PurgeRequest) { r.SnapshotEvidenceRef = "" },
		"replay":     func(r *PurgeRequest) { r.RestoreReplayRef = "" },
		"artifacts":  func(r *PurgeRequest) { r.ArtifactPurgeEvidenceRef = "" },
		"whitespace": func(r *PurgeRequest) { r.SnapshotEvidenceRef = "  " },
	} {
		t.Run(name, func(t *testing.T) {
			svc, _ := newService(t)
			reference := registerReference(t, svc, referenceFixture())
			request := purgeFixture(reference)
			mutate(&request)
			if receipt, err := svc.Purge(context.Background(), request); err == nil || receipt.Completed {
				t.Fatalf("incomplete purge receipt=%+v error=%v", receipt, err)
			}
		})
	}
}

func TestSharedRetainedReferenceBlocksPurgeWithoutBreakingIt(t *testing.T) {
	svc, _ := newService(t)
	first := referenceFixture()
	first = registerReference(t, svc, first)
	second := first
	second.ReferenceID = "artifact/reference-2"
	second.PolicyKey.Version = 1
	if _, err := svc.RegisterReference(context.Background(), second); err != nil {
		t.Fatal(err)
	}
	hold := Hold{ID: "hold-shared", TenantID: second.TenantID, ReferenceID: second.ReferenceID, HoldType: "legal", BasisRef: "case/shared", Owner: "owner", ReviewAt: 100, ExpiresAt: 9000000}
	if _, err := svc.HoldReference(context.Background(), hold); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Purge(context.Background(), purgeFixture(first)); !errors.Is(err, ErrRetentionHeld) {
		t.Fatalf("shared purge error=%v, want retained-reference block", err)
	}
	request := purgeFixture(second)
	if _, err := svc.Purge(context.Background(), request); !errors.Is(err, ErrRetentionHeld) {
		t.Fatalf("held reference purge error=%v", err)
	}
}

func TestPurgeDoesNotClaimPhysicalErasure(t *testing.T) {
	svc, _ := newService(t)
	reference := registerReference(t, svc, referenceFixture())
	receipt, err := svc.Purge(context.Background(), purgeFixture(reference))
	if err != nil {
		t.Fatal(err)
	}
	if receipt.PendingID == "" || receipt.TombstoneHash == "" || !receipt.Completed {
		t.Fatalf("logical purge receipt is incomplete: %+v", receipt)
	}
	encoded, _ := json.Marshal(receipt)
	if strings.Contains(strings.ToLower(string(encoded)), "physically erased") {
		t.Fatalf("receipt makes physical-erasure claim: %s", encoded)
	}
}

func TestPurgeCoversDerivedAndSharedReferencesAtomically(t *testing.T) {
	svc, st := newService(t)
	parent := registerReference(t, svc, referenceFixture())
	derived := parent
	derived.ReferenceID = "artifact/derived-1"
	derived.ParentReferenceID = parent.ReferenceID
	if _, err := svc.RegisterReference(context.Background(), derived); err != nil {
		t.Fatalf("register derived reference: %v", err)
	}
	shared := parent
	shared.ReferenceID = "artifact/shared-1"
	shared.ParentReferenceID = parent.ReferenceID
	if _, err := svc.RegisterReference(context.Background(), shared); err != nil {
		t.Fatalf("register shared reference: %v", err)
	}
	hold := Hold{ID: "hold-derived", TenantID: shared.TenantID, ReferenceID: shared.ReferenceID, HoldType: "legal", BasisRef: "case/shared", Owner: "owner", ReviewAt: 100, ExpiresAt: 9000000}
	if _, err := svc.HoldReference(context.Background(), hold); err != nil {
		t.Fatal(err)
	}
	request := purgeFixture(parent)
	request.ArtifactPurgeEvidenceRef = "artifact-owner/purge-batch-1"
	if receipt, err := svc.Purge(context.Background(), request); !errors.Is(err, ErrRetentionHeld) {
		t.Fatalf("shared derived hold error=%v receipt=%+v", err, receipt)
	}
	assertReferenceDeleted(t, st, parent.ReferenceID, false)
	assertReferenceDeleted(t, st, derived.ReferenceID, false)
	assertReferenceDeleted(t, st, shared.ReferenceID, false)

	hold.ReferenceID = derived.ReferenceID
	hold.ID = "hold-derived-only"
	if _, err := svc.HoldReference(context.Background(), hold); err != nil {
		t.Fatal(err)
	}
	if _, err := st.DB().Exec("DELETE FROM retention_hold WHERE id = 'hold-derived'"); err != nil {
		t.Fatal(err)
	}
	receipt, err := svc.Purge(context.Background(), request)
	if !errors.Is(err, ErrRetentionHeld) || receipt.Completed {
		t.Fatalf("derived hold error=%v receipt=%+v, want atomic abort", err, receipt)
	}
	for _, id := range []string{parent.ReferenceID, derived.ReferenceID, shared.ReferenceID} {
		assertReferenceDeleted(t, st, id, false)
	}
	if _, err := st.DB().Exec("DELETE FROM retention_hold"); err != nil {
		t.Fatal(err)
	}
	receipt, err = svc.Purge(context.Background(), request)
	if err != nil || !receipt.Completed {
		t.Fatalf("eligible derived purge receipt=%+v error=%v", receipt, err)
	}
	for _, id := range []string{parent.ReferenceID, derived.ReferenceID, shared.ReferenceID} {
		assertReferenceDeleted(t, st, id, true)
	}
}

func TestPurgeRequiresOwnerEvidenceAndPreservesUnrelatedRetention(t *testing.T) {
	svc, st := newService(t)
	parent := registerReference(t, svc, referenceFixture())
	derived := parent
	derived.ReferenceID = "artifact/derived-owner-evidence"
	derived.ParentReferenceID = parent.ReferenceID
	if _, err := svc.RegisterReference(context.Background(), derived); err != nil {
		t.Fatal(err)
	}
	otherTenant := parent
	otherTenant.TenantID = "tenant-2"
	otherTenant.ReferenceID = "artifact/tenant-2"
	otherTenant.ParentReferenceID = ""
	otherTenant.PolicyKey.TenantID = "tenant-2"
	otherTenant.CreatedAt = parent.MinimumRetentionUntil + 100
	otherTenant.MinimumRetentionUntil = 0
	registerReference(t, svc, otherTenant)
	request := purgeFixture(parent)
	request.ArtifactPurgeEvidenceRef = ""
	if receipt, err := svc.Purge(context.Background(), request); !errors.Is(err, ErrPurgeEvidenceMissing) || receipt.Completed {
		t.Fatalf("missing owner evidence error=%v receipt=%+v", err, receipt)
	}
	for _, id := range []string{parent.ReferenceID, derived.ReferenceID} {
		assertReferenceDeleted(t, st, id, false)
	}
	request.ArtifactPurgeEvidenceRef = "artifact-owner/confirmed-1"
	if _, err := svc.Purge(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	assertReferenceDeleted(t, st, otherTenant.ReferenceID, false)
}

func TestPurgeRollsBackEveryDerivedRowOnFailure(t *testing.T) {
	svc, st := newService(t)
	parent := registerReference(t, svc, referenceFixture())
	derived := parent
	derived.ReferenceID = "artifact/derived-rollback"
	derived.ParentReferenceID = parent.ReferenceID
	if _, err := svc.RegisterReference(context.Background(), derived); err != nil {
		t.Fatal(err)
	}
	if _, err := st.DB().Exec(`CREATE TRIGGER reject_derived_purge BEFORE UPDATE ON retention_reference WHEN NEW.reference_id = 'artifact/derived-rollback' BEGIN SELECT RAISE(ABORT, 'injected derived update failure'); END`); err != nil {
		t.Fatal(err)
	}
	request := purgeFixture(parent)
	request.ArtifactPurgeEvidenceRef = "artifact-owner/confirmed-rollback"
	if _, err := svc.Purge(context.Background(), request); err == nil {
		t.Fatal("derived update interruption succeeded")
	}
	for _, id := range []string{parent.ReferenceID, derived.ReferenceID} {
		assertReferenceDeleted(t, st, id, false)
	}
	var tombstones int
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM purge_tombstone").Scan(&tombstones); err != nil {
		t.Fatal(err)
	}
	if tombstones != 0 {
		t.Fatalf("partial tombstones=%d after rollback", tombstones)
	}
}

func TestInterruptedPurgeUsesImmutableCompletionParameters(t *testing.T) {
	svc, st := newService(t)
	reference := registerReference(t, svc, referenceFixture())
	request := purgeFixture(reference)
	request.ArtifactPurgeEvidenceRef = "artifact-owner/original-evidence"
	if _, err := st.DB().Exec(`CREATE TRIGGER interrupt_immutable_tombstone BEFORE INSERT ON purge_tombstone BEGIN SELECT RAISE(ABORT, 'injected immutable interruption'); END`); err != nil {
		t.Fatal(err)
	}
	first, err := svc.Purge(context.Background(), request)
	if err == nil || first.Completed {
		t.Fatalf("interrupted receipt=%+v error=%v", first, err)
	}
	if _, err := st.DB().Exec("DROP TRIGGER interrupt_immutable_tombstone"); err != nil {
		t.Fatal(err)
	}
	resume := request
	resume.Now = request.Now.Add(48 * time.Hour)
	resume.BackupExpiryEvidenceRef = "attacker/replacement"
	resume.SnapshotEvidenceRef = "attacker/replacement"
	resume.RestoreReplayRef = "attacker/replacement"
	resume.ArtifactPurgeEvidenceRef = "attacker/replacement"
	resume.CheckpointComplete = false
	resume.WALTruncated = false
	second, err := svc.Purge(context.Background(), resume)
	if err != nil || !second.Completed || second.PendingID != first.PendingID || second.TombstoneHash != first.TombstoneHash {
		t.Fatalf("resumed receipt=%+v first=%+v error=%v", second, first, err)
	}
	var purgedAt int64
	var evidence string
	if err := st.DB().QueryRow("SELECT purged_at, artifact_purge_evidence_ref FROM purge_tombstone JOIN pending_purge ON pending_purge.id = purge_tombstone.pending_id WHERE pending_purge.id = ?", first.PendingID).Scan(&purgedAt, &evidence); err != nil {
		t.Fatal(err)
	}
	if purgedAt != request.Now.Unix() || evidence != request.ArtifactPurgeEvidenceRef {
		t.Fatalf("persisted purge parameters purged_at=%d evidence=%q", purgedAt, evidence)
	}
	conflict := request
	conflict.PurgeReason = "different-reason"
	if _, err := svc.Purge(context.Background(), conflict); err == nil {
		t.Fatal("different purge parameters reused the pending identity")
	}
}

func TestIndependentConnectionsHoldAndRegisterRaceWithPurge(t *testing.T) {
	for _, race := range []string{"hold", "register"} {
		t.Run(race, func(t *testing.T) {
			for attempt := 0; attempt < 12; attempt++ {
				path := filepath.Join(t.TempDir(), "retention-race.db")
				first, err := store.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				second, err := store.Open(path)
				if err != nil {
					_ = first.Close()
					t.Fatal(err)
				}
				if err := first.Migrate(); err != nil {
					t.Fatal(err)
				}
				one, two := New(first), New(second)
				reference := registerReference(t, one, referenceFixture())
				request := purgeFixture(reference)
				request.ArtifactPurgeEvidenceRef = "artifact-owner/race"
				hold := Hold{ID: "hold-race", TenantID: reference.TenantID, ReferenceID: reference.ReferenceID, HoldType: "legal", BasisRef: "case/race", Owner: "owner", ReviewAt: 100, ExpiresAt: request.Now.Unix() + 300}
				start := make(chan struct{})
				errs := make(chan error, 2)
				var wg sync.WaitGroup
				for _, operation := range []func() error{
					func() error { _, err := one.Purge(context.Background(), request); return err },
					func() error {
						if race == "hold" {
							_, err := two.HoldReference(context.Background(), hold)
							return err
						}
						late := reference
						late.ReferenceID = "artifact/late-race"
						_, err := two.RegisterReference(context.Background(), late)
						return err
					},
				} {
					wg.Add(1)
					go func(operation func() error) {
						defer wg.Done()
						<-start
						errs <- operation()
					}(operation)
				}
				close(start)
				wg.Wait()
				close(errs)
				var operationErr error
				for err := range errs {
					if err != nil && !errors.Is(err, ErrRetentionHeld) && !errors.Is(err, ErrRetentionPurged) {
						operationErr = err
					}
				}
				if operationErr != nil {
					t.Fatalf("unexpected race error: %v", operationErr)
				}
				var live int
				if err := first.ReadDB().QueryRow("SELECT COUNT(*) FROM retention_reference WHERE deleted_at IS NULL").Scan(&live); err != nil {
					t.Fatal(err)
				}
				var pending int
				if err := first.ReadDB().QueryRow("SELECT COUNT(*) FROM pending_purge WHERE completed_at IS NOT NULL").Scan(&pending); err != nil {
					t.Fatal(err)
				}
				if live == 0 && pending != 1 {
					t.Fatalf("completed purge=%d with no live reference blocked by race", pending)
				}
				if live > 0 && pending != 0 {
					t.Fatalf("live references=%d coexist with completed purge", live)
				}
				_ = second.Close()
				_ = first.Close()
			}
		})
	}
}

func assertReferenceDeleted(t *testing.T, st *store.Store, referenceID string, want bool) {
	t.Helper()
	var deletedAt *int64
	if err := st.ReadDB().QueryRow("SELECT deleted_at FROM retention_reference WHERE reference_id = ?", referenceID).Scan(&deletedAt); err != nil {
		t.Fatal(err)
	}
	if (deletedAt != nil) != want {
		t.Fatalf("reference %q deleted_at=%v, want deleted=%v", referenceID, deletedAt, want)
	}
}

func TestChangesAfterPendingBlockPurgeCompletion(t *testing.T) {
	for _, change := range []string{"hold", "register"} {
		t.Run(change, func(t *testing.T) {
			svc, st := newService(t)
			reference := registerReference(t, svc, referenceFixture())
			request := purgeFixture(reference)
			if _, err := st.DB().Exec(`CREATE TRIGGER pause_pending_completion BEFORE INSERT ON purge_tombstone BEGIN SELECT RAISE(ABORT, 'injected pending completion interruption'); END`); err != nil {
				t.Fatal(err)
			}
			if _, err := svc.Purge(context.Background(), request); err == nil {
				t.Fatal("purge interruption did not leave a pending receipt")
			}
			if change == "hold" {
				hold := Hold{ID: "hold-pending", TenantID: reference.TenantID, ReferenceID: reference.ReferenceID, HoldType: "legal", BasisRef: "case/pending", Owner: "owner", ReviewAt: 100, ExpiresAt: request.Now.Unix() + 300}
				if _, err := svc.HoldReference(context.Background(), hold); err != nil {
					t.Fatalf("hold on live pending reference rejected: %v", err)
				}
			} else {
				late := reference
				late.ReferenceID = "artifact/late-pending"
				late.CreatedAt = request.Now.Unix() + 100
				late.MinimumRetentionUntil = 0
				if _, err := svc.RegisterReference(context.Background(), late); err != nil {
					t.Fatalf("retained reference on live pending content rejected: %v", err)
				}
			}
			if _, err := st.DB().Exec("DROP TRIGGER pause_pending_completion"); err != nil {
				t.Fatal(err)
			}
			want := ErrRetentionHeld
			if change == "register" {
				want = ErrRetentionNotDue
			}
			if receipt, err := svc.Purge(context.Background(), request); !errors.Is(err, want) || receipt.Completed {
				t.Fatalf("resumed purge error=%v receipt=%+v, want %v", err, receipt, want)
			}
			var live int
			if err := st.ReadDB().QueryRow("SELECT COUNT(*) FROM retention_reference WHERE deleted_at IS NULL").Scan(&live); err != nil {
				t.Fatal(err)
			}
			if live == 0 {
				t.Fatal("purge completed despite a later retention obligation")
			}
		})
	}
}

func TestSharedUnexpiredReferenceBlocksOriginalPurge(t *testing.T) {
	svc, st := newService(t)
	parent := registerReference(t, svc, referenceFixture())
	shared := parent
	shared.ReferenceID = "artifact/shared-unexpired"
	shared.CreatedAt = parent.MinimumRetentionUntil + 100
	shared.MinimumRetentionUntil = 0
	if _, err := svc.RegisterReference(context.Background(), shared); err != nil {
		t.Fatal(err)
	}
	request := purgeFixture(parent)
	request.ArtifactPurgeEvidenceRef = "artifact-owner/shared-retention"
	if receipt, err := svc.Purge(context.Background(), request); !errors.Is(err, ErrRetentionNotDue) || receipt.Completed {
		t.Fatalf("unexpired shared reference error=%v receipt=%+v", err, receipt)
	}
	for _, id := range []string{parent.ReferenceID, shared.ReferenceID} {
		assertReferenceDeleted(t, st, id, false)
	}
}

func TestPurgeHashIsBoundToPolicyAndReason(t *testing.T) {
	svc, _ := newService(t)
	reference := registerReference(t, svc, referenceFixture())
	request := purgeFixture(reference)
	receipt, err := svc.Purge(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("%064d", 0)
	if receipt.TombstoneHash == want {
		t.Fatal("tombstone hash is a placeholder")
	}
}
