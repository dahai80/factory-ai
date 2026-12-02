package lead

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/tree"
)

// policyBytes stands in for the req-policy.md bytes the caller hashes at
// service construction; every lead created by this Service must carry its
// sha256 as the policy snapshot.
var policyBytes = []byte("# req-policy fixture\nsources: email, upload\n")

func sha256hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// newTestService builds a Service over one temp directory holding the real
// store DB (migrated), an event log on the same handle, and a tree rooted
// inside the temp dir.
func newTestService(t *testing.T) (*Service, *store.Store, *events.Log, string) {
	t.Helper()
	root := t.TempDir()

	st, err := store.Open(filepath.Join(root, "factory-ai.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	if err := st.Migrate(); err != nil {
		t.Fatalf("migrate store: %v", err)
	}

	log := events.New(st.DB())
	tr := tree.New(filepath.Join(root, "artifacts"))
	return New(st, log, tr, policyBytes), st, log, filepath.Join(root, "artifacts")
}

func countLeads(t *testing.T, st *store.Store) int {
	t.Helper()
	var n int
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM leads").Scan(&n); err != nil {
		t.Fatalf("count leads: %v", err)
	}
	return n
}

func countEvents(t *testing.T, log *events.Log, leadID string) int {
	t.Helper()
	evs, err := log.Query("lead", leadID)
	if err != nil {
		t.Fatalf("query events for lead %s: %v", leadID, err)
	}
	return len(evs)
}

func countTreeFiles(t *testing.T, root string) int {
	t.Helper()
	n := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			n++
		}
		return nil
	})
	if os.IsNotExist(err) {
		return 0
	}
	if err != nil {
		t.Fatalf("walk tree root %s: %v", root, err)
	}
	return n
}

func TestCreateFirstIntake(t *testing.T) {
	svc, st, log, treeRoot := newTestService(t)

	raw := []byte("customer request body\n")
	atts := map[string][]byte{"spec.txt": []byte("attachment body")}

	row, created, err := svc.Create("email", "msg-1@host", "Build me a dashboard", raw, atts)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if !created {
		t.Fatal("first create: created = false, want true")
	}
	if row == nil {
		t.Fatal("first create: row = nil")
	}
	if !strings.HasPrefix(row.ID, "lead-") || len(row.ID) != len("lead-")+12 {
		t.Errorf("lead id = %q, want lead- plus 12 hex chars", row.ID)
	}
	if row.Source != "email" || row.ExternalRef != "msg-1@host" || row.Title != "Build me a dashboard" {
		t.Errorf("row identity = %s/%s/%q, want email/msg-1@host/Build me a dashboard", row.Source, row.ExternalRef, row.Title)
	}
	if row.Status != "intake" {
		t.Errorf("row status = %q, want intake", row.Status)
	}
	if row.RawHash != sha256hex(raw) {
		t.Errorf("raw_hash = %q, want sha256 of raw payload", row.RawHash)
	}
	if row.PolicySnapshot != sha256hex(policyBytes) {
		t.Errorf("policy_snapshot = %q, want sha256 of policy bytes", row.PolicySnapshot)
	}
	if row.CreatedAt == "" || row.UpdatedAt == "" {
		t.Errorf("created_at/updated_at = %q/%q, want non-empty RFC-3339 UTC", row.CreatedAt, row.UpdatedAt)
	}
	if row.CreatedAt != row.UpdatedAt {
		t.Errorf("created_at %q != updated_at %q on intake", row.CreatedAt, row.UpdatedAt)
	}

	// Tree: raw payload once under leads/<id>/raw/, attachment under
	// leads/<id>/attachments/.
	rawOnDisk, err := os.ReadFile(filepath.Join(treeRoot, "leads", row.ID, "raw", "raw-msg-1@host"))
	if err != nil {
		t.Fatalf("read raw artifact: %v", err)
	}
	if string(rawOnDisk) != string(raw) {
		t.Errorf("raw artifact content = %q, want %q", rawOnDisk, raw)
	}
	attOnDisk, err := os.ReadFile(filepath.Join(treeRoot, "leads", row.ID, "attachments", "spec.txt"))
	if err != nil {
		t.Fatalf("read attachment artifact: %v", err)
	}
	if string(attOnDisk) != "attachment body" {
		t.Errorf("attachment content = %q, want attachment body", attOnDisk)
	}

	// Exactly one lead.created event for this lead, in a chain that verifies.
	if n := countEvents(t, log, row.ID); n != 1 {
		t.Fatalf("events for lead %s = %d, want 1", row.ID, n)
	}
	evs, err := log.Query("lead", row.ID)
	if err != nil {
		t.Fatalf("query events: %v", err)
	}
	if evs[0].Type != "lead.created" {
		t.Errorf("event type = %q, want lead.created", evs[0].Type)
	}
	for _, fragment := range []string{
		`"source":"email"`,
		`"external_ref":"msg-1@host"`,
		`"title":"Build me a dashboard"`,
		`"raw_path":"leads/` + row.ID + `/raw/raw-msg-1@host"`,
		`"raw_sha256":"` + sha256hex(raw) + `"`,
		`"policy_snapshot":"` + sha256hex(policyBytes) + `"`,
		`"filename":"spec.txt"`,
		`"path":"leads/` + row.ID + `/attachments/spec.txt"`,
	} {
		if !strings.Contains(evs[0].PayloadJSON, fragment) {
			t.Errorf("event payload %q missing fragment %q", evs[0].PayloadJSON, fragment)
		}
	}
	if err := log.Verify(); err != nil {
		t.Fatalf("verify chain after create: %v", err)
	}
	if n := countLeads(t, st); n != 1 {
		t.Errorf("leads rows = %d, want 1", n)
	}
}

func TestCreateDuplicateIdempotent(t *testing.T) {
	svc, st, log, treeRoot := newTestService(t)

	first, created, err := svc.Create("upload", "hash-abc", "First title", []byte("first body"), nil)
	if err != nil {
		t.Fatalf("first create: %v", err)
	}
	if !created {
		t.Fatal("first create: created = false, want true")
	}

	// Same (source, external_ref), different everything else: must return the
	// existing row untouched — no second event, no tree write, no row update.
	dup, created, err := svc.Create("upload", "hash-abc", "Different title", []byte("different body"), map[string][]byte{"extra.txt": []byte("x")})
	if err != nil {
		t.Fatalf("duplicate create: %v", err)
	}
	if created {
		t.Error("duplicate create: created = true, want false")
	}
	if dup == nil {
		t.Fatal("duplicate create: row = nil")
	}
	if dup.ID != first.ID {
		t.Errorf("duplicate id = %q, want existing %q", dup.ID, first.ID)
	}
	if dup.Title != "First title" || dup.RawHash != sha256hex([]byte("first body")) {
		t.Errorf("existing row mutated: title=%q raw_hash=%q", dup.Title, dup.RawHash)
	}
	if n := countEvents(t, log, first.ID); n != 1 {
		t.Errorf("events for lead after dup = %d, want 1 (no second event)", n)
	}
	if n := countLeads(t, st); n != 1 {
		t.Errorf("leads rows after dup = %d, want 1", n)
	}
	if n := countTreeFiles(t, treeRoot); n != 1 {
		t.Errorf("tree files after dup = %d, want 1 (no second tree write)", n)
	}
	rawOnDisk, err := os.ReadFile(filepath.Join(treeRoot, "leads", first.ID, "raw", "raw-hash-abc"))
	if err != nil {
		t.Fatalf("read raw artifact after dup: %v", err)
	}
	if string(rawOnDisk) != "first body" {
		t.Errorf("raw artifact after dup = %q, want original content", rawOnDisk)
	}
	if err := log.Verify(); err != nil {
		t.Fatalf("verify chain after dup: %v", err)
	}
}

func TestCreateTraversalRejectedNothingWritten(t *testing.T) {
	svc, st, _, treeRoot := newTestService(t)

	// Traversal in external_ref must fail before any write: no row, no tree.
	if _, _, err := svc.Create("email", "../escape", "bad ref", []byte("body"), nil); err == nil {
		t.Fatal("create with traversal external_ref: err = nil, want error")
	}

	// Traversal in an attachment filename must fail the same way.
	if _, _, err := svc.Create("email", "ref-ok", "bad attachment", []byte("body"), map[string][]byte{"../att.txt": []byte("x")}); err == nil {
		t.Fatal("create with traversal attachment filename: err = nil, want error")
	}

	if n := countLeads(t, st); n != 0 {
		t.Errorf("leads rows after rejected creates = %d, want 0 (fail before insert)", n)
	}
	if n := countTreeFiles(t, treeRoot); n != 0 {
		t.Errorf("tree files after rejected creates = %d, want 0 (fail before write)", n)
	}
}

func TestCreateDistinctKeysSeparateLeads(t *testing.T) {
	svc, st, log, _ := newTestService(t)

	a, createdA, err := svc.Create("email", "msg-1", "A", []byte("a"), nil)
	if err != nil {
		t.Fatalf("create a: %v", err)
	}
	b, createdB, err := svc.Create("email", "msg-2", "B", []byte("b"), nil)
	if err != nil {
		t.Fatalf("create b: %v", err)
	}
	if !createdA || !createdB {
		t.Errorf("distinct keys created = %v/%v, want true/true", createdA, createdB)
	}
	if a.ID == b.ID {
		t.Errorf("distinct leads share id %q", a.ID)
	}
	if n := countLeads(t, st); n != 2 {
		t.Errorf("leads rows = %d, want 2", n)
	}
	if n := countEvents(t, log, a.ID) + countEvents(t, log, b.ID); n != 2 {
		t.Errorf("total lead events = %d, want 2", n)
	}
	if err := log.Verify(); err != nil {
		t.Fatalf("verify chain: %v", err)
	}
}

func TestLookupByRefs(t *testing.T) {
	svc, _, _, _ := newTestService(t)

	a, _, err := svc.Create("email", "<a@x>", "A", []byte("a"), nil)
	if err != nil {
		t.Fatalf("create a: %v", err)
	}
	b, _, err := svc.Create("email", "<b@x>", "B", []byte("b"), nil)
	if err != nil {
		t.Fatalf("create b: %v", err)
	}
	// Same external_ref under another source must never leak into the
	// email lookup (dedup is (source, external_ref)).
	if _, _, err := svc.Create("upload", "<c@x>", "Other source", []byte("c"), nil); err != nil {
		t.Fatalf("create upload lead: %v", err)
	}

	got, err := svc.LookupByRefs("email", []string{"<a@x>", "<b@x>", "<missing@x>"})
	if err != nil {
		t.Fatalf("lookup by refs: %v", err)
	}
	if got["<a@x>"] != a.ID || got["<b@x>"] != b.ID {
		t.Errorf("lookup = %v, want a=%s b=%s", got, a.ID, b.ID)
	}
	if _, ok := got["<missing@x>"]; ok {
		t.Errorf("missing ref must be absent from the result map")
	}

	got, err = svc.LookupByRefs("upload", []string{"<a@x>"})
	if err != nil {
		t.Fatalf("lookup wrong source: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("wrong-source lookup = %v, want empty", got)
	}

	got, err = svc.LookupByRefs("email", nil)
	if err != nil {
		t.Fatalf("lookup empty refs: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("empty refs lookup = %v, want empty", got)
	}
}

func TestListBySourceNewestFirstAndLimit(t *testing.T) {
	svc, _, _, _ := newTestService(t)

	for _, ref := range []string{"first", "second", "third"} {
		if _, _, err := svc.Create("upload", ref, ref, []byte(ref), nil); err != nil {
			t.Fatalf("create %s: %v", ref, err)
		}
	}
	if _, _, err := svc.Create("email", "<x@y>", "other source", []byte("z"), nil); err != nil {
		t.Fatalf("create email lead: %v", err)
	}

	got, err := svc.ListBySource("upload", 2)
	if err != nil {
		t.Fatalf("list by source: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("rows = %d, want 2 (limit applied)", len(got))
	}
	if got[0].ExternalRef != "third" || got[1].ExternalRef != "second" {
		t.Errorf("order = %s,%s, want newest first (third,second)", got[0].ExternalRef, got[1].ExternalRef)
	}
	if got[0].Status != "intake" {
		t.Errorf("status = %q, want intake", got[0].Status)
	}
	if got[0].CreatedAt == "" {
		t.Errorf("created_at = empty, want the received timestamp")
	}

	got, err = svc.ListBySource("upload", 0)
	if err != nil {
		t.Fatalf("list with default limit: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("rows with default limit = %d, want 3", len(got))
	}
	if got[0].ExternalRef != "third" {
		t.Errorf("default-limit order = %s first, want third", got[0].ExternalRef)
	}

	got, err = svc.ListBySource("nosuch", 10)
	if err != nil {
		t.Fatalf("list unknown source: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("unknown source rows = %v, want empty", got)
	}
}
