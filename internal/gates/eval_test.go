package gates

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/tree"
)

// sha256hex hashes data the same way the tree does, for approval bindings.
func sha256hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

const fixtureTS = "2026-11-27T00:00:00Z"

// fixture wires one real store + real tree + evaluator against a temp dir and
// seeds one lead + project pair. Row ids are sequential strings; every seed
// helper fails the test on error so assertions stay about gate outcomes.
type fixture struct {
	t         *testing.T
	st        *store.Store
	tr        *tree.Tree
	ev        *Evaluator
	leadID    string
	projectID string
	nextID    int
}

func testConfig() *config.PipelineConfig {
	return &config.PipelineConfig{
		Stages: []config.Stage{
			{ID: "S0", Role: "req", Gates: []string{"G0"}, Reviews: []string{"review-s0.md"}},
			{ID: "S1", Role: "req", Gates: []string{"G1", "G1b"}},
			{ID: "S2", Role: "prd", Gates: []string{"G2"}, Reviews: []string{"review-prd.md"}},
			{ID: "S5", Role: "req", Gates: []string{"G5a", "G5b"}},
		},
	}
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "ctrl.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	tr := tree.New(dir)
	f := &fixture{t: t, st: st, tr: tr, leadID: "lead-1", projectID: "proj-1"}
	f.seedLeadProject()
	// The fixture's artifacts root is the tree root itself: seeded artifact
	// rows carry tree-written rel_paths (leads/<id>/raw/<name>), so rel_path
	// resolution must start where writeArtifact actually lands files.
	f.ev = New(st, testConfig(), dir)
	return f
}

func (f *fixture) seedLeadProject() {
	f.t.Helper()
	_, err := f.st.DB().Exec(
		"INSERT INTO leads (id, source, external_ref, title, status, raw_hash, policy_snapshot_json, created_at, updated_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		f.leadID, "email", "ref-"+f.leadID, "Test lead", "intake", "rawhash", "policyhash", fixtureTS, fixtureTS)
	if err != nil {
		f.t.Fatalf("seed lead: %v", err)
	}
	_, err = f.st.DB().Exec(
		"INSERT INTO projects (id, lead_id, code, repo_url, status, created_at, archived_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, NULL)",
		f.projectID, f.leadID, "ai-0001", "", "active", fixtureTS)
	if err != nil {
		f.t.Fatalf("seed project: %v", err)
	}
}

// addProject seeds another lead + project pair and points the fixture's seed
// helpers at it, so tests can exercise cross-project scenarios.
func (f *fixture) addProject(leadID, projectID string) {
	f.t.Helper()
	f.leadID = leadID
	f.projectID = projectID
	f.seedLeadProject()
}

// writeArtifact writes a real file through the tree and inserts the matching
// artifacts row (correct hash), mirroring what a stage worker would do.
func (f *fixture) writeArtifact(stage, filename string, data []byte) (relPath, sha string) {
	f.t.Helper()
	rel, sha, size, err := f.tr.WriteLeadRaw(f.leadID, filename, data)
	if err != nil {
		f.t.Fatalf("write artifact %s: %v", filename, err)
	}
	f.nextID++
	_, err = f.st.DB().Exec(
		"INSERT INTO artifacts (id, project_id, stage, rel_path, sha256, size, media_type, classification, created_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		fmt.Sprintf("art-%d", f.nextID), f.projectID, stage, rel, sha, size, "text/markdown", "", fixtureTS)
	if err != nil {
		f.t.Fatalf("insert artifact row %s: %v", filename, err)
	}
	return rel, sha
}

// absArtifact resolves a tree-relative rel_path returned by writeArtifact to
// its absolute on-disk path so tests can tamper with the file.
func (f *fixture) absArtifact(relPath string) string {
	f.t.Helper()
	prefix := "leads/" + f.leadID + "/"
	if !strings.HasPrefix(relPath, prefix) {
		f.t.Fatalf("rel_path %q does not start with %q", relPath, prefix)
	}
	return filepath.Join(f.tr.LeadDir(f.leadID), strings.TrimPrefix(relPath, prefix))
}

func (f *fixture) seedReview(stage, artifact, verdict, reviewedHash string) {
	f.t.Helper()
	f.nextID++
	_, err := f.st.DB().Exec(
		"INSERT INTO review_results (id, project_id, stage, artifact, verdict, reviewer_model_family, reviewed_hash) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?)",
		fmt.Sprintf("rev-%d", f.nextID), f.projectID, stage, artifact, verdict, "glm", reviewedHash)
	if err != nil {
		f.t.Fatalf("seed review %s/%s: %v", stage, artifact, err)
	}
}

func (f *fixture) seedApproval(action, status, subjectHash string) {
	f.t.Helper()
	f.nextID++
	_, err := f.st.DB().Exec(
		"INSERT INTO approvals (id, subject_type, subject_hash, action, status, approver, requested_at, decided_at, channel_snapshot_json) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		fmt.Sprintf("apr-%d", f.nextID), "artifact", subjectHash, action, status, "operator", fixtureTS, fixtureTS, "")
	if err != nil {
		f.t.Fatalf("seed approval %s: %v", action, err)
	}
}

func (f *fixture) seedDelivery(packageHash string, accepted bool) {
	f.t.Helper()
	f.nextID++
	var acceptedAt any
	if accepted {
		acceptedAt = fixtureTS
	}
	_, err := f.st.DB().Exec(
		"INSERT INTO delivery (id, project_id, package_hash, channel, sent_at, receipt_json, accepted_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?)",
		fmt.Sprintf("del-%d", f.nextID), f.projectID, packageHash, "email", fixtureTS, "", acceptedAt)
	if err != nil {
		f.t.Fatalf("seed delivery: %v", err)
	}
}

func rowCounts(t *testing.T, st *store.Store) map[string]int {
	t.Helper()
	tables := []string{"leads", "projects", "stage_runs", "artifacts", "approvals", "review_results", "events", "costs", "delivery", "adapters_state"}
	out := map[string]int{}
	for _, tb := range tables {
		var n int
		if err := st.DB().QueryRow("SELECT COUNT(*) FROM " + tb).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", tb, err)
		}
		out[tb] = n
	}
	return out
}

func wantFail(t *testing.T, res GateResult, reasonParts ...string) {
	t.Helper()
	if res.Pass {
		t.Fatalf("want gate failure, got pass")
	}
	for _, part := range reasonParts {
		if !strings.Contains(res.Reason, part) {
			t.Fatalf("reason %q should contain %q", res.Reason, part)
		}
	}
}

func TestMatchName(t *testing.T) {
	cases := []struct {
		name string
		want string
		pass bool
	}{
		{"acceptance-pack.md", "acceptance-pack.md", true},
		{"acceptance-pack.md", "acceptance-pack", true},
		{"requirements-brief.md", "requirements-brief", true},
		{"requirements-brief", "requirements-brief", true},
		{"acceptance-pack-v2.md", "acceptance-pack", false},
		{"acceptance-pack", "acceptance-pack.md", false},
		{"other-doc.md", "requirements-brief", false},
		{"requirements-brief.txt", "requirements-brief", false},
		{"quote.md", "quote-*.md", false},
		{"quote-.md", "quote-*.md", false},
		{"quote-ref-1.md", "quote-*.md", true},
		{"quote-ref-1.md", "quote-*", true},
		{"a-b-c.md", "a-*-*-c.md", false},
		{"a-b-c.md", "a-b-c.md", true},
	}
	for _, tc := range cases {
		if got := matchName(tc.name, tc.want); got != tc.pass {
			t.Errorf("matchName(%q, %q) = %v, want %v", tc.name, tc.want, got, tc.pass)
		}
	}
}

func TestG0Pass(t *testing.T) {
	f := newFixture(t)
	rel, sha := f.writeArtifact("S0", "review-s0.md", []byte("screening ok"))
	f.seedReview("S0", "review-s0.md", "pass", sha)
	f.seedApproval("screen-accept", "approved", sha)

	res := f.ev.Check(f.projectID, "S0")
	if !res.Pass {
		t.Fatalf("want G0 pass, got fail: %s", res.Reason)
	}
	if res.Reason != "" {
		t.Fatalf("want empty reason on pass, got %q", res.Reason)
	}
	_ = rel
}

// TestReviewVerdictExtensionTolerant pins BP-13: a review row stored with a
// name form that differs from the declared one only by the .md suffix is
// visible to the gate (drill finding: "acceptance-pack.md" row invisible to
// a gate wanting "acceptance-pack" blocked the transition).
func TestReviewVerdictExtensionTolerant(t *testing.T) {
	f := newFixture(t)
	_, sha := f.writeArtifact("S0", "review-s0.md", []byte("screening ok"))
	// Row stored bare while the gate declares the .md name.
	f.seedReview("S0", "review-s0", "pass", sha)
	f.seedApproval("screen-accept", "approved", sha)
	if res := f.ev.Check(f.projectID, "S0"); !res.Pass {
		t.Fatalf("bare-named review row must satisfy the .md-declared gate, got: %s", res.Reason)
	}

	// Inverse: row stored with .md while the gate declares the bare name.
	f2 := newFixture(t)
	cfg := testConfig()
	cfg.Stages[0].Reviews = []string{"review-s0"}
	f2.ev = New(f2.st, cfg, f2.tr.Root())
	_, sha2 := f2.writeArtifact("S0", "review-s0.md", []byte("screening ok"))
	f2.seedReview("S0", "review-s0.md", "pass", sha2)
	f2.seedApproval("screen-accept", "approved", sha2)
	if res := f2.ev.Check(f2.projectID, "S0"); !res.Pass {
		t.Fatalf(".md-named review row must satisfy the bare-declared gate, got: %s", res.Reason)
	}
}

// TestReviewVerdictScopedToCurrentArtifact pins that a verdict judges one
// version of the artifact: a fail on an earlier version no longer blocks the
// gate once the redone artifact passes review, while a fail on the current
// version still blocks it.
func TestReviewVerdictScopedToCurrentArtifact(t *testing.T) {
	f := newFixture(t)
	rel, oldSHA := f.writeArtifact("S0", "review-s0.md", []byte("i have nothing to add"))
	f.seedReview("S0", "review-s0.md", "fail", oldSHA)
	// Stage redone: new content on disk, artifact row updated to match.
	if err := os.WriteFile(f.absArtifact(rel), []byte("grounded screening report"), 0o644); err != nil {
		t.Fatalf("rewrite artifact: %v", err)
	}
	newSHA, _, err := f.tr.HashFile(f.absArtifact(rel))
	if err != nil {
		t.Fatalf("hash rewritten artifact: %v", err)
	}
	if _, err := f.st.DB().Exec("UPDATE artifacts SET sha256 = ? WHERE rel_path = ?", newSHA, rel); err != nil {
		t.Fatalf("update artifact row: %v", err)
	}
	f.seedApproval("screen-accept", "approved", newSHA)
	wantFail(t, f.ev.Check(f.projectID, "S0"), "review verdict missing")

	f.seedReview("S0", "review-s0.md", "pass", newSHA)
	if res := f.ev.Check(f.projectID, "S0"); !res.Pass {
		t.Fatalf("a fail on a superseded version must not block the passing current version, got: %s", res.Reason)
	}

	f.seedReview("S0", "review-s0.md", "fail", newSHA)
	wantFail(t, f.ev.Check(f.projectID, "S0"), "review verdict", "want pass")
}

func TestG0MissingReviewArtifactFails(t *testing.T) {
	f := newFixture(t)
	// review verdict + approval exist, but no artifacts row and no file.
	f.seedReview("S0", "review-s0.md", "pass", "somehash")
	f.seedApproval("screen-accept", "approved", "")

	wantFail(t, f.ev.Check(f.projectID, "S0"), "artifact missing", "review-s0.md")
}

func TestG0TamperedDocHashFails(t *testing.T) {
	f := newFixture(t)
	rel, sha := f.writeArtifact("S0", "review-s0.md", []byte("original text"))
	f.seedReview("S0", "review-s0.md", "pass", sha)
	f.seedApproval("screen-accept", "approved", "")

	// Tamper with the doc after the artifact row was recorded.
	if err := os.WriteFile(f.absArtifact(rel), []byte("tampered text"), 0o644); err != nil {
		t.Fatalf("tamper file: %v", err)
	}

	wantFail(t, f.ev.Check(f.projectID, "S0"), "hash mismatch", "review-s0.md")
}

func TestG0MissingApprovalFails(t *testing.T) {
	f := newFixture(t)
	_, sha := f.writeArtifact("S0", "review-s0.md", []byte("screening ok"))
	f.seedReview("S0", "review-s0.md", "pass", sha)

	wantFail(t, f.ev.Check(f.projectID, "S0"), "no approved screen-accept approval")
}

func TestG0MissingReviewVerdictFails(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("S0", "review-s0.md", []byte("screening ok"))
	f.seedApproval("screen-accept", "approved", "")

	wantFail(t, f.ev.Check(f.projectID, "S0"), "review verdict missing", "review-s0.md")
}

func TestG0WrongHashBindingFails(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("S0", "review-s0.md", []byte("screening ok"))
	f.seedReview("S0", "review-s0.md", "pass", sha256hex([]byte("screening ok")))
	// Approved screen-accept bound to some other artifact hash (e.g. another
	// project's review-s0.md): must not satisfy this project's G0.
	f.seedApproval("screen-accept", "approved", "deadbeef")

	wantFail(t, f.ev.Check(f.projectID, "S0"), "G0", "screen-accept", "binding mismatch")
}

func TestG0EmptyBindingFails(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("S0", "review-s0.md", []byte("screening ok"))
	f.seedReview("S0", "review-s0.md", "pass", sha256hex([]byte("screening ok")))
	f.seedApproval("screen-accept", "approved", "")

	wantFail(t, f.ev.Check(f.projectID, "S0"), "G0", "screen-accept", "binding required")
}

func TestG1WrongHashBindingFails(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("S1", "quote-ref-1.md", []byte("quote body"))
	f.seedApproval("quote-approve", "approved", "deadbeef")

	wantFail(t, f.ev.Check(f.projectID, "S1"), "binding", "G1")
}

func TestG1Pass(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("S1", "quote-ref-1.md", []byte("quote body"))
	f.seedApproval("quote-approve", "approved", sha256hex([]byte("quote body")))
	f.seedApproval("award", "approved", sha256hex([]byte("quote body")))

	res := f.ev.Check(f.projectID, "S1")
	if !res.Pass {
		t.Fatalf("want S1 (G1+G1b) pass, got fail: %s", res.Reason)
	}
}

func TestG1EmptyBindingFails(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("S1", "quote-ref-1.md", []byte("quote body"))
	f.seedApproval("quote-approve", "approved", "")

	wantFail(t, f.ev.Check(f.projectID, "S1"), "binding required", "G1")
}

func TestG1bWrongHashBindingFails(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("S1", "quote-ref-1.md", []byte("quote body"))
	f.seedApproval("quote-approve", "approved", sha256hex([]byte("quote body")))
	// Approved award bound to a different (e.g. another project's) quote hash.
	f.seedApproval("award", "approved", "deadbeef")

	wantFail(t, f.ev.Check(f.projectID, "S1"), "G1b", "award", "binding mismatch")
}

func TestG1bEmptyBindingFails(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("S1", "quote-ref-1.md", []byte("quote body"))
	f.seedApproval("quote-approve", "approved", sha256hex([]byte("quote body")))
	f.seedApproval("award", "approved", "")

	wantFail(t, f.ev.Check(f.projectID, "S1"), "G1b", "award", "binding required")
}

func TestG2VerdictRejectFails(t *testing.T) {
	f := newFixture(t)
	_, sha := f.writeArtifact("S2", "review-prd.md", []byte("prd review"))
	f.seedReview("S2", "review-prd.md", "reject", sha)

	wantFail(t, f.ev.Check(f.projectID, "S2"), "reject", "want pass", "G2")
}

func TestS1MultiGateBothRequired(t *testing.T) {
	f := newFixture(t)
	f.writeArtifact("S1", "quote-ref-1.md", []byte("quote body"))
	f.seedApproval("quote-approve", "approved", sha256hex([]byte("quote body")))

	// G1 satisfied but G1b award approval missing: stage must not pass.
	wantFail(t, f.ev.Check(f.projectID, "S1"), "G1b", "award")

	f.seedApproval("award", "approved", sha256hex([]byte("quote body")))
	if res := f.ev.Check(f.projectID, "S1"); !res.Pass {
		t.Fatalf("want S1 pass after award approval, got fail: %s", res.Reason)
	}
}

func TestUnknownGateIDFailsClosed(t *testing.T) {
	f := newFixture(t)
	cfg := testConfig()
	cfg.Stages = append(cfg.Stages, config.Stage{ID: "SX", Role: "req", Gates: []string{"G9"}})
	f.ev = New(f.st, cfg, f.tr.Root())

	wantFail(t, f.ev.Check(f.projectID, "SX"), "unknown gate", "G9")
}

func TestUnknownStageFails(t *testing.T) {
	f := newFixture(t)

	wantFail(t, f.ev.Check(f.projectID, "SQ"), "not declared", "SQ")
}

func TestMissingProjectFails(t *testing.T) {
	f := newFixture(t)

	wantFail(t, f.ev.Check("proj-missing", "S0"), "not found", "proj-missing")
}

func TestG5aG5bDelivery(t *testing.T) {
	f := newFixture(t)
	_, sha := f.writeArtifact("S5", "delivery-package.md", []byte("package"))
	f.seedApproval("delivery-approve", "approved", "wronghash")

	// G5a binding mismatch blocks the stage.
	wantFail(t, f.ev.Check(f.projectID, "S5"), "G5a", "binding")

	f.seedApproval("delivery-approve", "approved", sha)
	// G5b: delivery row exists but acceptance not recorded.
	f.seedDelivery(sha, false)
	wantFail(t, f.ev.Check(f.projectID, "S5"), "G5b", "accepted_at")

	f.seedDelivery(sha, true)
	if res := f.ev.Check(f.projectID, "S5"); !res.Pass {
		t.Fatalf("want S5 (G5a+G5b) pass, got fail: %s", res.Reason)
	}
}

func TestCrossProjectApprovalLeakBlocked(t *testing.T) {
	f := newFixture(t)
	// Project 1: fully seeded, screen-accept bound to ITS review-s0.md hash.
	_, sha1 := f.writeArtifact("S0", "review-s0.md", []byte("s0 for project one"))
	f.seedReview("S0", "review-s0.md", "pass", sha1)
	f.seedApproval("screen-accept", "approved", sha1)
	if res := f.ev.Check(f.projectID, "S0"); !res.Pass {
		t.Fatalf("want project one G0 pass, got fail: %s", res.Reason)
	}

	// Project 2: own lead/artifact/verdict, but the only approved
	// screen-accept in the store belongs to project 1's artifact. Before the
	// hash binding this row satisfied project 2's G0 too (the leak); now it
	// must fail with a binding mismatch.
	f.addProject("lead-2", "proj-2")
	_, sha2 := f.writeArtifact("S0", "review-s0.md", []byte("s0 for project two"))
	f.seedReview("S0", "review-s0.md", "pass", sha2)
	wantFail(t, f.ev.Check(f.projectID, "S0"), "G0", "screen-accept", "binding mismatch")

	// An extra screen-accept bound to yet another wrong hash changes nothing.
	f.seedApproval("screen-accept", "approved", "deadbeef")
	wantFail(t, f.ev.Check(f.projectID, "S0"), "G0", "screen-accept", "binding mismatch")

	// Only a screen-accept bound to project 2's own review-s0.md hash passes.
	f.seedApproval("screen-accept", "approved", sha2)
	if res := f.ev.Check(f.projectID, "S0"); !res.Pass {
		t.Fatalf("want project two G0 pass with own binding, got fail: %s", res.Reason)
	}
}

func TestCrossProjectAwardLeakBlocked(t *testing.T) {
	f := newFixture(t)
	// Project 1: S1 fully seeded, award bound to ITS quote hash.
	f.writeArtifact("S1", "quote-one.md", []byte("quote for project one"))
	f.seedApproval("quote-approve", "approved", sha256hex([]byte("quote for project one")))
	f.seedApproval("award", "approved", sha256hex([]byte("quote for project one")))
	if res := f.ev.Check(f.projectID, "S1"); !res.Pass {
		t.Fatalf("want project one S1 pass, got fail: %s", res.Reason)
	}

	// Project 2: own quote + correctly bound quote-approve (G1 passes), but
	// the only approved award in the store is bound to project 1's quote.
	f.addProject("lead-2", "proj-2")
	f.writeArtifact("S1", "quote-two.md", []byte("quote for project two"))
	f.seedApproval("quote-approve", "approved", sha256hex([]byte("quote for project two")))
	wantFail(t, f.ev.Check(f.projectID, "S1"), "G1b", "award", "binding mismatch")

	// Only an award bound to project 2's own quote hash passes.
	f.seedApproval("award", "approved", sha256hex([]byte("quote for project two")))
	if res := f.ev.Check(f.projectID, "S1"); !res.Pass {
		t.Fatalf("want project two S1 pass with own award binding, got fail: %s", res.Reason)
	}
}

func TestCheckDoesNotMutateDB(t *testing.T) {
	f := newFixture(t)
	rel, sha := f.writeArtifact("S0", "review-s0.md", []byte("screening ok"))
	f.seedReview("S0", "review-s0.md", "pass", sha)
	f.seedApproval("screen-accept", "approved", sha)

	before := rowCounts(t, f.st)
	_ = f.ev.Check(f.projectID, "S0")
	_ = f.ev.Check(f.projectID, "SQ") // failing check too
	if err := os.WriteFile(f.absArtifact(rel), []byte("tampered"), 0o644); err != nil {
		t.Fatalf("tamper file: %v", err)
	}
	_ = f.ev.Check(f.projectID, "S0")
	after := rowCounts(t, f.st)

	for tb, n := range before {
		if after[tb] != n {
			t.Fatalf("Check mutated table %s: before=%d after=%d", tb, n, after[tb])
		}
	}
}

func TestMissingFileFailsClosed(t *testing.T) {
	f := newFixture(t)
	rel, sha := f.writeArtifact("S0", "review-s0.md", []byte("screening ok"))
	f.seedReview("S0", "review-s0.md", "pass", sha)
	f.seedApproval("screen-accept", "approved", "")

	// Artifact row + verdict + approval present, but the file vanished.
	if err := os.Remove(f.absArtifact(rel)); err != nil {
		t.Fatalf("remove file: %v", err)
	}

	wantFail(t, f.ev.Check(f.projectID, "S0"), "artifact missing or hash mismatch", "review-s0.md")
}
