package gates

import (
	"database/sql"
	"fmt"
	"log"
	"path"
	"path/filepath"
	"strings"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/tree"
)

// GateResult is the outcome of one deterministic gate evaluation. Reason is
// empty when Pass is true; when Pass is false it names the first unmet
// condition (which row kind is missing, which binding or verdict failed, or
// which config/store problem occurred).
type GateResult struct {
	Pass bool
	// GateID names the gate that failed (the declared id from the stage's
	// gate list). It is empty for failures before any gate ran (nil store or
	// config, unknown stage, unavailable project, missing tree root).
	GateID string
	Reason string
}

// Evaluator evaluates the gates bound to one pipeline stage (data-driven
// from cfg.Stages[].Gates) as a pure read-only query against the store and
// the artifact tree: artifact presence + hash stability + review verdict
// parse + approval presence/binding. No LLM decides gates; Check never
// mutates the database. rel_path on ledger rows resolves under the artifacts
// root (the config root containing the ai-XXXX project trees — the same base
// the dispatch write-back records rel_path against).
type Evaluator struct {
	st    *store.Store
	artTr *tree.Tree
	cfg   *config.PipelineConfig
}

// New returns an Evaluator for the pipeline config. artifactsRoot is the
// config root every ledger rel_path resolves under. Nil store/config are
// tolerated at construction and fail closed in Check (no panic); an empty or
// unresolvable artifactsRoot fails closed the same way; stages not declared
// in the config are an unknown-stage failure.
func New(st *store.Store, cfg *config.PipelineConfig, artifactsRoot string) *Evaluator {
	stages := 0
	if cfg != nil {
		stages = len(cfg.Stages)
	}
	log.Printf("gates: evaluator ready stages=%d artifacts_root=%s", stages, artifactsRoot)
	return &Evaluator{st: st, artTr: tree.New(artifactsRoot), cfg: cfg}
}

// Check evaluates every gate bound to stageID for projectID, in the declared
// gate order, and returns the first failure or a pass. It is total: never
// panics, never swallows failures — any misconfiguration, missing row, or
// store/tree error surfaces as Pass=false with a reason naming the problem.
// Read-only: Check issues only SELECTs and tree reads, never mutations.
func (e *Evaluator) Check(projectID, stageID string) GateResult {
	res := e.check(projectID, stageID)
	log.Printf("gates: check project=%s stage=%s pass=%t reason=%q", projectID, stageID, res.Pass, res.Reason)
	return res
}

func (e *Evaluator) check(projectID, stageID string) GateResult {
	if e.st == nil || e.cfg == nil {
		return GateResult{Pass: false, Reason: "evaluator misconfigured: nil store or config"}
	}
	stage, ok := e.stageByID(stageID)
	if !ok {
		return GateResult{Pass: false, Reason: fmt.Sprintf("stage %q not declared in pipeline config", stageID)}
	}
	if _, err := e.leadIDForProject(projectID); err != nil {
		return GateResult{Pass: false, Reason: fmt.Sprintf("project %q unavailable: %v", projectID, err)}
	}
	root := e.artTr.Root()
	if root == "" {
		return GateResult{Pass: false, Reason: "artifact tree unavailable: artifacts root not configured"}
	}
	ec := evalCtx{projectID: projectID, stageID: stageID, stage: stage, root: root}
	for _, gateID := range stage.Gates {
		if res := e.evalGate(ec, gateID); !res.Pass {
			return res
		}
	}
	return GateResult{Pass: true}
}

// evalCtx carries the per-check context the gate implementations need.
type evalCtx struct {
	projectID string
	stageID   string
	stage     config.Stage
	root      string
}

// evalGate dispatches one gate id to its deterministic logic. The table is
// keyed by gate id (G0/G1/G1b/G2/G3/G4/G5a/G5b); any other id fails closed.
func (e *Evaluator) evalGate(ec evalCtx, gateID string) GateResult {
	var res GateResult
	switch gateID {
	case "G0":
		res = e.evalG0(ec)
	case "G1":
		res = e.evalHashBoundApproval(ec, "G1", "quote-approve", "quote-*.md")
	case "G1b":
		res = e.evalHashBoundApproval(ec, "G1b", "award", "quote-*.md")
	case "G2", "G3", "G4":
		res = e.evalReviewGate(ec, gateID)
	case "G5a":
		res = e.evalHashBoundApproval(ec, "G5a", "delivery-approve", "delivery-package.md")
	case "G5b":
		res = e.evalG5b(ec)
	default:
		res = GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: unknown gate id declared on stage %s (fail-closed)", gateID, ec.stageID)}
	}
	res.GateID = gateID
	log.Printf("gates: gate=%s project=%s stage=%s pass=%t reason=%q", gateID, ec.projectID, ec.stageID, res.Pass, res.Reason)
	return res
}

// evalG0 = S0 review artifact (verdict + hash) AND a human screen-accept
// approval bound to the current hash of each declared review artifact. The
// hash binding is the per-project scope (schema v1 approvals have no project
// column): an approval can only satisfy the project whose review artifact
// hash it names, so one approved screen-accept cannot leak across projects.
func (e *Evaluator) evalG0(ec evalCtx) GateResult {
	if res := e.evalReviewGate(ec, "G0"); !res.Pass {
		return res
	}
	for _, name := range ec.stage.Reviews {
		if res := e.evalHashBoundApproval(ec, "G0", "screen-accept", name); !res.Pass {
			return res
		}
	}
	return GateResult{Pass: true}
}

// evalReviewGate requires every review artifact the stage declares to have a
// stable artifact row and a passing review verdict (G2/G3/G4; also the review
// leg of G0). A stage with no declared reviews fails closed for these gates.
func (e *Evaluator) evalReviewGate(ec evalCtx, gateID string) GateResult {
	if len(ec.stage.Reviews) == 0 {
		return GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: stage %s declares no review artifacts", gateID, ec.stageID)}
	}
	for _, name := range ec.stage.Reviews {
		if res := e.reviewArtifactPass(ec, gateID, name); !res.Pass {
			return res
		}
	}
	return GateResult{Pass: true}
}

// reviewArtifactPass checks one review artifact end to end: artifacts row
// present, on-disk hash matches the recorded sha256, and every
// review_results verdict for it parses to pass.
func (e *Evaluator) reviewArtifactPass(ec evalCtx, gateID, name string) GateResult {
	art, res := e.findOneArtifact(ec, gateID, name)
	if !res.Pass {
		return res
	}
	current, res := e.checkStable(ec, gateID, art)
	if !res.Pass {
		return res
	}
	verdicts, err := e.reviewVerdicts(ec.projectID, ec.stageID, name, current)
	if err != nil {
		return storeFail(gateID, err)
	}
	if len(verdicts) == 0 {
		return GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: review verdict missing: no review_results row for %s in stage %s", gateID, name, ec.stageID)}
	}
	for _, v := range verdicts {
		if strings.ToLower(strings.TrimSpace(v)) != verdictPass {
			return GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: review verdict %q for %s, want pass", gateID, v, name)}
		}
	}
	return GateResult{Pass: true}
}

// evalHashBoundApproval is the shared shape of G0's screen-accept leg, G1,
// G1b, and G5a: the target artifact must be present and hash-stable, and an
// approved approval of the given action must carry subject_hash == the
// current on-disk hash. An approved approval with an empty subject_hash fails
// with an explicit binding-required reason instead of a generic mismatch.
func (e *Evaluator) evalHashBoundApproval(ec evalCtx, gateID, action, pattern string) GateResult {
	art, res := e.findOneArtifact(ec, gateID, pattern)
	if !res.Pass {
		return res
	}
	current, res := e.checkStable(ec, gateID, art)
	if !res.Pass {
		return res
	}
	bound, err := e.countApprovedBound(action, current)
	if err != nil {
		return storeFail(gateID, err)
	}
	if bound > 0 {
		return GateResult{Pass: true}
	}
	unbound, err := e.countApprovedUnbound(action)
	if err != nil {
		return storeFail(gateID, err)
	}
	if unbound > 0 {
		return GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: approval binding required: approved %s approval has empty subject_hash, gate requires binding to the current %s hash", gateID, action, pattern)}
	}
	total, err := e.countApproved(action)
	if err != nil {
		return storeFail(gateID, err)
	}
	if total > 0 {
		return GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: approved %s approval not bound to the current %s hash (binding mismatch)", gateID, action, pattern)}
	}
	return GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: no approved %s approval", gateID, action)}
}

// evalG5b requires a delivery row for the project with accepted_at recorded
// (customer acceptance receipt).
func (e *Evaluator) evalG5b(ec evalCtx) GateResult {
	var total, accepted int
	err := e.st.DB().QueryRow(
		"SELECT COUNT(*), COALESCE(SUM(CASE WHEN accepted_at IS NOT NULL AND accepted_at != '' THEN 1 ELSE 0 END), 0) "+
			"FROM delivery WHERE project_id = ?", ec.projectID,
	).Scan(&total, &accepted)
	if err != nil {
		return storeFail("G5b", err)
	}
	if accepted > 0 {
		return GateResult{Pass: true}
	}
	if total > 0 {
		return GateResult{Pass: false, Reason: "gate G5b: delivery row present but accepted_at not set (customer acceptance not recorded)"}
	}
	return GateResult{Pass: false, Reason: "gate G5b: no delivery row for project (customer acceptance not recorded)"}
}

// findOneArtifact resolves the single artifact row of (project, stage) whose
// file name matches want — an exact name or a single-star pattern
// (quote-*.md). Zero matches is a missing artifact; more than one is an
// ambiguity and fails closed.
func (e *Evaluator) findOneArtifact(ec evalCtx, gateID, want string) (artifactRow, GateResult) {
	arts, err := e.stageArtifacts(ec.projectID, ec.stageID)
	if err != nil {
		return artifactRow{}, storeFail(gateID, err)
	}
	var matches []artifactRow
	for _, a := range arts {
		if matchName(path.Base(a.relPath), want) {
			matches = append(matches, a)
		}
	}
	switch {
	case len(matches) == 0:
		return artifactRow{}, GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: artifact missing: no %s artifact row in stage %s for project %s", gateID, want, ec.stageID, ec.projectID)}
	case len(matches) > 1:
		return artifactRow{}, GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: ambiguous artifact: %d artifact rows match %s in stage %s (fail-closed)", gateID, len(matches), want, ec.stageID)}
	}
	return matches[0], GateResult{Pass: true}
}

// checkStable verifies the artifact ledger: the recorded sha256 must equal
// the on-disk hash of rel_path resolved under the artifacts root (the config
// root the write-back recorded rel_path against). A missing file or any hash
// drift fails closed ("artifact missing or hash mismatch") and the stable
// hash is returned for callers that need it (approval binding).
func (e *Evaluator) checkStable(ec evalCtx, gateID string, art artifactRow) (string, GateResult) {
	abs, err := resolveUnderRoot(ec.root, art.relPath)
	if err != nil {
		return "", GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: artifact missing or hash mismatch: %s (%s): %v", gateID, path.Base(art.relPath), art.relPath, err)}
	}
	current, _, err := e.artTr.HashFile(abs)
	if err != nil {
		return "", GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: artifact missing or hash mismatch: %s (%s): %v", gateID, path.Base(art.relPath), art.relPath, err)}
	}
	if current != art.sha256 {
		return "", GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: artifact missing or hash mismatch: %s (%s): recorded %s, on-disk %s", gateID, path.Base(art.relPath), art.relPath, art.sha256, current)}
	}
	return current, GateResult{Pass: true}
}

// artifactRow is the slice of the artifacts table the gates need.
type artifactRow struct {
	relPath string
	sha256  string
}

// stageArtifacts reads all artifact rows of one project stage, oldest first.
func (e *Evaluator) stageArtifacts(projectID, stageID string) ([]artifactRow, error) {
	rows, err := e.st.DB().Query(
		"SELECT rel_path, COALESCE(sha256, '') FROM artifacts WHERE project_id = ? AND stage = ? ORDER BY created_at, rowid",
		projectID, stageID,
	)
	if err != nil {
		return nil, fmt.Errorf("read artifacts project=%s stage=%s: %w", projectID, stageID, err)
	}
	defer rows.Close()
	var out []artifactRow
	for rows.Next() {
		var a artifactRow
		if err := rows.Scan(&a.relPath, &a.sha256); err != nil {
			return nil, fmt.Errorf("scan artifact project=%s stage=%s: %w", projectID, stageID, err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// reviewVerdicts reads the verdicts recorded for (project, stage, artifact)
// that judged the artifact as it is now, oldest first: rows whose
// reviewed_hash is the current on-disk hash, plus legacy rows that recorded
// no hash. A verdict on an earlier version of the artifact is about content
// that no longer exists — counting it made one failed review block the gate
// forever, even after the stage was redone and the new version passed.
// Multiple rows are allowed; any non-pass verdict among them fails the gate
// (fail-closed over conflicting rows). The artifact match is
// extension-tolerant (drill finding BP-13): the declared name is normalized
// to its bare form, so a review row stored with the .md suffix is visible to
// a gate declaring the bare name and vice versa.
func (e *Evaluator) reviewVerdicts(projectID, stageID, artifact, currentHash string) ([]string, error) {
	bare := strings.TrimSuffix(artifact, ".md")
	rows, err := e.st.DB().Query(
		"SELECT verdict FROM review_results WHERE project_id = ? AND stage = ? AND artifact IN (?, ?) "+
			"AND (reviewed_hash IS NULL OR reviewed_hash = '' OR reviewed_hash = ?) ORDER BY rowid",
		projectID, stageID, bare, bare+".md", currentHash,
	)
	if err != nil {
		return nil, fmt.Errorf("read review_results project=%s stage=%s artifact=%s: %w", projectID, stageID, artifact, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, fmt.Errorf("scan review verdict project=%s stage=%s artifact=%s: %w", projectID, stageID, artifact, err)
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// countApproved counts approved approvals of one action regardless of
// subject_hash. The hash-bound checks use it only to distinguish "no approved
// approval at all" from a binding problem.
func (e *Evaluator) countApproved(action string) (int, error) {
	var n int
	err := e.st.DB().QueryRow(
		"SELECT COUNT(*) FROM approvals WHERE action = ? AND status = ?", action, statusApproved,
	).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count approvals action=%s: %w", action, err)
	}
	return n, nil
}

// countApprovedBound counts approved approvals of one action bound to a
// specific subject hash — the G1/G5a project-scoping mechanism.
func (e *Evaluator) countApprovedBound(action, subjectHash string) (int, error) {
	var n int
	err := e.st.DB().QueryRow(
		"SELECT COUNT(*) FROM approvals WHERE action = ? AND status = ? AND subject_hash = ?", action, statusApproved, subjectHash,
	).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count bound approvals action=%s: %w", action, err)
	}
	return n, nil
}

// countApprovedUnbound counts approved approvals of one action whose
// subject_hash is empty — surfaced as an explicit binding-required failure.
func (e *Evaluator) countApprovedUnbound(action string) (int, error) {
	var n int
	err := e.st.DB().QueryRow(
		"SELECT COUNT(*) FROM approvals WHERE action = ? AND status = ? AND (subject_hash IS NULL OR subject_hash = '')", action, statusApproved,
	).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count unbound approvals action=%s: %w", action, err)
	}
	return n, nil
}

// leadIDForProject reads the owning lead of a project; a missing project is a
// fail-closed error.
func (e *Evaluator) leadIDForProject(projectID string) (string, error) {
	var leadID string
	err := e.st.DB().QueryRow("SELECT lead_id FROM projects WHERE id = ?", projectID).Scan(&leadID)
	if err == sql.ErrNoRows {
		return "", fmt.Errorf("project %q not found", projectID)
	}
	if err != nil {
		return "", fmt.Errorf("read project %q: %w", projectID, err)
	}
	return leadID, nil
}

// stageByID returns the declared stage of that id; ok=false when the config
// does not declare it (fail-closed on config drift).
func (e *Evaluator) stageByID(stageID string) (config.Stage, bool) {
	if e.cfg == nil {
		return config.Stage{}, false
	}
	for _, s := range e.cfg.Stages {
		if s.ID == stageID {
			return s, true
		}
	}
	return config.Stage{}, false
}

// resolveUnderRoot validates rel_path segment-wise and joins it under root.
// rel_path is tree-root-relative (tree.Tree writes paths like
// leads/<lead-id>/raw/<name> relative to the leads root). Segments follow the
// same fail-closed rules as tree.SafeName and the joined path is re-checked
// for containment, so no DB-supplied path can escape the tree.
func resolveUnderRoot(root, relPath string) (string, error) {
	if relPath == "" {
		return "", fmt.Errorf("rel_path is empty")
	}
	if strings.Contains(relPath, "\\") {
		return "", fmt.Errorf("rel_path %q contains a backslash", relPath)
	}
	for _, seg := range strings.Split(relPath, "/") {
		if seg == "" || strings.HasPrefix(seg, ".") || strings.Contains(seg, "..") {
			return "", fmt.Errorf("rel_path %q has unsafe segment %q", relPath, seg)
		}
	}
	abs := filepath.Join(root, filepath.FromSlash(relPath))
	rel, err := filepath.Rel(root, abs)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("rel_path %q escapes the artifact tree", relPath)
	}
	return abs, nil
}

// matchName matches an artifact file name against want: exact equality, or a
// single-star pattern with a non-empty middle segment (quote-*.md matches
// quote-ref-1.md but not quote-.md). When want carries no star, a name equal
// to want+".md" also matches: review artifact names in pipeline.yaml are
// extension-less ("acceptance-pack") while recorded rows always carry the .md
// suffix. Multiple stars fall back to exact equality (never matches glob
// intent — fail closed).
func matchName(name, want string) bool {
	star := strings.IndexByte(want, '*')
	if star < 0 {
		return name == want || name == want+".md"
	}
	if strings.IndexByte(want[star+1:], '*') >= 0 {
		return name == want
	}
	prefix, suffix := want[:star], want[star+1:]
	if len(name) <= len(prefix)+len(suffix) {
		return false
	}
	return strings.HasPrefix(name, prefix) && strings.HasSuffix(name, suffix)
}

// storeFail wraps a store error as a failed gate result (fail-closed, total).
func storeFail(gateID string, err error) GateResult {
	return GateResult{Pass: false, Reason: fmt.Sprintf("gate %s: store error: %v", gateID, err)}
}

// Gate vocabulary constants (spec section 7.2 verdict/approval statuses).
const (
	statusApproved = "approved"
	verdictPass    = "pass"
)
