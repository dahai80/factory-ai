// Package retro builds the quote-vs-actual project retro (M3a W3): it reads
// the G1-approved quote price (approvals.LatestApprovedPrice) and the
// machine-readable recorded actuals (costs table sums), computes the variance
// ONLY when both sides are present, renders the markdown artifact under the
// project's docs tree (<projects-root>/<code>/docs/retro.md), and records the
// ledger events (retro.note at the S2 work-plan gate, retro.recorded at
// archive).
//
// Variance honesty rule (spec 6a.2/6a.3, controller ruling): variance is
// quote price vs machine-readable actuals ONLY — never parsed prose, never a
// fabricated number. The machine-readable money actual is SUM(est_cost) from
// the costs rows (recorded as stored by dispatch cost accounting, same source
// costs.report reads). While studio issue #826 keeps subagent token actuals
// at zero, no money actual is recorded either, so VariancePct stays nil and
// the markdown prints the literal missing-data line instead of a percentage.
// The per-role reference rates from rates.yaml are recorded verbatim as
// reference data and are never used to compute variance.
package retro

import (
	"database/sql"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/approvals"
	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/tree"
)

const (
	// quoteAction is the G1 approval action the quote price rides (M3a task
	// 4: approval.decide price_override on the project-bound approval).
	quoteAction = "quote-approve"

	// retroFileName is the artifact written under <projects-root>/<code>/docs.
	retroFileName = "retro.md"

	entityProject = "project"

	// evRetroNote fires at the S2 work-plan gate when the variance is
	// computable and above the configured threshold.
	evRetroNote = "retro.note"
	// evRetroRecorded fires at archive, in the same transaction as the
	// archive itself.
	evRetroRecorded = "retro.recorded"

	// missingTokenLine is the literal honest-disclosure line printed while
	// studio issue #826 keeps subagent token actuals at zero. Never replace
	// it with a fabricated number.
	missingTokenLine = "token actuals: missing (upstream #826)"

	dirPerm  = 0o755
	filePerm = 0o644
)

// ActualSpend is the per-project token actual (costs table sums). Zero tokens
// means the actuals are missing (upstream #826), never "free".
type ActualSpend struct {
	TokensIn  int64 `json:"tokens_in"`
	TokensOut int64 `json:"tokens_out"`
}

// Retro is one project's quote-vs-actual retro. QuotePrice "" means no
// approved price was recorded; VariancePct nil means the variance is not
// computable (missing data on either side) and must never be guessed.
type Retro struct {
	ProjectID   string      `json:"project_id"`
	Code        string      `json:"code"`
	Title       string      `json:"title"`
	QuotePrice  string      `json:"quote_price"`
	ActualCost  float64     `json:"actual_cost"`
	ActualSpend ActualSpend `json:"actual_spend"`
	VariancePct *float64    `json:"variance_pct"`
	GeneratedAt string      `json:"generated_at"`
}

// Service builds retros over the control-plane store. projectsRoot is the
// directory holding the ai-XXXX project trees (the rpc Service's
// projectsRoot — the config root in the deployed wiring).
type Service struct {
	cfg          *config.Config
	st           *store.Store
	evlog        *events.Log
	apr          *approvals.Service
	projectsRoot string
}

// New wires the retro service.
func New(cfg *config.Config, st *store.Store, evlog *events.Log, apr *approvals.Service, projectsRoot string) *Service {
	log.Printf("retro: service ready projects_root=%s", projectsRoot)
	return &Service{cfg: cfg, st: st, evlog: evlog, apr: apr, projectsRoot: projectsRoot}
}

// threshold resolves the variance-note threshold: the rates.yaml value when
// set, the documented default otherwise.
func (s *Service) threshold() float64 {
	if s.cfg != nil && s.cfg.Rates.VarianceThresholdPct > 0 {
		return s.cfg.Rates.VarianceThresholdPct
	}
	return config.DefaultVarianceThresholdPct
}

// currency resolves the retro currency: the rates.yaml value when set, the
// documented default otherwise.
func (s *Service) currency() string {
	if s.cfg != nil && s.cfg.Rates.Currency != "" {
		return s.cfg.Rates.Currency
	}
	return config.DefaultCurrency
}

// BuildForProject builds the retro for one project from current data: the
// project row (code) and lead title, the newest approved quote price, and the
// machine-readable cost sums. It performs no writes and no events — the note
// and archive paths wrap it.
func (s *Service) BuildForProject(projectID string) (Retro, error) {
	return s.buildForProject(s.st.DB(), projectID)
}

// buildForProject is the shared build core; q is the read handle so the
// archive hook can build from the archive transaction's own view of the
// project row.
func (s *Service) buildForProject(q events.DBTX, projectID string) (Retro, error) {
	if projectID == "" {
		return Retro{}, fmt.Errorf("retro: project_id must not be empty")
	}
	var code, status, leadID string
	err := q.QueryRow("SELECT code, status, lead_id FROM projects WHERE id = ?", projectID).Scan(&code, &status, &leadID)
	if err == sql.ErrNoRows {
		return Retro{}, fmt.Errorf("retro: project %s not found", projectID)
	}
	if err != nil {
		return Retro{}, fmt.Errorf("retro: read project %s: %w", projectID, err)
	}
	var title string
	if err := q.QueryRow("SELECT COALESCE(title, '') FROM leads WHERE id = ?", leadID).Scan(&title); err != nil {
		return Retro{}, fmt.Errorf("retro: read lead title for project %s: %w", projectID, err)
	}
	price, hasPrice, err := s.apr.LatestApprovedPriceWith(q, projectID, quoteAction)
	if err != nil {
		return Retro{}, fmt.Errorf("retro: read approved quote price for project %s: %w", projectID, err)
	}
	if !hasPrice {
		price = ""
	}
	var tokensIn, tokensOut int64
	var actualCost float64
	err = q.QueryRow(
		"SELECT COALESCE(SUM(tokens_in), 0), COALESCE(SUM(tokens_out), 0), COALESCE(SUM(est_cost), 0) "+
			"FROM costs WHERE project_id = ?", projectID,
	).Scan(&tokensIn, &tokensOut, &actualCost)
	if err != nil {
		return Retro{}, fmt.Errorf("retro: read cost sums for project %s: %w", projectID, err)
	}
	r := Retro{
		ProjectID:   projectID,
		Code:        code,
		Title:       title,
		QuotePrice:  price,
		ActualCost:  actualCost,
		ActualSpend: ActualSpend{TokensIn: tokensIn, TokensOut: tokensOut},
		VariancePct: computeVariance(price, actualCost),
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
	}
	return r, nil
}

// computeVariance returns the overrun percentage (actual vs quote) only when
// BOTH sides are machine-readable and parseable: the quote price must parse
// as a positive number and the recorded money actual must be positive. Any
// missing side returns nil — never a guessed or fabricated percentage.
func computeVariance(quotePrice string, actualCost float64) *float64 {
	p, err := strconv.ParseFloat(strings.TrimSpace(quotePrice), 64)
	if err != nil || p <= 0 || actualCost <= 0 {
		return nil
	}
	pct := (actualCost - p) / p * 100
	return &pct
}

// NoteWorkPlanGate is the S2 variance-note check (spec W3/6a.3): when the
// variance is computable and strictly above the configured threshold, one
// retro.note event is appended in its own transaction. Not computable or at/
// below threshold is a silent no-op for the ledger (the retro markdown still
// discloses the missing data honestly). The returned error is for the caller
// to log loudly — the note never blocks the transition it observes.
func (s *Service) NoteWorkPlanGate(projectID string) error {
	r, err := s.BuildForProject(projectID)
	if err != nil {
		return fmt.Errorf("retro: S2 note build project=%s: %w", projectID, err)
	}
	if r.VariancePct == nil {
		log.Printf("retro: S2 note skipped project=%s: variance not computable (missing data)", projectID)
		return nil
	}
	if *r.VariancePct <= s.threshold() {
		log.Printf("retro: S2 note skipped project=%s: variance %.1f%% at or below threshold %.1f%%", projectID, *r.VariancePct, s.threshold())
		return nil
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	if _, err := s.evlog.Append(nil, ts, evRetroNote, entityProject, projectID, map[string]any{
		"stage_id":      "S2",
		"variance_pct":  *r.VariancePct,
		"quote_price":   r.QuotePrice,
		"actual_cost":   r.ActualCost,
		"threshold_pct": s.threshold(),
	}); err != nil {
		return fmt.Errorf("retro: append %s event project=%s: %w", evRetroNote, projectID, err)
	}
	log.Printf("retro: S2 note recorded project=%s variance=%.1f%% threshold=%.1f%%", projectID, *r.VariancePct, s.threshold())
	return nil
}

// ArchiveHook is the sm archive seam (M3a S5): sm calls it inside the archive
// transaction, right before the commit, so a retro failure rolls the whole
// archive back (fail-closed: the project is NOT archived). It builds the
// retro from the transaction's project row, writes the markdown exclusively
// into the project's docs tree, and appends retro.recorded on the same tx —
// the event commits or rolls back together with the archive itself.
//
// The first return value is the path of the retro file this hook wrote, so sm
// can remove the orphan when the archive transaction fails AFTER the hook
// returned (status update, project.archived append, commit). It is "" when
// nothing was written (build/write failure) and when the hook already removed
// the file itself (retro.recorded append failure) — sm never needs to clean
// up after a hook error leg handled here.
func (s *Service) ArchiveHook(tx *sql.Tx, projectID string) (string, error) {
	r, err := s.buildForProject(tx, projectID)
	if err != nil {
		return "", fmt.Errorf("retro: archive build project=%s: %w", projectID, err)
	}
	path, err := s.writeRetroFile(r.Code, s.markdown(r))
	if err != nil {
		return "", fmt.Errorf("retro: archive write project=%s: %w", projectID, err)
	}
	if _, err := s.evlog.Append(tx, r.GeneratedAt, evRetroRecorded, entityProject, projectID, map[string]any{
		"path":         path,
		"quote_price":  r.QuotePrice,
		"actual_cost":  r.ActualCost,
		"tokens_in":    r.ActualSpend.TokensIn,
		"tokens_out":   r.ActualSpend.TokensOut,
		"variance_pct": r.VariancePct,
	}); err != nil {
		// The archive transaction will roll back; remove the just-written
		// file so no retro artifact survives without its archive, and report
		// an empty path — the cleanup is done, sm has nothing to remove.
		if rmErr := os.Remove(path); rmErr != nil {
			log.Printf("retro: remove orphaned retro file %s after event failure: %v", path, rmErr)
		}
		return "", fmt.Errorf("retro: append %s event project=%s: %w", evRetroRecorded, projectID, err)
	}
	log.Printf("retro: archive retro recorded project=%s code=%s path=%s quote=%q variance_computable=%t",
		projectID, r.Code, path, r.QuotePrice, r.VariancePct != nil)
	return path, nil
}

// writeRetroFile writes the markdown to <projectsRoot>/<code>/docs/retro.md
// exclusively (O_EXCL): an existing retro is a visible error, never an
// overwrite. The code runs through tree.SafeName so nothing can escape the
// projects root, and the final path is containment-checked belt-and-braces.
func (s *Service) writeRetroFile(code, markdown string) (string, error) {
	safeCode, err := tree.SafeName(code)
	if err != nil {
		return "", fmt.Errorf("retro: project code rejected: %w", err)
	}
	if _, err := tree.SafeName(retroFileName); err != nil {
		return "", fmt.Errorf("retro: retro filename rejected: %w", err)
	}
	docsDir := filepath.Join(s.projectsRoot, safeCode, "docs")
	if err := os.MkdirAll(docsDir, dirPerm); err != nil {
		return "", fmt.Errorf("retro: create docs dir %s: %w", docsDir, err)
	}
	path := filepath.Join(docsDir, retroFileName)
	absRoot, err := filepath.Abs(s.projectsRoot)
	if err != nil {
		return "", fmt.Errorf("retro: resolve projects root %s: %w", s.projectsRoot, err)
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("retro: resolve retro path %s: %w", path, err)
	}
	rel, err := filepath.Rel(absRoot, absPath)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("retro: retro path %s escapes the projects root %s (fail-closed)", path, s.projectsRoot)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, filePerm)
	if err != nil {
		if os.IsExist(err) {
			return "", fmt.Errorf("retro: %s already exists (nothing overwritten; write refused)", path)
		}
		return "", fmt.Errorf("retro: create retro file %s: %w", path, err)
	}
	if _, err := f.WriteString(markdown); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("retro: write retro file %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("retro: close retro file %s: %w", path, err)
	}
	return path, nil
}

// markdown renders the human-readable retro. Only internal data goes in
// here: project code, operator-set internal lead title, quote price, cost
// sums — never customer content (red-line compliant).
func (s *Service) markdown(r Retro) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Project retro — %s\n\n", r.Code)
	fmt.Fprintf(&b, "Generated: %s\n\n", r.GeneratedAt)
	fmt.Fprintf(&b, "Project: %s — %s\n\n", r.Code, r.Title)
	if r.QuotePrice != "" {
		fmt.Fprintf(&b, "- Quote price: 报价 %s %s\n", r.QuotePrice, s.currency())
	} else {
		b.WriteString("- Quote price: missing (no approved quote price recorded)\n")
	}
	fmt.Fprintf(&b, "- Actual spend: %d tokens in / %d tokens out\n", r.ActualSpend.TokensIn, r.ActualSpend.TokensOut)
	if r.ActualSpend.TokensIn == 0 && r.ActualSpend.TokensOut == 0 {
		fmt.Fprintf(&b, "  %s\n", missingTokenLine)
	}
	if r.VariancePct == nil {
		fmt.Fprintf(&b, "- Variance: not computable (missing data; money actual recorded: %.2f %s)\n", r.ActualCost, s.currency())
	} else {
		fmt.Fprintf(&b, "- Variance: %+.1f%% (actual %.2f %s vs quote %s %s)\n",
			*r.VariancePct, r.ActualCost, s.currency(), r.QuotePrice, s.currency())
	}
	if s.cfg != nil && len(s.cfg.Rates.Roles) > 0 {
		b.WriteString("\n## Reference rates (recorded verbatim, not used in variance)\n\n")
		roles := make([]string, 0, len(s.cfg.Rates.Roles))
		for role := range s.cfg.Rates.Roles {
			roles = append(roles, role)
		}
		sort.Strings(roles)
		for _, role := range roles {
			rate := s.cfg.Rates.Roles[role]
			fmt.Fprintf(&b, "- %s: %.2f %s\n", role, rate.HourlyRate, rate.Unit)
		}
	}
	return b.String()
}
