package production

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/commercial"
	"github.com/dahai80/factory-ai/internal/store"
)

var (
	ErrRegistrationInvalid    = errors.New("production registration is invalid")
	ErrRegistrationRequired   = errors.New("production run has no frozen registration manifest")
	ErrIsolationRequired      = errors.New("production isolation root is not prepared")
	ErrIsolationDirty         = errors.New("production isolation root is not empty")
	ErrOriginDenied           = errors.New("origin is not approved for production dependency resolution")
	ErrDependencyLockConflict = errors.New("production dependency lock is immutable for this build version")
	ErrDependencyCapExceeded  = errors.New("production dependency addition cap exceeded for milestone")
	ErrScanRequired           = errors.New("production dependency scan is missing, expired, or incomplete")
	ErrScanFindingBlocked     = errors.New("production dependency scan has blocking findings")
)

// ErrProductionExists mirrors the commercial registration duplicate error so
// callers can match identity conflicts across both layers.
var ErrProductionExists = commercial.ErrProductionExists

var hashPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// TargetPlatform freezes the OS/architecture/libc/runtime ABI of a build.
type TargetPlatform struct {
	OS         string `json:"os"`
	Arch       string `json:"arch"`
	Libc       string `json:"libc"`
	RuntimeABI string `json:"runtime_abi"`
}

func (p TargetPlatform) complete() bool {
	return p.OS != "" && p.Arch != "" && p.Libc != "" && p.RuntimeABI != ""
}

// RegistrationRequest freezes the production version before any start.
type RegistrationRequest struct {
	TenantID                  string         `json:"tenant_id"`
	RunID                     string         `json:"run_id"`
	MilestoneID               string         `json:"milestone_id"`
	ContractVersion           int64          `json:"contract_version"`
	BuildVersion              int64          `json:"build_version"`
	Owner                     string         `json:"owner"`
	Executor                  string         `json:"executor"`
	SOWHash                   string         `json:"sow_hash"`
	InputHash                 string         `json:"input_hash"`
	DependencyDeclarationHash string         `json:"dependency_declaration_hash"`
	BaseImageDigest           string         `json:"base_image_digest"`
	Platform                  TargetPlatform `json:"platform"`
	BudgetReservationID       string         `json:"budget_reservation_id"`
	CorrelationID             string         `json:"correlation_id"`
	Now                       time.Time      `json:"now"`
}

// Identity is the immutable build identity of a manifest.
type Identity struct {
	TenantID        string `json:"tenant_id"`
	MilestoneID     string `json:"milestone_id"`
	ContractVersion int64  `json:"contract_version"`
	BuildVersion    int64  `json:"build_version"`
}

// Manifest is the frozen production version record.
type Manifest struct {
	Identity
	RunID                     string         `json:"run_id"`
	Owner                     string         `json:"owner"`
	Executor                  string         `json:"executor"`
	SOWHash                   string         `json:"sow_hash"`
	InputHash                 string         `json:"input_hash"`
	DependencyDeclarationHash string         `json:"dependency_declaration_hash"`
	BaseImageDigest           string         `json:"base_image_digest"`
	Platform                  TargetPlatform `json:"platform"`
	BudgetReservationID       string         `json:"budget_reservation_id"`
	CorrelationID             string         `json:"correlation_id"`
	PriorBuildVersion         int64          `json:"prior_build_version"`
	CumulativeCostMinor       int64          `json:"cumulative_cost_minor"`
	CreatedAt                 time.Time      `json:"created_at"`
}

func (r RegistrationRequest) Identity() Identity {
	return Identity{TenantID: r.TenantID, MilestoneID: r.MilestoneID, ContractVersion: r.ContractVersion, BuildVersion: r.BuildVersion}
}

func (m Manifest) Key() Identity {
	return m.Identity
}

func (i Identity) primaryValues() []any {
	return []any{i.TenantID, i.MilestoneID, i.ContractVersion, i.BuildVersion}
}

const manifestColumns = "tenant_id, milestone_id, contract_version, build_version, run_id, owner, executor, sow_hash, input_hash, dependency_declaration_hash, base_image_digest, target_os, target_arch, target_libc, target_runtime_abi, budget_reservation_id, correlation_id, prior_build_version, cumulative_cost_minor, created_at"

func scanManifest(row interface{ Scan(...any) error }) (Manifest, error) {
	var m Manifest
	var created int64
	err := row.Scan(&m.TenantID, &m.MilestoneID, &m.ContractVersion, &m.BuildVersion, &m.RunID, &m.Owner, &m.Executor, &m.SOWHash, &m.InputHash, &m.DependencyDeclarationHash, &m.BaseImageDigest, &m.Platform.OS, &m.Platform.Arch, &m.Platform.Libc, &m.Platform.RuntimeABI, &m.BudgetReservationID, &m.CorrelationID, &m.PriorBuildVersion, &m.CumulativeCostMinor, &created)
	if err != nil {
		return Manifest{}, err
	}
	m.CreatedAt = time.Unix(created, 0).UTC()
	return m, nil
}

// Register freezes a production version before dispatch. Same identity with
// identical managed inputs is idempotent and starts zero additional runs;
// changed managed inputs on a frozen identity are rejected — the caller must
// register a new linked build version (BuildVersion 0 allocates the next).
func (s *Service) Register(ctx context.Context, req RegistrationRequest) (Manifest, error) {
	if err := validateRegistration(req); err != nil {
		return Manifest{}, err
	}
	if s.executor(req.Executor) == nil {
		return Manifest{}, fmt.Errorf("%w: executor=%s", ErrRegistrationInvalid, req.Executor)
	}
	if req.BuildVersion == 0 {
		allocated, err := s.allocateBuildVersion(ctx, req)
		if err != nil {
			return Manifest{}, err
		}
		req.BuildVersion = allocated
	}
	manifest := Manifest{
		Identity:                  req.Identity(),
		RunID:                     req.RunID,
		Owner:                     req.Owner,
		Executor:                  req.Executor,
		SOWHash:                   req.SOWHash,
		InputHash:                 req.InputHash,
		DependencyDeclarationHash: req.DependencyDeclarationHash,
		BaseImageDigest:           req.BaseImageDigest,
		Platform:                  req.Platform,
		BudgetReservationID:       req.BudgetReservationID,
		CorrelationID:             req.CorrelationID,
		CreatedAt:                 req.Now.UTC(),
	}
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		existing, err := readManifestTx(ctx, tx, req.Identity())
		if err == nil {
			if managedInputsChanged(existing, manifest) {
				return fmt.Errorf("%w: frozen build identity %d has different managed inputs; register a new linked build version", ErrProductionExists, existing.BuildVersion)
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		// Link to the newest prior build version of this contract and carry
		// its cumulative cost forward.
		manifest.PriorBuildVersion, manifest.CumulativeCostMinor, err = priorBuildSummary(ctx, tx, Identity{TenantID: req.TenantID, MilestoneID: req.MilestoneID, ContractVersion: req.ContractVersion})
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO production_manifest ("+manifestColumns+") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
			manifest.TenantID, manifest.MilestoneID, manifest.ContractVersion, manifest.BuildVersion, manifest.RunID, manifest.Owner, manifest.Executor, manifest.SOWHash, manifest.InputHash, manifest.DependencyDeclarationHash, manifest.BaseImageDigest, manifest.Platform.OS, manifest.Platform.Arch, manifest.Platform.Libc, manifest.Platform.RuntimeABI, manifest.BudgetReservationID, manifest.CorrelationID, manifest.PriorBuildVersion, manifest.CumulativeCostMinor, manifest.CreatedAt.Unix())
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "unique") {
				return fmt.Errorf("%w: build identity %d already frozen", ErrProductionExists, req.BuildVersion)
			}
			return err
		}
		log.Printf("production: frozen version tenant=%s milestone=%s contract=%d build=%d run=%s prior_build=%d cumulative_cost=%d",
			manifest.TenantID, manifest.MilestoneID, manifest.ContractVersion, manifest.BuildVersion, manifest.RunID, manifest.PriorBuildVersion, manifest.CumulativeCostMinor)
		return nil
	})
	if err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func validateRegistration(req RegistrationRequest) error {
	if req.TenantID == "" || req.RunID == "" || req.MilestoneID == "" || req.ContractVersion < 1 {
		return ErrRegistrationInvalid
	}
	if req.Owner == "" || req.Executor == "" || req.BudgetReservationID == "" || req.CorrelationID == "" {
		return ErrRegistrationInvalid
	}
	if !hashPattern.MatchString(req.SOWHash) || !hashPattern.MatchString(req.InputHash) || !hashPattern.MatchString(req.DependencyDeclarationHash) {
		return ErrRegistrationInvalid
	}
	if req.BaseImageDigest == "" || !req.Platform.complete() {
		return ErrRegistrationInvalid
	}
	return nil
}

func managedInputsChanged(existing, next Manifest) bool {
	return existing.SOWHash != next.SOWHash || existing.InputHash != next.InputHash ||
		existing.DependencyDeclarationHash != next.DependencyDeclarationHash ||
		existing.BaseImageDigest != next.BaseImageDigest ||
		existing.Platform != next.Platform
}

func readManifestTx(ctx context.Context, tx store.WriteTx, identity Identity) (Manifest, error) {
	return scanManifest(tx.QueryRowContext(ctx, "SELECT "+manifestColumns+" FROM production_manifest WHERE tenant_id = ? AND milestone_id = ? AND contract_version = ? AND build_version = ?", identity.primaryValues()...))
}

// priorBuildSummary returns the highest frozen build version below the given
// contract's latest and its cumulative cost, so a new linked build version
// retains the cost already spent.
func priorBuildSummary(ctx context.Context, tx store.WriteTx, prefix Identity) (int64, int64, error) {
	var build int64
	var cost int64
	err := tx.QueryRowContext(ctx, "SELECT build_version, cumulative_cost_minor FROM production_manifest WHERE tenant_id = ? AND milestone_id = ? AND contract_version = ? ORDER BY build_version DESC LIMIT 1", prefix.TenantID, prefix.MilestoneID, prefix.ContractVersion).Scan(&build, &cost)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, nil
	}
	return build, cost, err
}

func (s *Service) allocateBuildVersion(ctx context.Context, req RegistrationRequest) (int64, error) {
	var build int64
	err := s.st.ReadDB().QueryRowContext(ctx, "SELECT COALESCE(MAX(build_version), 0) FROM production_manifest WHERE tenant_id = ? AND milestone_id = ? AND contract_version = ?", req.TenantID, req.MilestoneID, req.ContractVersion).Scan(&build)
	if err != nil {
		return 0, err
	}
	return build + 1, nil
}

// RecordCost accumulates observed run cost onto a frozen manifest so later
// linked build versions retain the cumulative spend.
func (s *Service) RecordCost(ctx context.Context, identity Identity, costMinor int64) error {
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		args := append([]any{costMinor}, identity.primaryValues()...)
		result, err := tx.ExecContext(ctx, "UPDATE production_manifest SET cumulative_cost_minor = cumulative_cost_minor + ? WHERE tenant_id = ? AND milestone_id = ? AND contract_version = ? AND build_version = ?", args...)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrRegistrationRequired
		}
		return nil
	})
	return err
}

// Manifest returns the frozen manifest for a run.
func (s *Service) Manifest(ctx context.Context, tenantID, runID string) (Manifest, error) {
	manifest, err := scanManifest(s.st.ReadDB().QueryRowContext(ctx, "SELECT "+manifestColumns+" FROM production_manifest WHERE tenant_id = ? AND run_id = ?", tenantID, runID))
	if errors.Is(err, sql.ErrNoRows) {
		return Manifest{}, fmt.Errorf("%w: tenant=%s run=%s", ErrRegistrationRequired, tenantID, runID)
	}
	return manifest, err
}

// requireRegistration gates Start on a frozen manifest with identical inputs,
// a supported executor, and a prepared isolation root.
func (s *Service) requireRegistration(ctx context.Context, req StartRequest) error {
	manifest, err := s.Manifest(ctx, req.TenantID, req.RunID)
	if err != nil {
		return err
	}
	if manifest.MilestoneID != req.MilestoneID || manifest.ContractVersion != req.ContractVersion || manifest.BuildVersion != req.BuildVersion || manifest.InputHash != req.InputHash || manifest.Executor != req.Executor {
		return fmt.Errorf("%w: start request does not match frozen manifest", ErrProductionMismatch)
	}
	if s.executor(req.Executor) == nil {
		return fmt.Errorf("%w: executor=%s", ErrExecutorRequired, req.Executor)
	}
	var prepared int
	err = s.st.ReadDB().QueryRowContext(ctx, "SELECT COUNT(*) FROM production_isolation WHERE tenant_id = ? AND run_id = ?", req.TenantID, req.RunID).Scan(&prepared)
	if err != nil {
		return err
	}
	if prepared != 1 {
		return fmt.Errorf("%w: tenant=%s run=%s", ErrIsolationRequired, req.TenantID, req.RunID)
	}
	return nil
}

// IsolationManifest describes a fresh per-run execution environment.
type IsolationManifest struct {
	TenantID     string            `json:"tenant_id"`
	RunID        string            `json:"run_id"`
	Root         string            `json:"root"`
	Workspace    string            `json:"workspace"`
	Dependencies string            `json:"dependencies"`
	Cache        string            `json:"cache"`
	Temp         string            `json:"temp"`
	Env          map[string]string `json:"env"`
	PreparedAt   time.Time         `json:"prepared_at"`
}

// PrepareIsolation creates a new empty per-run root with separate workspace,
// dependency, cache, and temp directories, and an environment manifest that
// carries no ambient credentials or host home configuration. A root that
// already holds content is never reused.
func (s *Service) PrepareIsolation(ctx context.Context, tenantID, runID, root string) (IsolationManifest, error) {
	if tenantID == "" || runID == "" || root == "" {
		return IsolationManifest{}, ErrIsolationRequired
	}
	runRoot := isolationRoot(root, tenantID, runID)
	entries, err := isolationDirEntries(runRoot)
	if err != nil {
		return IsolationManifest{}, err
	}
	if len(entries) > 0 {
		return IsolationManifest{}, fmt.Errorf("%w: %s", ErrIsolationDirty, runRoot)
	}
	manifest := IsolationManifest{
		TenantID:     tenantID,
		RunID:        runID,
		Root:         runRoot,
		Workspace:    runRoot + "/workspace",
		Dependencies: runRoot + "/deps",
		Cache:        runRoot + "/cache",
		Temp:         runRoot + "/tmp",
		Env: map[string]string{
			"PATH":   "/usr/bin:/bin",
			"HOME":   runRoot + "/home",
			"TMPDIR": runRoot + "/tmp",
		},
		PreparedAt: time.Now().UTC(),
	}
	if err := prepareIsolationDirs(manifest); err != nil {
		return IsolationManifest{}, err
	}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		return IsolationManifest{}, err
	}
	if err := writeIsolationManifest(runRoot, encoded); err != nil {
		return IsolationManifest{}, err
	}
	digest := sha256.Sum256(encoded)
	err = s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO production_isolation (tenant_id, run_id, root, manifest_hash, prepared_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT(tenant_id, run_id) DO UPDATE SET root = excluded.root, manifest_hash = excluded.manifest_hash, prepared_at = excluded.prepared_at", tenantID, runID, runRoot, hex.EncodeToString(digest[:]), manifest.PreparedAt.Unix())
		return err
	})
	if err != nil {
		return IsolationManifest{}, err
	}
	log.Printf("production: isolation prepared tenant=%s run=%s root=%s", tenantID, runID, runRoot)
	return manifest, nil
}
