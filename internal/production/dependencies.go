package production

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

// DependencyEntry is one locked dependency of a build version.
type DependencyEntry struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Origin  string `json:"origin"`
	SHA256  string `json:"sha256"`
	Kind    string `json:"kind"`
	Bytes   int64  `json:"bytes"`
}

// DependencyLockRequest freezes the dependency lock for one build version.
type DependencyLockRequest struct {
	Identity Identity
	Entries  []DependencyEntry
	Now      time.Time
}

// MaxDeclaredFiles and MaxDeclaredBytes bound the declared submitted files;
// caches and build outputs are classified separately via Kind.
const (
	MaxDeclaredFiles = 500
	MaxDeclaredBytes = 200 * 1024 * 1024
)

// LockDependencies verifies and freezes the dependency lock for a build
// version: origins must be approved, hashes well-formed, declared volume
// within limits, and the lock is immutable once written.
func (s *Service) LockDependencies(ctx context.Context, req DependencyLockRequest) error {
	declared := 0
	var declaredBytes int64
	for _, entry := range req.Entries {
		if entry.Name == "" || entry.Version == "" {
			return ErrRegistrationInvalid
		}
		if err := s.CheckOrigin(entry.Origin); err != nil {
			return err
		}
		if !hashPattern.MatchString(entry.SHA256) {
			return fmt.Errorf("%w: dependency %s has malformed sha256", ErrRegistrationInvalid, entry.Name)
		}
		if entry.Kind != "declared" && entry.Kind != "cache" && entry.Kind != "build_output" {
			return fmt.Errorf("%w: dependency %s has invalid kind %q", ErrRegistrationInvalid, entry.Name, entry.Kind)
		}
		if entry.Bytes < 0 {
			return fmt.Errorf("%w: dependency %s has negative size", ErrRegistrationInvalid, entry.Name)
		}
		if entry.Kind == "declared" {
			declared++
			declaredBytes += entry.Bytes
		}
	}
	if declared > MaxDeclaredFiles {
		return fmt.Errorf("%w: %d declared files exceeds cap %d", ErrDependencyLockConflict, declared, MaxDeclaredFiles)
	}
	if declaredBytes > MaxDeclaredBytes {
		return fmt.Errorf("%w: %d declared bytes exceeds cap %d", ErrDependencyLockConflict, declaredBytes, MaxDeclaredBytes)
	}
	now := req.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		// The lock is frozen: the entry set cannot grow or shrink for this
		// build version — a changed set needs a new linked build version.
		var existingCount int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM production_dependency_lock WHERE tenant_id = ? AND milestone_id = ? AND contract_version = ? AND build_version = ?", req.Identity.TenantID, req.Identity.MilestoneID, req.Identity.ContractVersion, req.Identity.BuildVersion).Scan(&existingCount); err != nil {
			return err
		}
		if existingCount != 0 && existingCount != len(req.Entries) {
			return fmt.Errorf("%w: frozen build version %d locks %d entries, request declares %d", ErrDependencyLockConflict, req.Identity.BuildVersion, existingCount, len(req.Entries))
		}
		for _, entry := range req.Entries {
			var existingOrigin, existingSHA, existingVersion string
			var existingBytes int64
			err := tx.QueryRowContext(ctx, "SELECT origin, sha256, version, bytes FROM production_dependency_lock WHERE tenant_id = ? AND milestone_id = ? AND contract_version = ? AND build_version = ? AND name = ?", req.Identity.TenantID, req.Identity.MilestoneID, req.Identity.ContractVersion, req.Identity.BuildVersion, entry.Name).Scan(&existingOrigin, &existingSHA, &existingVersion, &existingBytes)
			if err == nil {
				if existingOrigin != entry.Origin || existingSHA != entry.SHA256 || existingVersion != entry.Version || existingBytes != entry.Bytes {
					return fmt.Errorf("%w: dependency %s changed for frozen build version %d", ErrDependencyLockConflict, entry.Name, req.Identity.BuildVersion)
				}
				continue
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			_, err = tx.ExecContext(ctx, "INSERT INTO production_dependency_lock (tenant_id, milestone_id, contract_version, build_version, name, version, origin, sha256, kind, bytes, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", req.Identity.TenantID, req.Identity.MilestoneID, req.Identity.ContractVersion, req.Identity.BuildVersion, entry.Name, entry.Version, entry.Origin, entry.SHA256, entry.Kind, entry.Bytes, now.Unix())
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// RecordDependencyAddition counts reviewed dependency additions against the
// milestone cap of two. The cap is keyed by milestone — changing run IDs does
// not reset it; re-adding the identical (name, hash) pair is idempotent.
func (s *Service) RecordDependencyAddition(ctx context.Context, tenantID, milestoneID, runID, name, sha256 string, now time.Time) error {
	if tenantID == "" || milestoneID == "" || runID == "" || name == "" || !hashPattern.MatchString(sha256) {
		return ErrRegistrationInvalid
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var count int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM production_dependency_addition WHERE tenant_id = ? AND milestone_id = ?", tenantID, milestoneID).Scan(&count); err != nil {
			return err
		}
		var existing int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM production_dependency_addition WHERE tenant_id = ? AND milestone_id = ? AND name = ? AND sha256 = ?", tenantID, milestoneID, name, sha256).Scan(&existing); err != nil {
			return err
		}
		if existing == 0 {
			if count >= 2 {
				return fmt.Errorf("%w: milestone=%s already accepted %d additions", ErrDependencyCapExceeded, milestoneID, count)
			}
			_, err := tx.ExecContext(ctx, "INSERT INTO production_dependency_addition (tenant_id, milestone_id, name, sha256, run_id, created_at) VALUES (?, ?, ?, ?, ?, ?)", tenantID, milestoneID, name, sha256, runID, now.UTC().Unix())
			if err != nil {
				return err
			}
			log.Printf("production: dependency addition milestone=%s name=%s count=%d", milestoneID, name, count+1)
		}
		return nil
	})
}

// ScanFinding is one vulnerability finding in a scan snapshot.
type ScanFinding struct {
	ID       string `json:"id"`
	Severity string `json:"severity"`
	Status   string `json:"status"`
}

// ScanSnapshot records one vulnerability scan of a build version using a
// pinned scanner and a separately synced, checksummed, time-bounded database.
type ScanSnapshot struct {
	Identity          Identity      `json:"identity"`
	Scanner           string        `json:"scanner"`
	ScannerVersion    string        `json:"scanner_version"`
	DatabaseChecksum  string        `json:"database_checksum"`
	SyncedAt          time.Time     `json:"synced_at"`
	ExpiresAt         time.Time     `json:"expires_at"`
	OfflineEmptyProof bool          `json:"offline_empty_proof"`
	Findings          []ScanFinding `json:"findings"`
}

func (s ScanSnapshot) complete() bool {
	if s.Scanner == "" || s.ScannerVersion == "" || s.DatabaseChecksum == "" {
		return false
	}
	if s.SyncedAt.IsZero() || s.ExpiresAt.IsZero() || !s.ExpiresAt.After(s.SyncedAt) {
		return false
	}
	// An offline empty scan must be proven before the scanner is used.
	return s.OfflineEmptyProof
}

// RecordScan stores a scan snapshot; incomplete snapshots are rejected.
func (s *Service) RecordScan(ctx context.Context, snapshot ScanSnapshot) error {
	if !snapshot.complete() {
		return fmt.Errorf("%w: snapshot is incomplete or lacks offline empty-scan proof", ErrScanRequired)
	}
	findings, err := json.Marshal(snapshot.Findings)
	if err != nil {
		return err
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO production_dependency_scan (tenant_id, milestone_id, contract_version, build_version, scanner, scanner_version, database_checksum, synced_at, expires_at, offline_empty_proof, findings_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", snapshot.Identity.TenantID, snapshot.Identity.MilestoneID, snapshot.Identity.ContractVersion, snapshot.Identity.BuildVersion, snapshot.Scanner, snapshot.ScannerVersion, snapshot.DatabaseChecksum, snapshot.SyncedAt.UTC().Unix(), snapshot.ExpiresAt.UTC().Unix(), boolToInt(snapshot.OfflineEmptyProof), string(findings), time.Now().UTC().Unix())
		return err
	})
}

// RequireScan blocks on missing, expired, or incomplete scans and on new,
// worsened, prohibited, or unapproved high-risk findings.
func (s *Service) RequireScan(ctx context.Context, identity Identity, now time.Time) error {
	var findingsJSON string
	var expiresAt int64
	err := s.st.ReadDB().QueryRowContext(ctx, "SELECT expires_at, findings_json FROM production_dependency_scan WHERE tenant_id = ? AND milestone_id = ? AND contract_version = ? AND build_version = ? ORDER BY created_at DESC, id DESC LIMIT 1", identity.TenantID, identity.MilestoneID, identity.ContractVersion, identity.BuildVersion).Scan(&expiresAt, &findingsJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: no scan snapshot for build version %d", ErrScanRequired, identity.BuildVersion)
	}
	if err != nil {
		return err
	}
	if !now.Before(time.Unix(expiresAt, 0)) {
		return fmt.Errorf("%w: scan database expired at %d", ErrScanRequired, expiresAt)
	}
	var findings []ScanFinding
	if err := json.Unmarshal([]byte(findingsJSON), &findings); err != nil {
		return fmt.Errorf("%w: malformed findings snapshot", ErrScanRequired)
	}
	for _, finding := range findings {
		if finding.Severity != "high" && finding.Severity != "critical" {
			continue
		}
		if finding.Status == "new" || finding.Status == "worsened" || finding.Status == "prohibited" || finding.Status == "unapproved" {
			return fmt.Errorf("%w: %s severity=%s status=%s", ErrScanFindingBlocked, finding.ID, finding.Severity, finding.Status)
		}
	}
	return nil
}

func boolToInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
