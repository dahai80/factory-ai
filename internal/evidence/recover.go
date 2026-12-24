package evidence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// RecoveryReport distinguishes the outcomes contract 01/02 require:
//   - RemovedOrphans: unreferenced, unheld digest files beyond the grace
//     period (crash between publication and DB reference).
//   - GraceKept: unreferenced orphans still inside the grace period.
//   - UnrecordedLoss: DB-referenced objects whose file is missing or
//     corrupt — fail-visible, the row is kept for audit.
//   - IncompletePurge: purged rows whose file is still present; recovery
//     completes the purge (the file goes, the row stays for audit).
type RecoveryReport struct {
	RemovedOrphans  []string
	GraceKept       []string
	UnrecordedLoss  []string
	IncompletePurge []string
}

// Recover walks the object tree against the DB and reconciles state. It
// never deletes a referenced live object and never removes DB rows.
func (s *Store) Recover(ctx context.Context, now time.Time) (RecoveryReport, error) {
	var report RecoveryReport
	live := map[string]bool{}
	purged := map[string]bool{}

	rows, err := s.st.DB().QueryContext(ctx, "SELECT sha256, purged_at FROM evidence_object")
	if err != nil {
		return report, fmt.Errorf("evidence: recover list rows: %w", err)
	}
	for rows.Next() {
		var sha string
		var purgedAt int64
		if err := rows.Scan(&sha, &purgedAt); err != nil {
			rows.Close()
			return report, err
		}
		if purgedAt > 0 {
			purged[sha] = true
		} else {
			live[sha] = true
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return report, err
	}

	// Referenced rows: missing or corrupt file is unrecorded loss
	// (fail-visible); purged rows with a leftover file complete the purge.
	for sha := range live {
		p := digestPath(s.root, sha)
		data, err := os.ReadFile(p)
		if err != nil {
			report.UnrecordedLoss = append(report.UnrecordedLoss, p)
			log.Printf("evidence: unrecorded loss sha256=%s: %v", sha, err)
			continue
		}
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != sha {
			report.UnrecordedLoss = append(report.UnrecordedLoss, p)
			log.Printf("evidence: corrupt referenced object sha256=%s", sha)
		}
	}
	// A purged row's leftover file is removed only when no live row (any
	// tenant) still references the same digest: the file store dedupes by
	// digest path globally, so another tenant's live object may share it.
	for sha := range purged {
		if live[sha] {
			continue
		}
		p := digestPath(s.root, sha)
		if _, err := os.Stat(p); err == nil {
			if err := os.Remove(p); err != nil {
				return report, fmt.Errorf("evidence: complete purge remove %s: %w", p, err)
			}
			if err := syncDir(filepath.Dir(p)); err != nil {
				return report, err
			}
			report.IncompletePurge = append(report.IncompletePurge, p)
			log.Printf("evidence: completed interrupted purge sha256=%s", sha)
		}
	}

	// Orphan sweep: digest files with no DB row. Holds cannot protect an
	// orphan (holds reference rows, not files), so the grace period is the
	// only guard against deleting bytes mid-publish.
	entries, err := os.ReadDir(filepath.Join(s.objectsDir()))
	if err != nil {
		if os.IsNotExist(err) {
			return report, nil
		}
		return report, fmt.Errorf("evidence: recover read objects: %w", err)
	}
	for _, shard := range entries {
		if !shard.IsDir() || len(shard.Name()) != 2 {
			continue
		}
		shardDir := filepath.Join(s.objectsDir(), shard.Name())
		files, err := os.ReadDir(shardDir)
		if err != nil {
			return report, err
		}
		for _, f := range files {
			if f.IsDir() || len(f.Name()) != 64 {
				continue
			}
			sha := strings.ToLower(f.Name())
			if live[sha] || purged[sha] {
				continue
			}
			p := filepath.Join(shardDir, f.Name())
			info, err := f.Info()
			if err != nil {
				return report, err
			}
			if now.Sub(info.ModTime()) <= GracePeriod {
				report.GraceKept = append(report.GraceKept, p)
				continue
			}
			if err := os.Remove(p); err != nil {
				return report, fmt.Errorf("evidence: remove orphan %s: %w", p, err)
			}
			report.RemovedOrphans = append(report.RemovedOrphans, p)
			log.Printf("evidence: removed orphan sha256=%s age=%s", sha, now.Sub(info.ModTime()).Round(time.Second))
		}
	}
	if err := syncDir(s.objectsDir()); err != nil && os.IsNotExist(err) == false && len(report.RemovedOrphans) > 0 {
		return report, err
	}
	return report, nil
}
