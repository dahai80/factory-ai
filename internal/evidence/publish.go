package evidence

import (
	"context"
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

// EvidenceInput declares the expected content: the stream plus its length
// and SHA-256. A mismatch quarantines the bytes and fails visible.
type EvidenceInput struct {
	TenantID       string
	ExpectedSHA256 string
	Length         int64
	Content        io.Reader
	HoldRefs       []string
}

// ErrEvidenceCorrupt marks a corrupt existing target or unverifiable
// content; callers must treat the evidence as unavailable, not absent.
var ErrEvidenceCorrupt = errors.New("evidence content corrupt or unverifiable")

func (s *Store) objectsDir() string    { return filepath.Join(s.root, "objects") }
func (s *Store) tmpDir() string        { return filepath.Join(s.root, "tmp") }
func (s *Store) quarantineDir() string { return filepath.Join(s.root, "quarantine") }

func digestPath(root, hex string) string {
	return filepath.Join(root, "objects", hex[:2], hex)
}

// quarantine moves data to the quarantine area and returns the error the
// caller should surface. Quarantine never overwrites a previous entry.
func (s *Store) quarantine(data []byte, reason string) error {
	if err := os.MkdirAll(s.quarantineDir(), 0o700); err != nil {
		return fmt.Errorf("%w: quarantine mkdir: %v", ErrEvidenceCorrupt, err)
	}
	name := fmt.Sprintf("%s-%d-%s", reason, time.Now().UnixNano(), randomSuffix())
	dst := filepath.Join(s.quarantineDir(), name)
	if err := os.WriteFile(dst, data, 0o600); err != nil {
		return fmt.Errorf("%w: quarantine write: %v", ErrEvidenceCorrupt, err)
	}
	log.Printf("evidence: quarantined file=%s reason=%s", dst, reason)
	return fmt.Errorf("%w: %s (quarantined as %s)", ErrEvidenceCorrupt, reason, name)
}

// Publish streams content to an exclusive temp file, verifies declared
// length and SHA-256, fsyncs the file, publishes atomically to the digest
// path without overwrite, fsyncs the parent directory, and only then
// commits the DB reference row (idempotent per tenant+digest) with holds.
func (s *Store) Publish(ctx context.Context, in EvidenceInput) (string, error) {
	if in.TenantID == "" || in.Content == nil {
		return "", fmt.Errorf("%w: tenant and content are required", ErrInvalidInput)
	}
	if in.ExpectedSHA256 == "" || len(in.ExpectedSHA256) != 64 {
		return "", fmt.Errorf("%w: declared sha256 must be 64 hex chars", ErrInvalidInput)
	}
	if _, err := hex.DecodeString(in.ExpectedSHA256); err != nil {
		return "", fmt.Errorf("%w: declared sha256 is not hex", ErrInvalidInput)
	}
	if err := os.MkdirAll(s.tmpDir(), 0o700); err != nil {
		return "", fmt.Errorf("evidence: tmp mkdir: %w", err)
	}
	tmpPath := filepath.Join(s.tmpDir(), fmt.Sprintf("pub-%d-%s.tmp", time.Now().UnixNano(), randomSuffix()))
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", fmt.Errorf("evidence: exclusive tmp create: %w", err)
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), in.Content)
	if err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("evidence: stream content: %w", err)
	}
	if in.Length >= 0 && n != in.Length {
		_ = f.Close()
		data, _ := os.ReadFile(tmpPath)
		_ = os.Remove(tmpPath)
		return "", s.quarantine(data, fmt.Sprintf("length-mismatch-declared-%d-actual-%d", in.Length, n))
	}
	if in.Length < 0 {
		_ = f.Close()
		data, _ := os.ReadFile(tmpPath)
		_ = os.Remove(tmpPath)
		return "", s.quarantine(data, "length-mismatch-negative")
	}
	got := hex.EncodeToString(h.Sum(nil))
	if got != in.ExpectedSHA256 {
		_ = f.Close()
		data, _ := os.ReadFile(tmpPath)
		_ = os.Remove(tmpPath)
		return "", s.quarantine(data, "sha-mismatch")
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("evidence: fsync tmp: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("evidence: close tmp: %w", err)
	}

	dst := digestPath(s.root, got)
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("evidence: object dir mkdir: %w", err)
	}
	// Publish loop: verify-then-link, and on a lost link race (EEXIST) the
	// bytes that appeared at the digest path are re-verified before any DB
	// reference commits. Never overwrites; corrupt bytes are quarantined
	// away so a retry can publish the good content.
	for attempt := 0; attempt < 3; attempt++ {
		err := s.verifyExistingTarget(dst, got)
		if errors.Is(err, os.ErrNotExist) {
			// Atomic no-overwrite publication: link fails with EEXIST if a
			// concurrent writer won the race; rename would overwrite.
			if lerr := os.Link(tmpPath, dst); lerr != nil {
				if errors.Is(lerr, os.ErrExist) {
					continue
				}
				_ = os.Remove(tmpPath)
				return "", fmt.Errorf("evidence: publish link: %w", lerr)
			}
			_ = os.Remove(tmpPath)
			if err := syncDir(filepath.Dir(dst)); err != nil {
				return "", err
			}
			if err := syncDir(s.objectsDir()); err != nil {
				return "", err
			}
			log.Printf("evidence: published tenant=%s sha256=%s length=%d", in.TenantID, got, n)
			return s.commitReference(ctx, in, got)
		}
		if err != nil {
			_ = os.Remove(tmpPath)
			return "", err
		}
		_ = os.Remove(tmpPath)
		return s.commitReference(ctx, in, got)
	}
	return "", fmt.Errorf("evidence: publish race did not settle for sha256=%s", got)
}

// verifyExistingTarget re-verifies the bytes currently at the digest path.
// Verified target: nil. Missing target: os.ErrNotExist. Corrupt target:
// quarantined, cleared for retry, ErrEvidenceCorrupt.
func (s *Store) verifyExistingTarget(dst, hexDigest string) error {
	existing, err := os.ReadFile(dst)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(existing)
	if hex.EncodeToString(sum[:]) != hexDigest {
		qerr := s.quarantine(existing, "corrupt-existing-target")
		_ = os.Remove(dst)
		_ = syncDir(filepath.Dir(dst))
		return qerr
	}
	return nil
}

// commitReference inserts the evidence_object row and holds in one write
// transaction. Republishing the same digest is idempotent.
func (s *Store) commitReference(ctx context.Context, in EvidenceInput, hexDigest string) (string, error) {
	ref := "sha256:" + hexDigest
	rel, _ := filepath.Rel(s.root, digestPath(s.root, hexDigest))
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO evidence_object (tenant_id, sha256, length, rel_path, published_at, purged_at) VALUES (?, ?, ?, ?, ?, 0) ON CONFLICT (tenant_id, sha256) DO NOTHING", in.TenantID, hexDigest, in.Length, rel, time.Now().Unix())
		if err != nil {
			return fmt.Errorf("evidence: reference insert: %w", err)
		}
		for _, hold := range in.HoldRefs {
			if hold == "" {
				continue
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO evidence_hold (tenant_id, sha256, hold_ref, created_at) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING", in.TenantID, hexDigest, hold, time.Now().Unix()); err != nil {
				return fmt.Errorf("evidence: hold insert: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return ref, nil
}

// syncDir fsyncs a directory so a rename/create survives a crash.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("evidence: open dir for fsync: %w", err)
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return fmt.Errorf("evidence: fsync dir: %w", err)
	}
	return d.Close()
}

func randomSuffix() string {
	var b [8]byte
	if _, err := crand.Read(b[:]); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}
