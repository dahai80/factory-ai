package tree

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"strings"
)

const (
	dirPerm  = 0o755
	filePerm = 0o644
)

// Tree owns the on-disk artifact layout under one leads root:
//
//	<leadsRoot>/leads/<lead-id>/raw/<filename>
//	<leadsRoot>/leads/<lead-id>/attachments/<filename>
//	<leadsRoot>/rejected/<lead-id>
//
// The ai-XXXX project directories are layout documentation only here; they
// are created by the lead.New task at project creation, not by Task 5.
// All path inputs (lead ids and filenames) are fail-closed: any value that
// could escape the tree returns an error and nothing is written, moved, or
// sanitized into a different name. Tree does not touch the database.
type Tree struct {
	leadsRoot string
}

// New returns a Tree rooted at leadsRoot. A relative root is resolved to an
// absolute path at construction — every internal operation (containment
// checks, HashFile) requires absolute paths, so storing the root as given
// would make all writes fail after touching disk. The resolved root is
// logged once. An empty root — or one whose absolute resolution fails —
// yields a Tree whose operations all fail closed (nothing can be written
// without a usable root).
func New(leadsRoot string) *Tree {
	if leadsRoot == "" {
		return &Tree{}
	}
	abs, err := filepath.Abs(leadsRoot)
	if err != nil {
		log.Printf("tree: leads root %q cannot be made absolute, failing closed: %v", leadsRoot, err)
		return &Tree{}
	}
	log.Printf("tree: leads root resolved root=%s", abs)
	return &Tree{leadsRoot: abs}
}

// Root returns the absolutized leads root the Tree was constructed with, or
// "" when no usable root exists (empty or unresolvable at construction).
// Callers use this instead of unwinding the undocumented <root>/leads/<id>
// shape of LeadDir.
func (t *Tree) Root() string {
	if !t.ready() {
		return ""
	}
	return t.leadsRoot
}

// SafeName validates one filename as a single safe path segment and returns
// it unchanged when valid. It rejects the empty name, any `/` or `\` path
// separator, any `..` traversal sequence, and any leading `.` (dotfiles and
// the `.` / `..` segments). It never rewrites the input: an invalid name is
// a fail-closed error, not a sanitized substitute. Lead ids are path
// material too, so they run through the same rules via validateSegment.
func SafeName(filename string) (string, error) {
	return validateSegment("filename", filename)
}

// validateSegment applies the SafeName rules to any path segment — filenames
// and lead ids share the same rules since both become path material.
func validateSegment(label, s string) (string, error) {
	if s == "" {
		return "", fmt.Errorf("tree: %s must not be empty", label)
	}
	if strings.Contains(s, "/") || strings.Contains(s, "\\") {
		return "", fmt.Errorf("tree: %s %q contains a path separator", label, s)
	}
	if strings.Contains(s, "..") {
		return "", fmt.Errorf("tree: %s %q contains a traversal sequence", label, s)
	}
	if strings.HasPrefix(s, ".") {
		return "", fmt.Errorf("tree: %s %q has a leading dot", label, s)
	}
	return s, nil
}

// withinDir reports whether target stays inside dir after cleaning — the
// belt-and-braces containment check behind segment validation.
func withinDir(dir, target string) bool {
	rel, err := filepath.Rel(dir, filepath.Clean(target))
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// ready reports whether the Tree has a usable root; all operations fail
// closed without one.
func (t *Tree) ready() bool {
	return t.leadsRoot != ""
}

// leadDir joins the root with a lead id that validateSegment has already
// accepted.
func (t *Tree) leadDir(leadID string) string {
	return filepath.Join(t.leadsRoot, "leads", leadID)
}

// LeadDir returns the filesystem path of one lead directory
// (<leadsRoot>/leads/<lead-id>). It computes the path only — directories are
// created lazily by the write methods. An invalid lead id returns "" (the
// string-only signature cannot carry an error, so callers must treat "" as
// "no such path"); the write methods do their own validation and return
// real errors.
func (t *Tree) LeadDir(leadID string) string {
	if !t.ready() {
		return ""
	}
	if _, err := validateSegment("lead id", leadID); err != nil {
		log.Printf("tree: lead dir rejected lead_id=%q: %v", leadID, err)
		return ""
	}
	return t.leadDir(leadID)
}

// WriteLeadRaw writes one raw artifact for a lead and returns its tree-
// relative path, sha256 hex digest, and size in bytes.
func (t *Tree) WriteLeadRaw(leadID, filename string, data []byte) (string, string, int64, error) {
	return t.writeLeadFile(leadID, "raw", filename, data)
}

// WriteLeadAttachment writes one attachment for a lead; same contract as
// WriteLeadRaw with kind=attachments.
func (t *Tree) WriteLeadAttachment(leadID, filename string, data []byte) (string, string, int64, error) {
	return t.writeLeadFile(leadID, "attachments", filename, data)
}

// writeLeadFile is the shared implementation behind both write entry
// points: validate lead id and filename, refuse a filename that would
// escape the lead directory even after validation, create the target
// directory, write exclusively (an existing artifact is an error, never a
// silent overwrite), hash what landed on disk, and remove the file when
// hashing fails so no unverified artifact survives.
func (t *Tree) writeLeadFile(leadID, kind, filename string, data []byte) (string, string, int64, error) {
	if !t.ready() {
		err := fmt.Errorf("tree: leads root not configured")
		log.Printf("tree: write rejected lead_id=%q file=%q kind=%s: %v", leadID, filename, kind, err)
		return "", "", 0, err
	}
	if _, err := validateSegment("lead id", leadID); err != nil {
		log.Printf("tree: write rejected lead_id=%q file=%q kind=%s: %v", leadID, filename, kind, err)
		return "", "", 0, err
	}
	name, err := SafeName(filename)
	if err != nil {
		log.Printf("tree: write rejected lead_id=%q file=%q kind=%s: %v", leadID, filename, kind, err)
		return "", "", 0, err
	}

	leadDir := t.leadDir(leadID)
	dir := filepath.Join(leadDir, kind)
	target := filepath.Join(dir, name)
	if !withinDir(leadDir, target) {
		err := fmt.Errorf("tree: filename %q would escape lead directory %s", filename, leadDir)
		log.Printf("tree: write rejected lead_id=%q file=%q kind=%s: %v", leadID, filename, kind, err)
		return "", "", 0, err
	}

	if err := os.MkdirAll(dir, dirPerm); err != nil {
		wrapped := fmt.Errorf("tree: create dir %s: %w", dir, err)
		log.Printf("tree: write failed lead_id=%s kind=%s file=%s: %v", leadID, kind, name, wrapped)
		return "", "", 0, wrapped
	}

	f, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, filePerm)
	if err != nil {
		wrapped := fmt.Errorf("tree: create artifact %s: %w", target, err)
		log.Printf("tree: write failed lead_id=%s kind=%s file=%s: %v", leadID, kind, name, wrapped)
		return "", "", 0, wrapped
	}
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil || cerr != nil {
		_ = os.Remove(target)
		wrapped := fmt.Errorf("tree: write artifact %s: write=%v close=%v", target, werr, cerr)
		log.Printf("tree: write failed lead_id=%s kind=%s file=%s: %v", leadID, kind, name, wrapped)
		return "", "", 0, wrapped
	}

	sha, size, err := t.HashFile(target)
	if err != nil {
		_ = os.Remove(target)
		wrapped := fmt.Errorf("tree: hash artifact %s after write: %w", target, err)
		log.Printf("tree: write failed lead_id=%s kind=%s file=%s: %v", leadID, kind, name, wrapped)
		return "", "", 0, wrapped
	}

	relPath := path.Join("leads", leadID, kind, name)
	log.Printf("tree: wrote lead artifact lead_id=%s kind=%s file=%s size=%d sha256=%s path=%s", leadID, kind, name, size, sha, relPath)
	return relPath, sha, size, nil
}

// HashFile streams absPath and returns its lowercase sha256 hex digest and
// size in bytes. The path must be absolute; anything else fails closed.
func (t *Tree) HashFile(absPath string) (string, int64, error) {
	if !filepath.IsAbs(absPath) {
		err := fmt.Errorf("tree: hash path must be absolute: %q", absPath)
		log.Printf("tree: hash failed path=%q: %v", absPath, err)
		return "", 0, err
	}
	f, err := os.Open(absPath)
	if err != nil {
		log.Printf("tree: hash failed path=%s: %v", absPath, err)
		return "", 0, fmt.Errorf("tree: open %s: %w", absPath, err)
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		log.Printf("tree: hash failed path=%s: %v", absPath, err)
		return "", 0, fmt.Errorf("tree: stat %s: %w", absPath, err)
	}
	if fi.IsDir() {
		_ = f.Close()
		err := fmt.Errorf("tree: hash target %s is a directory", absPath)
		log.Printf("tree: hash failed path=%s: %v", absPath, err)
		return "", 0, err
	}
	h := sha256.New()
	size, err := io.Copy(h, f)
	if err != nil {
		_ = f.Close()
		log.Printf("tree: hash failed path=%s: %v", absPath, err)
		return "", 0, fmt.Errorf("tree: hash %s: %w", absPath, err)
	}
	if err := f.Close(); err != nil {
		log.Printf("tree: hash failed path=%s: %v", absPath, err)
		return "", 0, fmt.Errorf("tree: close %s after hash: %w", absPath, err)
	}
	return hex.EncodeToString(h.Sum(nil)), size, nil
}

// MoveToRejected moves <leadsRoot>/leads/<lead-id> to
// <leadsRoot>/rejected/<lead-id>. The move fails closed when the lead id is
// invalid, the lead directory does not exist, or a rejected entry with the
// same id already exists — nothing is ever overwritten or merged.
func (t *Tree) MoveToRejected(leadID string) error {
	if !t.ready() {
		err := fmt.Errorf("tree: leads root not configured")
		log.Printf("tree: move to rejected failed lead_id=%q: %v", leadID, err)
		return err
	}
	if _, err := validateSegment("lead id", leadID); err != nil {
		log.Printf("tree: move to rejected failed lead_id=%q: %v", leadID, err)
		return err
	}
	src := t.leadDir(leadID)
	dstDir := filepath.Join(t.leadsRoot, "rejected")
	dst := filepath.Join(dstDir, leadID)

	if _, err := os.Lstat(src); err != nil {
		wrapped := fmt.Errorf("tree: lead dir %s: %w", src, err)
		log.Printf("tree: move to rejected failed lead_id=%s: %v", leadID, wrapped)
		return wrapped
	}
	if _, err := os.Lstat(dst); err == nil {
		wrapped := fmt.Errorf("tree: rejected destination already exists: %s", dst)
		log.Printf("tree: move to rejected failed lead_id=%s: %v", leadID, wrapped)
		return wrapped
	} else if !os.IsNotExist(err) {
		wrapped := fmt.Errorf("tree: stat rejected destination %s: %w", dst, err)
		log.Printf("tree: move to rejected failed lead_id=%s: %v", leadID, wrapped)
		return wrapped
	}
	if err := os.MkdirAll(dstDir, dirPerm); err != nil {
		wrapped := fmt.Errorf("tree: create rejected dir %s: %w", dstDir, err)
		log.Printf("tree: move to rejected failed lead_id=%s: %v", leadID, wrapped)
		return wrapped
	}
	if err := os.Rename(src, dst); err != nil {
		wrapped := fmt.Errorf("tree: rename %s to %s: %w", src, dst, err)
		log.Printf("tree: move to rejected failed lead_id=%s: %v", leadID, wrapped)
		return wrapped
	}
	log.Printf("tree: moved lead to rejected lead_id=%s from=%s to=%s", leadID, src, dst)
	return nil
}
