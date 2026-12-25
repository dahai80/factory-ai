package compliance

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
)

var (
	zipMagic  = []byte("PK\x03\x04")
	gzipMagic = []byte("\x1f\x8b")
	tarMagic  = []byte("ustar")
)

// readLimited reads content with the shared cumulative byte budget. Content
// is processed in memory only; nothing is ever extracted to host paths.
func (sc *Scanner) readLimited(st *scanState, r io.Reader, name string) ([]byte, error) {
	if r == nil {
		return nil, nil
	}
	remaining := sc.Limits.MaxBytes - st.usedBytes
	if remaining <= 0 {
		st.add(finding{RuleID: "archive-size-limit", FieldPath: name, Digest: contentDigest([]byte("size"))}, 1)
		return nil, errBudgetExhausted{name}
	}
	data, err := io.ReadAll(io.LimitReader(r, remaining+1))
	if c, ok := r.(io.Closer); ok {
		_ = c.Close()
	}
	if err != nil {
		// Unreadable content blocks; the caller turns this into a block
		// finding via errBudgetExhausted wrapper only for budget issues.
		return nil, fmt.Errorf("compliance: read %s: %w", name, err)
	}
	if int64(len(data)) > remaining {
		st.add(finding{RuleID: "archive-size-limit", FieldPath: name, Digest: contentDigest([]byte("size"))}, 1)
		return nil, errBudgetExhausted{name}
	}
	st.usedBytes += int64(len(data))
	return data, nil
}

type errBudgetExhausted struct{ name string }

func (e errBudgetExhausted) Error() string {
	return fmt.Sprintf("compliance: byte budget exhausted at %s", e.name)
}

// scanFile classifies one file's bytes and applies the file-name rules and
// content rules. depth starts at 1 for the outer package level.
func (sc *Scanner) scanFile(st *scanState, name string, data []byte, depth int, sow bool) {
	sc.checkName(st, name, data)
	switch {
	case bytes.HasPrefix(data, zipMagic):
		sc.scanZip(st, name, data, depth, sow)
	case bytes.HasPrefix(data, gzipMagic):
		sc.scanGzip(st, name, data, depth, sow)
	case len(data) >= 262 && bytes.Equal(data[257:262], tarMagic):
		sc.scanTar(st, name, data, depth, sow)
	default:
		if isBinary(data) {
			st.add(finding{RuleID: "unknown-format", FieldPath: name, Digest: contentDigest([]byte(name))}, 1)
			return
		}
		sc.scanContent(st, name, data)
	}
}

// isBinary reports content that no parser in the ruleset can inspect:
// NUL bytes or a dominant share of non-printable control bytes block as an
// unknown format rather than passing silently.
func isBinary(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	control := 0
	for _, b := range data {
		if b == 0 {
			return true
		}
		if b < 0x09 || (b > 0x0d && b < 0x20 && b != 0x1b) {
			control++
		}
	}
	return float64(control)/float64(len(data)) > 0.05
}

func hasRule(st *scanState, rule string) bool {
	for _, f := range st.blocks {
		if f.RuleID == rule {
			return true
		}
	}
	return false
}

// checkName applies prohibited-metadata and .env rules to a file name.
func (sc *Scanner) checkName(st *scanState, name string, data []byte) {
	base := path.Base(name)
	segs := strings.Split(name, "/")
	for _, seg := range segs {
		switch {
		case seg == ".git":
			st.add(finding{RuleID: "prohibited-metadata", FieldPath: name, Digest: contentDigest([]byte(name))}, 1)
		case seg == "__MACOSX" || seg == "__pycache__":
			st.add(finding{RuleID: "prohibited-metadata", FieldPath: name, Digest: contentDigest([]byte(name))}, 1)
		}
	}
	switch {
	case base == ".DS_Store" || strings.HasSuffix(base, ".pyc") || strings.HasPrefix(base, "._") || strings.HasSuffix(base, ".dSYM"):
		st.add(finding{RuleID: "prohibited-metadata", FieldPath: name, Digest: contentDigest([]byte(name))}, 1)
	}
	if base == ".env" || strings.HasPrefix(base, ".env.") {
		if envExceptionNames[base] {
			sc.checkEnvTemplate(st, name, data)
			return
		}
		st.add(finding{RuleID: "env-file", FieldPath: name, Digest: contentDigest([]byte(name))}, 1)
	}
}

func (sc *Scanner) checkEnvTemplate(st *scanState, name string, data []byte) {
	if data == nil {
		return
	}
	lines := strings.Split(string(data), "\n")
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if !envPlaceholderRe.MatchString(trimmed) {
			st.add(finding{RuleID: "env-file", FieldPath: name, Digest: contentDigest([]byte(trimmed))}, 1)
			return
		}
	}
	// Even allowed templates are scanned for real credential patterns and
	// high-entropy secrets.
	sc.scanContent(st, name, data)
	for _, m := range highEntropyRe.FindAll(data, -1) {
		st.add(finding{RuleID: "env-file", FieldPath: name, Digest: contentDigest(m)}, 1)
	}
}

// scanContent applies the Tier 1 content patterns to readable bytes.
func (sc *Scanner) scanContent(st *scanState, name string, data []byte) {
	for _, p := range sc.contentPatterns {
		for _, loc := range p.re.FindAllIndex(data, -1) {
			start := loc[0]
			end := loc[1]
			if end-start > 256 {
				end = start + 256
			}
			st.add(finding{RuleID: p.ruleID, FieldPath: name, Digest: contentDigest(data[start:end])}, 1)
		}
	}
}

func (sc *Scanner) depthOK(st *scanState, name string, depth int, sow bool) bool {
	if depth+1 <= sc.Limits.MaxDepth {
		return true
	}
	// Only a SOW-declared licensed test fixture archive may add exactly one
	// approved layer beyond the default depth.
	if sow && depth+1 == sc.Limits.MaxDepth+1 {
		return true
	}
	st.add(finding{RuleID: "archive-depth-limit", FieldPath: name, Digest: contentDigest([]byte(name))}, 1)
	return false
}

// scanZip streams a zip in memory. Encrypted or unreadable archives block.
func (sc *Scanner) scanZip(st *scanState, name string, data []byte, depth int, sow bool) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		st.add(finding{RuleID: "archive-encrypted", FieldPath: name, Digest: contentDigest([]byte("unreadable"))}, 1)
		return
	}
	seen := map[string]bool{}
	for _, f := range zr.File {
		st.entries++
		if st.entries > sc.Limits.MaxEntries {
			st.add(finding{RuleID: "archive-entry-limit", FieldPath: name, Digest: contentDigest([]byte("entries"))}, 1)
			return
		}
		if f.Flags&0x1 != 0 {
			st.add(finding{RuleID: "archive-encrypted", FieldPath: name + "/" + f.Name, Digest: contentDigest([]byte(f.Name))}, 1)
			return
		}
		if err := sc.checkEntryName(st, name, f.Name, seen); err != nil {
			return
		}
		if f.Mode()&os.ModeSymlink != 0 {
			st.add(finding{RuleID: "archive-link", FieldPath: name + "/" + f.Name, Digest: contentDigest([]byte(f.Name))}, 1)
			return
		}
		if strings.HasSuffix(f.Name, "/") {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			st.add(finding{RuleID: "archive-encrypted", FieldPath: name + "/" + f.Name, Digest: contentDigest([]byte(f.Name))}, 1)
			return
		}
		inner, err := sc.readLimited(st, rc, name+"/"+f.Name)
		if err != nil {
			if _, ok := err.(errBudgetExhausted); ok {
				return
			}
			st.add(finding{RuleID: "archive-encrypted", FieldPath: name + "/" + f.Name, Digest: contentDigest([]byte(f.Name))}, 1)
			return
		}
		sc.scanInner(st, name+"/"+f.Name, inner, depth, sow)
	}
}

// checkEntryName blocks traversal and duplicate normalized names.
func (sc *Scanner) checkEntryName(st *scanState, pkg, entry string, seen map[string]bool) error {
	cleaned := path.Clean("/" + entry)
	if path.Clean(entry) == ".." || strings.HasPrefix(path.Clean(entry), "../") || strings.Contains(entry, "\x00") {
		st.add(finding{RuleID: "archive-path-traversal", FieldPath: pkg + "/" + entry, Digest: contentDigest([]byte(entry))}, 1)
		return fmt.Errorf("traversal")
	}
	key := strings.ToLower(strings.TrimPrefix(cleaned, "/"))
	if seen[key] {
		st.add(finding{RuleID: "archive-duplicate-entry", FieldPath: pkg + "/" + entry, Digest: contentDigest([]byte(entry))}, 1)
		return fmt.Errorf("duplicate")
	}
	seen[key] = true
	return nil
}

// scanTar streams a tar in memory; links and special files block.
func (sc *Scanner) scanTar(st *scanState, name string, data []byte, depth int, sow bool) {
	tr := tar.NewReader(bytes.NewReader(data))
	seen := map[string]bool{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return
		}
		if err != nil {
			st.add(finding{RuleID: "archive-encrypted", FieldPath: name, Digest: contentDigest([]byte("unreadable"))}, 1)
			return
		}
		st.entries++
		if st.entries > sc.Limits.MaxEntries {
			st.add(finding{RuleID: "archive-entry-limit", FieldPath: name, Digest: contentDigest([]byte("entries"))}, 1)
			return
		}
		switch hdr.Typeflag {
		case tar.TypeSymlink, tar.TypeLink:
			st.add(finding{RuleID: "archive-link", FieldPath: name + "/" + hdr.Name, Digest: contentDigest([]byte(hdr.Name))}, 1)
			return
		case tar.TypeChar, tar.TypeBlock, tar.TypeFifo:
			st.add(finding{RuleID: "archive-special-file", FieldPath: name + "/" + hdr.Name, Digest: contentDigest([]byte(hdr.Name))}, 1)
			return
		case tar.TypeReg, tar.TypeDir, tar.TypeXHeader, tar.TypeGNUSparse:
		default:
			st.add(finding{RuleID: "archive-special-file", FieldPath: name + "/" + hdr.Name, Digest: contentDigest([]byte(hdr.Name))}, 1)
			return
		}
		if err := sc.checkEntryName(st, name, hdr.Name, seen); err != nil {
			return
		}
		if hdr.Typeflag == tar.TypeDir {
			continue
		}
		inner, err := sc.readLimited(st, tr, name+"/"+hdr.Name)
		if err != nil {
			if _, ok := err.(errBudgetExhausted); ok {
				return
			}
			st.add(finding{RuleID: "archive-encrypted", FieldPath: name + "/" + hdr.Name, Digest: contentDigest([]byte(hdr.Name))}, 1)
			return
		}
		sc.scanInner(st, name+"/"+hdr.Name, inner, depth, sow)
	}
}

// scanGzip allows a single-stream gzip only when SOW-declared; multi-stream
// or unknown trailing data blocks.
func (sc *Scanner) scanGzip(st *scanState, name string, data []byte, depth int, sow bool) {
	cr := bytes.NewReader(data)
	zr, err := gzip.NewReader(cr)
	if err != nil {
		st.add(finding{RuleID: "unknown-format", FieldPath: name, Digest: contentDigest([]byte(name))}, 1)
		return
	}
	zr.Multistream(false)
	// The decompressed stream shares the cumulative byte budget: read at
	// most remaining+1 and block on overshoot (超限即停), never scan a
	// silently truncated member.
	remaining := sc.Limits.MaxBytes - st.usedBytes
	if remaining < 0 {
		remaining = 0
	}
	inner, err := io.ReadAll(io.LimitReader(zr, remaining+1))
	if err != nil {
		st.add(finding{RuleID: "unknown-format", FieldPath: name, Digest: contentDigest([]byte("gz-read"))}, 1)
		return
	}
	if int64(len(inner)) > remaining {
		st.add(finding{RuleID: "archive-size-limit", FieldPath: name, Digest: contentDigest([]byte(name))}, 1)
		return
	}
	st.usedBytes += int64(len(inner))
	// Anything after the first member — a second stream or trailing
	// garbage — is not a verifiable single-member archive: block.
	var tail [1]byte
	if n, _ := io.ReadFull(cr, tail[:]); n == 1 {
		st.add(finding{RuleID: "unknown-format", FieldPath: name, Digest: contentDigest([]byte("gz-trailing"))}, 1)
		return
	}
	// Decompressing a gzip always consumes one depth layer.
	if !sc.depthOK(st, name, depth, sow) {
		return
	}
	sc.scanFile(st, name+"!inner", inner, depth+1, false)
}

// scanInner inspects decompressed bytes. Only nested containers consume an
// extra depth level; plain entries inside a package are scanned in place.
func (sc *Scanner) scanInner(st *scanState, name string, inner []byte, depth int, sow bool) {
	if !isContainer(inner) {
		sc.checkName(st, name, inner)
		if isBinary(inner) {
			st.add(finding{RuleID: "unknown-format", FieldPath: name, Digest: contentDigest([]byte(name))}, 1)
			return
		}
		sc.scanContent(st, name, inner)
		return
	}
	if !sc.depthOK(st, name, depth, sow) {
		return
	}
	sc.scanFile(st, name+"!inner", inner, depth+1, false)
}

func isContainer(data []byte) bool {
	return bytes.HasPrefix(data, zipMagic) ||
		bytes.HasPrefix(data, gzipMagic) ||
		(len(data) >= 262 && bytes.Equal(data[257:262], tarMagic))
}
