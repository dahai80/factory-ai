package tree

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// helloWorldSHA256 pins the sha256 algorithm with the standard "hello world"
// test vector so a wrong hash implementation cannot pass by coincidence.
const helloWorldSHA256 = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"

func newTestTree(t *testing.T) (*Tree, string) {
	t.Helper()
	root := t.TempDir()
	return New(root), root
}

func mustHex(t *testing.T, data []byte) string {
	t.Helper()
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestWriteLeadRawOK(t *testing.T) {
	tr, root := newTestTree(t)
	data := []byte("hello lead body")

	rel, sha, size, err := tr.WriteLeadRaw("lead-001", "body.eml", data)
	if err != nil {
		t.Fatalf("WriteLeadRaw: %v", err)
	}
	if rel != "leads/lead-001/raw/body.eml" {
		t.Fatalf("relPath = %q, want %q", rel, "leads/lead-001/raw/body.eml")
	}
	if size != int64(len(data)) {
		t.Fatalf("size = %d, want %d", size, len(data))
	}
	if sha != mustHex(t, data) {
		t.Fatalf("sha256 = %s, want %s", sha, mustHex(t, data))
	}
	if len(sha) != 64 || sha != strings.ToLower(sha) {
		t.Fatalf("sha256 %q is not 64 lowercase hex chars", sha)
	}
	content, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("read written artifact: %v", err)
	}
	if string(content) != string(data) {
		t.Fatalf("artifact content = %q, want %q", content, data)
	}
	if _, err := os.Stat(filepath.Join(root, "leads", "lead-001", "attachments")); !os.IsNotExist(err) {
		t.Fatalf("attachments dir should not exist yet, stat err = %v", err)
	}
}

func TestWriteLeadAttachmentOK(t *testing.T) {
	tr, root := newTestTree(t)
	data := []byte("attachment payload")

	rel, sha, size, err := tr.WriteLeadAttachment("lead-001", "doc final.pdf", data)
	if err != nil {
		t.Fatalf("WriteLeadAttachment: %v", err)
	}
	if rel != "leads/lead-001/attachments/doc final.pdf" {
		t.Fatalf("relPath = %q, want %q", rel, "leads/lead-001/attachments/doc final.pdf")
	}
	if size != int64(len(data)) {
		t.Fatalf("size = %d, want %d", size, len(data))
	}
	if sha != mustHex(t, data) {
		t.Fatalf("sha256 = %s, want %s", sha, mustHex(t, data))
	}
	content, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("read written attachment: %v", err)
	}
	if string(content) != string(data) {
		t.Fatalf("attachment content = %q, want %q", content, data)
	}
}

func TestSafeName(t *testing.T) {
	bad := []string{
		"",
		"../x",
		"a/b",
		`a\b`,
		"..",
		".",
		".hidden",
		"a..b",
		"..x",
		"...",
	}
	for _, name := range bad {
		got, err := SafeName(name)
		if err == nil {
			t.Errorf("SafeName(%q) = %q, want error", name, got)
		}
	}
	good := []string{"body.eml", "doc final.pdf", "IMG_0001.HEIC", "report-v2"}
	for _, name := range good {
		got, err := SafeName(name)
		if err != nil {
			t.Errorf("SafeName(%q): unexpected error %v", name, err)
			continue
		}
		if got != name {
			t.Errorf("SafeName(%q) = %q, must return input unchanged", name, got)
		}
	}
}

func TestWriteLeadRejectsBadInput(t *testing.T) {
	tr, root := newTestTree(t)
	cases := []struct{ leadID, filename string }{
		{"lead-001", "../x"},
		{"lead-001", "/etc/passwd"},
		{"lead-001", ".."},
		{"lead-001", ".hidden"},
		{"lead-001", ""},
		{"", "body.eml"},
		{"../escape", "body.eml"},
		{"lead/001", "body.eml"},
		{"..\\escape", "body.eml"},
	}
	for _, tc := range cases {
		if _, _, _, err := tr.WriteLeadRaw(tc.leadID, tc.filename, []byte("x")); err == nil {
			t.Errorf("WriteLeadRaw(lead=%q, file=%q) want error, got nil", tc.leadID, tc.filename)
		}
	}
	if _, _, _, err := tr.WriteLeadAttachment("lead-001", "../x", []byte("x")); err == nil {
		t.Error("WriteLeadAttachment with traversal filename want error, got nil")
	}
	var files []string
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			files = append(files, p)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk tree: %v", err)
	}
	if len(files) != 0 {
		t.Errorf("rejected inputs must not write files, found: %v", files)
	}
}

func TestWriteLeadRejectsOverwrite(t *testing.T) {
	tr, root := newTestTree(t)
	if _, _, _, err := tr.WriteLeadRaw("lead-001", "body.eml", []byte("first")); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if _, _, _, err := tr.WriteLeadRaw("lead-001", "body.eml", []byte("second")); err == nil {
		t.Fatal("second write to same artifact want error, got nil")
	}
	content, err := os.ReadFile(filepath.Join(root, "leads", "lead-001", "raw", "body.eml"))
	if err != nil {
		t.Fatalf("read artifact after rejected overwrite: %v", err)
	}
	if string(content) != "first" {
		t.Fatalf("artifact content = %q, want original %q", content, "first")
	}
}

func TestLeadDir(t *testing.T) {
	tr, root := newTestTree(t)
	want := filepath.Join(root, "leads", "lead-001")
	if got := tr.LeadDir("lead-001"); got != want {
		t.Fatalf("LeadDir = %q, want %q", got, want)
	}
	if got := tr.LeadDir("../x"); got != "" {
		t.Fatalf("LeadDir(traversal id) = %q, want empty", got)
	}
	if got := tr.LeadDir(""); got != "" {
		t.Fatalf("LeadDir(empty id) = %q, want empty", got)
	}
}

func TestMoveToRejectedMovesDir(t *testing.T) {
	tr, root := newTestTree(t)
	if _, _, _, err := tr.WriteLeadRaw("lead-001", "body.eml", []byte("body")); err != nil {
		t.Fatalf("write raw: %v", err)
	}
	if _, _, _, err := tr.WriteLeadAttachment("lead-001", "a.pdf", []byte("att")); err != nil {
		t.Fatalf("write attachment: %v", err)
	}
	if err := tr.MoveToRejected("lead-001"); err != nil {
		t.Fatalf("MoveToRejected: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "leads", "lead-001")); !os.IsNotExist(err) {
		t.Fatalf("leads/lead-001 still present after move, stat err = %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(root, "rejected", "lead-001", "raw", "body.eml"))
	if err != nil {
		t.Fatalf("read moved raw: %v", err)
	}
	if string(raw) != "body" {
		t.Fatalf("moved raw content = %q, want %q", raw, "body")
	}
	att, err := os.ReadFile(filepath.Join(root, "rejected", "lead-001", "attachments", "a.pdf"))
	if err != nil {
		t.Fatalf("read moved attachment: %v", err)
	}
	if string(att) != "att" {
		t.Fatalf("moved attachment content = %q, want %q", att, "att")
	}
}

func TestMoveToRejectedFailsClosed(t *testing.T) {
	tr, root := newTestTree(t)
	if err := tr.MoveToRejected("lead-404"); err == nil {
		t.Error("MoveToRejected on missing lead dir want error, got nil")
	}
	if _, _, _, err := tr.WriteLeadRaw("lead-001", "body.eml", []byte("body")); err != nil {
		t.Fatalf("write raw: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(root, "rejected", "lead-001"), 0o755); err != nil {
		t.Fatalf("pre-create rejected destination: %v", err)
	}
	if err := tr.MoveToRejected("lead-001"); err == nil {
		t.Error("MoveToRejected onto existing rejected destination want error, got nil")
	}
	if _, err := os.Stat(filepath.Join(root, "leads", "lead-001")); err != nil {
		t.Fatalf("lead dir lost on failed move: %v", err)
	}
	if err := tr.MoveToRejected("../x"); err == nil {
		t.Error("MoveToRejected with traversal id want error, got nil")
	}
}

func TestHashFileStable(t *testing.T) {
	tr, root := newTestTree(t)
	p := filepath.Join(root, "hello.txt")
	if err := os.WriteFile(p, []byte("hello world"), 0o644); err != nil {
		t.Fatalf("write test file: %v", err)
	}
	sha1, size1, err := tr.HashFile(p)
	if err != nil {
		t.Fatalf("HashFile: %v", err)
	}
	if sha1 != helloWorldSHA256 {
		t.Fatalf("sha256 = %s, want pinned vector %s", sha1, helloWorldSHA256)
	}
	if size1 != 11 {
		t.Fatalf("size = %d, want 11", size1)
	}
	sha2, size2, err := tr.HashFile(p)
	if err != nil {
		t.Fatalf("HashFile second call: %v", err)
	}
	if sha1 != sha2 || size1 != size2 {
		t.Fatalf("HashFile not stable: (%s,%d) vs (%s,%d)", sha1, size1, sha2, size2)
	}
}

func TestHashFileRejectsBadPaths(t *testing.T) {
	tr, root := newTestTree(t)
	if _, _, err := tr.HashFile("relative/path.txt"); err == nil {
		t.Error("HashFile with relative path want error, got nil")
	}
	if _, _, err := tr.HashFile(filepath.Join(root, "missing.bin")); err == nil {
		t.Error("HashFile on missing file want error, got nil")
	}
	if _, _, err := tr.HashFile(root); err == nil {
		t.Error("HashFile on directory want error, got nil")
	}
}

func TestEmptyRootFailsClosed(t *testing.T) {
	tr := New("")
	if _, _, _, err := tr.WriteLeadRaw("lead-001", "body.eml", []byte("x")); err == nil {
		t.Error("WriteLeadRaw with empty root want error, got nil")
	}
	if err := tr.MoveToRejected("lead-001"); err == nil {
		t.Error("MoveToRejected with empty root want error, got nil")
	}
	if got := tr.LeadDir("lead-001"); got != "" {
		t.Errorf("LeadDir with empty root = %q, want empty", got)
	}
}

func TestNewRelativeRootEndToEnd(t *testing.T) {
	tmp := t.TempDir()
	t.Chdir(tmp)

	tr := New("./data")
	absRoot := filepath.Join(tmp, "data")
	data := []byte("relative root body")

	rel, sha, size, err := tr.WriteLeadRaw("lead-001", "body.eml", data)
	if err != nil {
		t.Fatalf("WriteLeadRaw with relative root: %v", err)
	}
	if rel != "leads/lead-001/raw/body.eml" {
		t.Fatalf("relPath = %q, want %q", rel, "leads/lead-001/raw/body.eml")
	}
	if size != int64(len(data)) {
		t.Fatalf("size = %d, want %d", size, len(data))
	}
	if sha != mustHex(t, data) {
		t.Fatalf("sha256 = %s, want %s", sha, mustHex(t, data))
	}
	content, err := os.ReadFile(filepath.Join(absRoot, "leads", "lead-001", "raw", "body.eml"))
	if err != nil {
		t.Fatalf("read written artifact: %v", err)
	}
	if string(content) != string(data) {
		t.Fatalf("artifact content = %q, want %q", content, data)
	}
	if got := tr.LeadDir("lead-001"); got != filepath.Join(absRoot, "leads", "lead-001") {
		t.Fatalf("LeadDir = %q, want absolute %q", got, filepath.Join(absRoot, "leads", "lead-001"))
	}
	if err := tr.MoveToRejected("lead-001"); err != nil {
		t.Fatalf("MoveToRejected with relative root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(absRoot, "rejected", "lead-001", "raw", "body.eml")); err != nil {
		t.Fatalf("moved artifact after relative-root write: %v", err)
	}
}
