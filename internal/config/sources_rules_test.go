package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// seedSourceDir writes a minimal config dir with one email source yaml.
func seedSourceDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "sources"), 0o755); err != nil {
		t.Fatalf("mkdir sources: %v", err)
	}
	doc := `# email source
kind: email
credential: factory-ai-email-imap
host: imap.example.com
username: leads@example.com
folder: INBOX
poll_limit: 20
rules:
  - field: subject
    matches: quotation
`
	if err := os.WriteFile(filepath.Join(dir, "sources", "email.yaml"), []byte(doc), 0o644); err != nil {
		t.Fatalf("write email.yaml: %v", err)
	}
	return dir
}

func readSourceYAML(t *testing.T, dir, source string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "sources", source+".yaml"))
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	return string(data)
}

// TestSaveSourceRulesRoundTrip pins the write-back contract: the rules block
// is replaced atomically, every other key and the leading comment survive,
// and the file re-loads to the identical rules — including yaml-special
// match strings (quotes, colons, hashes) that must round-trip exactly.
func TestSaveSourceRulesRoundTrip(t *testing.T) {
	dir := seedSourceDir(t)
	rules := []SourceRule{
		{Field: "subject", Matches: "报价: #1"},
		{Field: "from", Matches: `say "hi"`},
		{Field: "body", Matches: "acceptance-pack"},
	}
	if err := SaveSourceRules(dir, "email", rules); err != nil {
		t.Fatalf("SaveSourceRules: %v", err)
	}
	var src SourceConfig
	if err := yaml.Unmarshal([]byte(readSourceYAML(t, dir, "email")), &src); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if len(src.Rules) != 3 {
		t.Fatalf("reloaded rules = %d, want 3", len(src.Rules))
	}
	for i, want := range rules {
		if src.Rules[i] != want {
			t.Errorf("rule %d = %+v, want %+v", i, src.Rules[i], want)
		}
	}
	// Non-rules keys + comment survive.
	out := readSourceYAML(t, dir, "email")
	for _, want := range []string{"# email source", "host: imap.example.com", "poll_limit: 20", "credential: factory-ai-email-imap"} {
		if !strings.Contains(out, want) {
			t.Errorf("rewritten yaml lost %q:\n%s", want, out)
		}
	}
	if !strings.Contains(out, "rules:") {
		t.Errorf("rewritten yaml must keep an explicit rules key:\n%s", out)
	}
	// No tmp residue.
	if _, err := os.Stat(filepath.Join(dir, "sources", "email.yaml.tmp")); !os.IsNotExist(err) {
		t.Errorf("tmp file residue: %v", err)
	}
}

// TestSaveSourceRulesEmptyDisables pins the empty-rules contract: an empty
// slice writes an explicit `rules: []` (selection disabled), not a removed
// key.
func TestSaveSourceRulesEmptyDisables(t *testing.T) {
	dir := seedSourceDir(t)
	if err := SaveSourceRules(dir, "email", nil); err != nil {
		t.Fatalf("SaveSourceRules: %v", err)
	}
	var src SourceConfig
	if err := yaml.Unmarshal([]byte(readSourceYAML(t, dir, "email")), &src); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if len(src.Rules) != 0 {
		t.Fatalf("reloaded rules = %d, want 0", len(src.Rules))
	}
	if src.Kind != "email" || src.Host != "imap.example.com" {
		t.Errorf("other keys lost: %+v", src)
	}
}

// TestSaveSourceRulesMissingSourceFails pins fail-closed behavior on an
// unknown source file.
func TestSaveSourceRulesMissingSourceFails(t *testing.T) {
	dir := seedSourceDir(t)
	if err := SaveSourceRules(dir, "nope", []SourceRule{{Field: "subject", Matches: "x"}}); err == nil {
		t.Fatalf("missing source file must fail")
	}
}
