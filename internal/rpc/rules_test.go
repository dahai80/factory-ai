package rpc

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/config"
)

// seedRulesSource registers an email source in the fixture config AND
// writes a matching sources/email.yaml under a temp config root (the
// write-back target), registered via SetConfigRoot.
func seedRulesSource(t *testing.T, f *fixture) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "sources"), 0o755); err != nil {
		t.Fatalf("mkdir sources: %v", err)
	}
	doc := "kind: email\ncredential: factory-ai-email-imap\nhost: imap.example.com\nusername: leads@example.com\nfolder: INBOX\npoll_limit: 20\nrules: []\n"
	if err := os.WriteFile(filepath.Join(dir, "sources", "email.yaml"), []byte(doc), 0o644); err != nil {
		t.Fatalf("write email.yaml: %v", err)
	}
	f.cfg.Sources["email"] = config.SourceConfig{
		Kind: "email", Credential: "factory-ai-email-imap",
		Host: "imap.example.com", Username: "leads@example.com", Folder: "INBOX",
	}
	f.svc.SetConfigRoot(dir)
	return dir
}

// seedFeedback inserts one source_feedback row directly (induction input).
func seedFeedback(t *testing.T, f *fixture, source, ref, decision, subject, fromAddr string) {
	t.Helper()
	_, err := f.st.DB().Exec(
		"INSERT INTO source_feedback (source, external_ref, decision, subject, from_addr, excerpt, decided_at) "+
			"VALUES (?, ?, ?, ?, ?, '', '2026-12-01T00:00:00Z')",
		source, ref, decision, subject, fromAddr)
	if err != nil {
		t.Fatalf("seed feedback %s: %v", ref, err)
	}
}

// TestSubjectTokensRuneCount pins the ≥2-CHAR minimum (runes, not bytes): a
// single CJK rune is 3 bytes but must not qualify as a token, while a
// two-rune CJK run does.
func TestSubjectTokensRuneCount(t *testing.T) {
	if got := subjectTokens("价"); len(got) != 0 {
		t.Errorf("subjectTokens single CJK rune = %v, want none (1 rune < 2 chars)", got)
	}
	if got := subjectTokens("房价"); len(got) != 1 || got[0] != "房价" {
		t.Errorf("subjectTokens two CJK runes = %v, want [房价]", got)
	}
	if got := subjectTokens("价a"); len(got) != 1 || got[0] != "价a" {
		t.Errorf("subjectTokens mixed rune run = %v, want [价a]", got)
	}
}

// TestInduceRulesCountsTokenOncePerRow pins per-row counting: a token
// repeated inside one subject is one labeled observation, so its
// matchedAccept must equal the number of accepting rows containing it.
func TestInduceRulesCountsTokenOncePerRow(t *testing.T) {
	rows := []labeledRow{
		{decision: "accept", subject: "quotation quotation", fromAddr: "a@x.com"},
		{decision: "accept", subject: "quotation", fromAddr: "b@x.com"},
		{decision: "reject", subject: "newsletter", fromAddr: "c@y.io"},
		{decision: "reject", subject: "digest", fromAddr: "d@y.io"},
	}
	for _, r := range induceRules(rows) {
		if r.Matches != "quotation" {
			continue
		}
		if r.MatchedAccept != 2 {
			t.Errorf("quotation matchedAccept = %d, want 2 (deduped per row, not 3 per occurrence)", r.MatchedAccept)
		}
		if r.MatchedReject != 0 {
			t.Errorf("quotation matchedReject = %d, want 0", r.MatchedReject)
		}
		return
	}
	t.Fatalf("candidate quotation missing from induction output")
}

func TestSourceRulesProposeUnderThreeLabelsEmpty(t *testing.T) {
	f := newFixture(t)
	seedRulesSource(t, f)
	seedFeedback(t, f, "email", "<a@x>", "accept", "quotation needed", "a@corp.com")
	seedFeedback(t, f, "email", "<b@x>", "reject", "spam", "b@spam.io")
	res, err := f.svc.sourceRulesPropose(mustJSON(t, map[string]any{"source": "email"}))
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	m := res.(map[string]any)
	if got := len(m["rules"].([]inducedRule)); got != 0 {
		t.Errorf("rules = %d, want 0 under 3 labels (no speculative output)", got)
	}
	based := m["based_on"].(map[string]int)
	if based["accept"] != 1 || based["reject"] != 1 {
		t.Errorf("based_on = %v, want accept=1 reject=1", based)
	}
}

func TestSourceRulesProposePicksDiscriminativeTokens(t *testing.T) {
	f := newFixture(t)
	seedRulesSource(t, f)
	// 2 accepted share "quotation" + "procurement" + the sender addr/domain;
	// 3 rejected share none of them.
	seedFeedback(t, f, "email", "<a1@x>", "accept", "quotation procurement", "leads@corp.com")
	seedFeedback(t, f, "email", "<a2@x>", "accept", "quotation for procurement", "leads@corp.com")
	seedFeedback(t, f, "email", "<r1@x>", "reject", "newsletter", "n@ads.io")
	seedFeedback(t, f, "email", "<r2@x>", "reject", "newsletter weekly", "m@ads.io")
	seedFeedback(t, f, "email", "<r3@x>", "reject", "digest", "z@ads.io")
	res, err := f.svc.sourceRulesPropose(mustJSON(t, map[string]any{"source": "email"}))
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	rules := res.(map[string]any)["rules"].([]inducedRule)
	if len(rules) == 0 {
		t.Fatalf("rules empty, want the discriminative candidates")
	}
	byMatches := map[string]inducedRule{}
	for _, r := range rules {
		byMatches[r.Matches] = r
	}
	for _, want := range []string{"quotation", "procurement", "corp.com", "leads@corp.com"} {
		r, ok := byMatches[want]
		if !ok {
			t.Errorf("candidate %q missing from %v", want, rules)
			continue
		}
		if r.MatchedAccept < 2 || r.MatchedReject != 0 {
			t.Errorf("candidate %q = accept %d reject %d, want >=2/0", want, r.MatchedAccept, r.MatchedReject)
		}
	}
	// Shared tokens (newsletter appears accept-side? no — but "for" appears
	// in one accept only) must not qualify at >=2 accepts; verify no rule
	// matched both sides.
	for _, r := range rules {
		if r.MatchedReject > 0 {
			t.Errorf("rule %q matched rejects: %+v", r.Matches, r)
		}
	}
}

func TestSourceRulesProposeValidatesSource(t *testing.T) {
	f := newFixture(t)
	cases := []struct {
		name   string
		params map[string]any
	}{
		{"unknown source", map[string]any{"source": "nope"}},
		{"empty source", map[string]any{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.svc.sourceRulesPropose(mustJSON(t, tc.params))
			var re *rpcError
			if !errors.As(err, &re) || re.code != codeInvalidParam {
				t.Fatalf("want -32602, got %v", err)
			}
		})
	}
	// Non-email source.
	f.cfg.Sources["manual"] = config.SourceConfig{Kind: "manual"}
	if _, err := f.svc.sourceRulesPropose(mustJSON(t, map[string]any{"source": "manual"})); err == nil {
		t.Fatalf("non-email propose must fail")
	} else {
		var re *rpcError
		if !errors.As(err, &re) || re.code != codeInvalidParam {
			t.Fatalf("non-email propose want -32602, got %v", err)
		}
	}
}

func TestSourceRulesApplyRoundTrip(t *testing.T) {
	f := newFixture(t)
	dir := seedRulesSource(t, f)
	rules := []map[string]any{
		{"field": "subject", "matches": "报价: #1"},
		{"field": "from", "matches": " corp.com "},
	}
	res, err := f.svc.sourceRulesApply(mustJSON(t, map[string]any{"source": "email", "rules": rules}))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res.(map[string]any)["applied"] != 2 {
		t.Fatalf("applied = %v, want 2", res)
	}
	// Disk: file re-decodes to the identical rules (trimmed matches).
	loaded, err := config.LoadSource(dir, "email")
	if err != nil {
		t.Fatalf("reload source: %v", err)
	}
	if len(loaded.Rules) != 2 ||
		loaded.Rules[0].Field != "subject" || loaded.Rules[0].Matches != "报价: #1" ||
		loaded.Rules[1].Field != "from" || loaded.Rules[1].Matches != "corp.com" {
		t.Fatalf("reloaded rules = %+v", loaded.Rules)
	}
	// In-memory config refreshed.
	if got := f.cfg.Sources["email"].Rules; len(got) != 2 || got[1].Matches != "corp.com" {
		t.Errorf("in-memory rules = %+v, want refreshed from disk", got)
	}
	// Event appended.
	if got := eventTypes(t, f.evlog, "source", "email"); !contains(got, "source.rules.updated") {
		t.Errorf("events = %v, want source.rules.updated", got)
	}
	// tmp residue absent.
	if _, err := os.Stat(filepath.Join(dir, "sources", "email.yaml.tmp")); !os.IsNotExist(err) {
		t.Errorf("tmp residue: %v", err)
	}
}

func TestSourceRulesApplyValidates(t *testing.T) {
	f := newFixture(t)
	dir := seedRulesSource(t, f)
	cases := []struct {
		name  string
		rules []map[string]any
	}{
		{"bad field", []map[string]any{{"field": "sender", "matches": "x"}}},
		{"empty matches", []map[string]any{{"field": "subject", "matches": "   "}}},
		{"oversize matches", []map[string]any{{"field": "subject", "matches": strings.Repeat("x", 65)}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.svc.sourceRulesApply(mustJSON(t, map[string]any{"source": "email", "rules": tc.rules}))
			var re *rpcError
			if !errors.As(err, &re) || re.code != codeInvalidParam {
				t.Fatalf("want -32602, got %v", err)
			}
		})
	}
	// Non-email source refused.
	f.cfg.Sources["upload"] = config.SourceConfig{Kind: "upload"}
	_, err := f.svc.sourceRulesApply(mustJSON(t, map[string]any{
		"source": "upload", "rules": []map[string]any{{"field": "subject", "matches": "x"}},
	}))
	var re *rpcError
	if !errors.As(err, &re) || re.code != codeInvalidParam {
		t.Fatalf("non-email apply want -32602, got %v", err)
	}
	// Nothing written on refusal.
	var n int
	if err := f.st.DB().QueryRow("SELECT COUNT(*) FROM events WHERE type = 'source.rules.updated'").Scan(&n); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if n != 0 {
		t.Errorf("refused applies wrote %d events, want 0", n)
	}
	_ = dir
}
