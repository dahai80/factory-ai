package rpc

import (
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/dahai80/factory-ai/internal/config"
)

// nowRFC3339 is the shared timestamp form for rule events.
func nowRFC3339() string {
	return time.Now().UTC().Format(time.RFC3339)
}

// inductionMinLabels is the minimum labeled feedback rows before induction
// produces anything: below it the operator gets empty rules, never
// speculative output from two data points.
const inductionMinLabels = 3

// inductionCap bounds one proposal to the strongest 5 rules.
const inductionCap = 5

// inducedRule is one proposed selection rule with its label evidence.
type inducedRule struct {
	Field         string `json:"field"`
	Matches       string `json:"matches"`
	MatchedAccept int    `json:"matched_accept"`
	MatchedReject int    `json:"matched_reject"`
}

// sourceRulesPropose induces candidate selection rules from the operator's
// labeled feedback snapshots (source_feedback) for one email source.
// Deterministic substring induction — no model: lowercase subject tokens
// (≥2 chars, split on non-alphanumerics), the sender full address, and the
// sender domain are candidates; a candidate qualifies when it appears in ≥2
// accepted snapshots and in zero rejected ones. Top 5 by accepted count.
// Fewer than 3 labeled rows total returns empty rules.
func (s *Service) sourceRulesPropose(params json.RawMessage) (any, error) {
	var p struct {
		Source string `json:"source"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.Source == "" {
		return nil, invalidParam("source.rules.propose: source must not be empty")
	}
	src, ok := s.cfg.Sources[p.Source]
	if !ok {
		return nil, invalidParam("source.rules.propose: unknown source %q", p.Source)
	}
	if src.Kind != "email" {
		return nil, invalidParam("source.rules.propose: source %q is kind %q, rules apply to email sources only", p.Source, src.Kind)
	}
	rows, err := s.st.DB().Query(
		"SELECT decision, subject, from_addr FROM source_feedback WHERE source = ? ORDER BY rowid", p.Source)
	if err != nil {
		return nil, fmt.Errorf("source.rules.propose: read feedback: %w", err)
	}
	defer rows.Close()
	var labeledRows []labeledRow
	var nAccept, nReject int
	for rows.Next() {
		var l labeledRow
		if err := rows.Scan(&l.decision, &l.subject, &l.fromAddr); err != nil {
			return nil, fmt.Errorf("source.rules.propose: scan feedback: %w", err)
		}
		labeledRows = append(labeledRows, l)
		switch l.decision {
		case "accept":
			nAccept++
		case "reject":
			nReject++
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("source.rules.propose: read feedback: %w", err)
	}
	rules := []inducedRule{}
	if nAccept+nReject >= inductionMinLabels {
		rules = induceRules(labeledRows)
	}
	log.Printf("rpc: source.rules.propose source=%s accept=%d reject=%d rules=%d", p.Source, nAccept, nReject, len(rules))
	return map[string]any{
		"source": p.Source,
		"rules":  rules,
		"based_on": map[string]int{
			"accept": nAccept, "reject": nReject,
		},
	}, nil
}

// labeledRow is one feedback snapshot as induction reads it.
type labeledRow struct {
	decision string
	subject  string
	fromAddr string
}

// candidate is one induction candidate with its label counts.
type candidate struct {
	field         string
	matches       string
	matchedAccept int
	matchedReject int
}

// induceRules runs the deterministic induction over labeled snapshots.
func induceRules(rows []labeledRow) []inducedRule {
	cands := map[string]*candidate{}
	add := func(field, matches, decision string) {
		key := field + "\x00" + matches
		c, ok := cands[key]
		if !ok {
			c = &candidate{field: field, matches: matches}
			cands[key] = c
		}
		switch decision {
		case "accept":
			c.matchedAccept++
		case "reject":
			c.matchedReject++
		}
	}
	for _, l := range rows {
		// Dedupe tokens per row: a token repeated in one subject is ONE
		// labeled observation, not one per occurrence.
		seen := map[string]bool{}
		for _, tok := range subjectTokens(l.subject) {
			if seen[tok] {
				continue
			}
			seen[tok] = true
			add("subject", tok, l.decision)
		}
		addr := strings.ToLower(strings.TrimSpace(l.fromAddr))
		if addr != "" {
			add("from", addr, l.decision)
			if at := strings.LastIndex(addr, "@"); at >= 0 && at+1 < len(addr) {
				add("from", addr[at+1:], l.decision)
			}
		}
	}
	qualified := make([]*candidate, 0, len(cands))
	for _, c := range cands {
		if c.matchedAccept >= 2 && c.matchedReject == 0 {
			qualified = append(qualified, c)
		}
	}
	sort.Slice(qualified, func(i, j int) bool {
		if qualified[i].matchedAccept != qualified[j].matchedAccept {
			return qualified[i].matchedAccept > qualified[j].matchedAccept
		}
		return qualified[i].matches < qualified[j].matches
	})
	if len(qualified) > inductionCap {
		qualified = qualified[:inductionCap]
	}
	out := make([]inducedRule, 0, len(qualified))
	for _, c := range qualified {
		out = append(out, inducedRule{
			Field: c.field, Matches: c.matches,
			MatchedAccept: c.matchedAccept, MatchedReject: c.matchedReject,
		})
	}
	return out
}

// subjectTokens splits a subject into lowercase candidate tokens: ≥2 chars
// (runes, not bytes — a single CJK rune does not qualify), split on every
// non-alphanumeric rune.
func subjectTokens(subject string) []string {
	lower := strings.ToLower(subject)
	runes := []rune(lower)
	var toks []string
	start := -1
	flush := func(end int) {
		if start >= 0 && end-start >= 2 {
			toks = append(toks, string(runes[start:end]))
		}
		start = -1
	}
	for i, r := range runes {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			if start < 0 {
				start = i
			}
			continue
		}
		flush(i)
	}
	flush(len(runes))
	return toks
}

// sourceRulesApply writes operator-approved rules back to the source yaml
// (plan Task 6): every rule is validated (field ∈ subject|from|body,
// matches trimmed to 1..64 chars), the yaml is rewritten atomically by
// config.SaveSourceRules preserving the rest of the document, the in-memory
// config is refreshed from disk, and the source.rules.updated event is
// appended. An event failure errors while disclosing the rules already
// stand on disk.
func (s *Service) sourceRulesApply(params json.RawMessage) (any, error) {
	var p struct {
		Source string `json:"source"`
		Rules  []struct {
			Field   string `json:"field"`
			Matches string `json:"matches"`
		} `json:"rules"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.Source == "" {
		return nil, invalidParam("source.rules.apply: source must not be empty")
	}
	src, ok := s.cfg.Sources[p.Source]
	if !ok {
		return nil, invalidParam("source.rules.apply: unknown source %q", p.Source)
	}
	if src.Kind != "email" {
		return nil, invalidParam("source.rules.apply: source %q is kind %q, rules apply to email sources only", p.Source, src.Kind)
	}
	validFields := map[string]bool{"subject": true, "from": true, "body": true}
	rules := make([]config.SourceRule, 0, len(p.Rules))
	for i, r := range p.Rules {
		matches := strings.TrimSpace(r.Matches)
		if !validFields[r.Field] {
			return nil, invalidParam("source.rules.apply: rule %d field must be subject, from, or body, got %q", i, r.Field)
		}
		if matches == "" || len(matches) > 64 {
			return nil, invalidParam("source.rules.apply: rule %d matches must be 1..64 chars, got %d", i, len(matches))
		}
		rules = append(rules, config.SourceRule{Field: r.Field, Matches: matches})
	}
	if err := s.saveSourceRules(p.Source, rules); err != nil {
		return nil, err
	}
	log.Printf("rpc: source.rules.apply source=%s rules=%d", p.Source, len(rules))
	return map[string]any{"applied": len(rules)}, nil
}

// saveSourceRules writes the rules block, reloads the single source file
// into the in-memory config, and appends the source.rules.updated event.
// Reload failure errors before any event (the on-disk rules stand; the
// process state is stale only until restart).
func (s *Service) saveSourceRules(source string, rules []config.SourceRule) error {
	if s.configRoot == "" {
		return fmt.Errorf("source.rules.apply: config root not registered (SetConfigRoot)")
	}
	if err := config.SaveSourceRules(s.configRoot, source, rules); err != nil {
		return fmt.Errorf("source.rules.apply: %w", err)
	}
	src, err := config.LoadSource(s.configRoot, source)
	if err != nil {
		return fmt.Errorf("source.rules.apply: rules written but reload failed: %w", err)
	}
	s.cfg.Sources[source] = src
	if _, err := s.evlog.Append(nil, nowRFC3339(), "source.rules.updated", "source", source, map[string]any{
		"rule_count": len(rules),
	}); err != nil {
		return fmt.Errorf("source.rules.apply: rules written and reloaded but the source.rules.updated event failed (rules already stand): %w", err)
	}
	return nil
}
