package compliance

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

//go:embed rules_v1.json
var rulesFS embed.FS

type ruleDef struct {
	ID       string `json:"id"`
	Revision int    `json:"revision"`
	Tier     int    `json:"tier"`
}

type ruleset struct {
	Version string             `json:"version"`
	Limits  Limits             `json:"limits"`
	Rules   []ruleDef          `json:"rules"`
	byID    map[string]ruleDef `json:"-"`
}

func loadRuleset(path string) (*ruleset, error) {
	var data []byte
	var err error
	if path == "" {
		data, err = rulesFS.ReadFile("rules_v1.json")
	} else {
		data, err = readFileFromDisk(path)
	}
	if err != nil {
		return nil, fmt.Errorf("compliance: read rules: %w", err)
	}
	rs := &ruleset{}
	if err := json.Unmarshal(data, rs); err != nil {
		return nil, fmt.Errorf("compliance: parse rules: %w", err)
	}
	rs.byID = map[string]ruleDef{}
	for _, r := range rs.Rules {
		rs.byID[r.ID] = r
	}
	return rs, nil
}

// Scanner runs deterministic Tier 1 checks first; the optional model hook can
// only add Tier 2 review prompts.
type Scanner struct {
	Rules       ruleset
	Limits      Limits
	ModelReview ModelReviewFunc

	contentPatterns []contentPattern
}

// NewScanner loads the ruleset. An empty path uses the embedded rules_v1.
func NewScanner(path string) (*Scanner, error) {
	rs, err := loadRuleset(path)
	if err != nil {
		return nil, err
	}
	sc := &Scanner{
		Rules:           *rs,
		Limits:          rs.Limits,
		contentPatterns: compilePatterns(),
	}
	log.Printf("compliance: scanner ready version=%s rules=%d", rs.Version, len(rs.Rules))
	return sc, nil
}

type finding struct {
	RuleID    string
	FieldPath string
	Digest    string
}

type scanState struct {
	blocks    []finding
	reviews   []finding
	seen      map[string]bool
	usedBytes int64
	entries   int
	contents  map[string][]byte
}

func (st *scanState) add(f finding, tier int) {
	key := f.RuleID + "|" + f.FieldPath + "|" + f.Digest
	if st.seen[key] {
		return
	}
	st.seen[key] = true
	if tier == 1 {
		st.blocks = append(st.blocks, f)
	} else {
		st.reviews = append(st.reviews, f)
	}
}

// reviewID hashes rule ID + semantic revision + field path + matched-content
// digest. No random run IDs, no whole-package rules version.
func (sc *Scanner) reviewID(f finding) string {
	rev := 1
	if r, ok := sc.Rules.byID[f.RuleID]; ok {
		rev = r.Revision
	}
	h := sha256.Sum256([]byte(f.RuleID + "|" + strconv.Itoa(rev) + "|" + f.FieldPath + "|" + f.Digest))
	return "cr1:" + hex.EncodeToString(h[:])[:32]
}

func contentDigest(match []byte) string {
	h := sha256.Sum256(match)
	return hex.EncodeToString(h[:])[:16]
}

// Scan runs Tier 1 deterministic checks, then Tier 2. Content problems are
// block verdicts, never errors; only request or context failures error.
func (sc *Scanner) Scan(ctx context.Context, req ScanRequest) (Verdict, error) {
	if req.TenantID == "" || req.Action == "" || req.Target == "" || req.PolicyVersion == "" {
		return Verdict{}, ErrInvalidApproval
	}
	st := &scanState{seen: map[string]bool{}, contents: map[string][]byte{}}

	sc.compareSlots(st, req.ApprovedSlots, req.ObservedSlots)

	arts := make([]ArtifactInput, len(req.Artifacts))
	copy(arts, req.Artifacts)
	sort.Slice(arts, func(i, j int) bool { return arts[i].Name < arts[j].Name })

	type artDigest struct {
		Name   string `json:"name"`
		SHA256 string `json:"sha256"`
	}
	digests := make([]artDigest, 0, len(arts))
	for _, a := range arts {
		if ctx.Err() != nil {
			return Verdict{}, ctx.Err()
		}
		if a.Content == nil {
			return Verdict{}, fmt.Errorf("%w: artifact %s has no content", ErrInvalidScan, a.Name)
		}
		data, derr := sc.readLimited(st, a.Content, a.Name)
		if derr != nil {
			if _, ok := derr.(errBudgetExhausted); !ok {
				st.add(finding{RuleID: "unreadable-content", FieldPath: a.Name, Digest: contentDigest([]byte(a.Name))}, 1)
			}
			data = nil
		} else {
			sum := sha256.Sum256(data)
			digests = append(digests, artDigest{Name: a.Name, SHA256: hex.EncodeToString(sum[:])})
		}
		st.contents[a.Name] = data
		sc.scanFile(st, a.Name, data, 1, a.SOWDeclared)
	}

	payload := struct {
		Slots     []Slot      `json:"slots"`
		Artifacts []artDigest `json:"artifacts"`
	}{Slots: req.ObservedSlots, Artifacts: digests}
	pj, err := json.Marshal(payload)
	if err != nil {
		return Verdict{}, fmt.Errorf("compliance: canonical payload: %w", err)
	}
	ph := sha256.Sum256(pj)

	v := Verdict{
		RulesVersion:  sc.Rules.Version,
		PolicyVersion: req.PolicyVersion,
		PayloadHash:   hex.EncodeToString(ph[:]),
	}
	for _, f := range st.blocks {
		v.RuleIDs = append(v.RuleIDs, f.RuleID)
		v.FieldPaths = append(v.FieldPaths, f.FieldPath)
	}
	if len(st.blocks) > 0 {
		v.Decision = DecBlock
		log.Printf("compliance: block tenant=%s action=%s rules=%v", req.TenantID, req.Action, v.RuleIDs)
		return v, nil
	}

	sc.tier2(ctx, st)
	for _, f := range st.reviews {
		v.RuleIDs = append(v.RuleIDs, f.RuleID)
		v.FieldPaths = append(v.FieldPaths, f.FieldPath)
		v.CurrentReviewIDs = append(v.CurrentReviewIDs, sc.reviewID(f))
	}
	if len(st.reviews) > 0 {
		v.Decision = DecReview
	} else {
		v.Decision = DecPass
	}
	log.Printf("compliance: verdict tenant=%s action=%s decision=%s payload=%s", req.TenantID, req.Action, v.Decision, v.PayloadHash[:12])
	return v, nil
}

// compareSlots compares program-generated observed slots against approved
// slots. Missing or differing fields block on the field's own rule.
func (sc *Scanner) compareSlots(st *scanState, approved, observed []Slot) {
	obs := map[string]string{}
	for _, s := range observed {
		obs[s.FieldPath] = s.Value
	}
	ap := map[string]string{}
	for _, s := range approved {
		ap[s.FieldPath] = s.Value
	}
	paths := map[string]bool{}
	for _, s := range approved {
		paths[s.FieldPath] = true
	}
	for _, s := range observed {
		paths[s.FieldPath] = true
	}
	for _, p := range sortedKeys(paths) {
		rule := slotRule(p)
		av, aok := ap[p]
		ov, ook := obs[p]
		if !aok || !ook {
			st.add(finding{RuleID: rule, FieldPath: p}, 1)
			continue
		}
		if strings.Contains(p, "amount") {
			aminor, acur, aerr := ParseAmountLocale(av)
			ominor, ocur, oerr := ParseAmountLocale(ov)
			if aerr != nil || oerr != nil {
				st.add(finding{RuleID: "unresolvable-amount", FieldPath: p, Digest: contentDigest([]byte(ov))}, 1)
				continue
			}
			if aminor != ominor || acur != ocur {
				st.add(finding{RuleID: "amount-mismatch", FieldPath: p, Digest: contentDigest([]byte(ov))}, 1)
			}
			continue
		}
		if !strings.EqualFold(av, ov) {
			st.add(finding{RuleID: rule, FieldPath: p, Digest: contentDigest([]byte(ov))}, 1)
		}
	}
}

func slotRule(path string) string {
	switch {
	case strings.Contains(path, "currency"):
		return "currency-mismatch"
	case strings.Contains(path, "account"):
		return "account-mismatch"
	case strings.Contains(path, "deadline"):
		return "deadline-mismatch"
	default:
		return "slot-mismatch"
	}
}

// tier2 only runs when Tier 1 is clean. Deterministic ambiguity rules first,
// optional model notes second; neither can touch Tier 1 findings.
func (sc *Scanner) tier2(ctx context.Context, st *scanState) {
	names := make([]string, 0, len(st.contents))
	for n := range st.contents {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		data := st.contents[name]
		for _, p := range tier2Patterns {
			for _, m := range p.re.FindAllSubmatch(data, -1) {
				st.add(finding{RuleID: p.ruleID, FieldPath: name, Digest: contentDigest(m[0])}, 2)
			}
		}
	}
	if sc.ModelReview == nil {
		return
	}
	var texts []string
	for _, name := range names {
		texts = append(texts, string(st.contents[name]))
	}
	notes, err := sc.ModelReview(ctx, strings.Join(texts, "\n"))
	if err != nil {
		log.Printf("compliance: model review error treated as review prompt: %v", err)
		st.add(finding{RuleID: "tier2-model-note", FieldPath: "model", Digest: contentDigest([]byte("error"))}, 2)
		return
	}
	for _, n := range notes {
		st.add(finding{RuleID: "tier2-model-note", FieldPath: "model", Digest: contentDigest([]byte(n))}, 2)
	}
}

// ParseAmountLocale deterministically parses the contract fixtures:
// German "1.500,00 EUR" and Japanese "50万円". Currency-less or ambiguous
// amounts are errors and must block pending manual entry.
func ParseAmountLocale(raw string) (int64, string, error) {
	s := strings.TrimSpace(raw)
	if m := jpYenRe.FindStringSubmatch(s); m != nil {
		f, err := strconv.ParseFloat(m[1], 64)
		if err != nil {
			return 0, "", fmt.Errorf("compliance: unresolvable amount %q", raw)
		}
		v := int64(f)
		if m[2] == "万円" {
			v *= 10000
		}
		return v, "JPY", nil
	}
	if m := deAmountRe.FindStringSubmatch(s); m != nil {
		body := strings.TrimSpace(strings.TrimSuffix(s, m[2]))
		parts := strings.SplitN(body, ",", 2)
		intPart := strings.ReplaceAll(parts[0], ".", "")
		if intPart == "" {
			return 0, "", fmt.Errorf("compliance: unresolvable amount %q", raw)
		}
		whole, err := strconv.ParseInt(intPart, 10, 64)
		if err != nil {
			return 0, "", fmt.Errorf("compliance: unresolvable amount %q", raw)
		}
		var frac int64
		if len(parts) == 2 {
			if len(parts[1]) != 2 {
				return 0, "", fmt.Errorf("compliance: ambiguous fraction in %q", raw)
			}
			frac, err = strconv.ParseInt(parts[1], 10, 64)
			if err != nil {
				return 0, "", fmt.Errorf("compliance: unresolvable amount %q", raw)
			}
		}
		return whole*100 + frac, m[2], nil
	}
	return 0, "", fmt.Errorf("compliance: unresolvable amount %q", raw)
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

var _ = regexp.MatchString
