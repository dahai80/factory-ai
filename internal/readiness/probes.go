package readiness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/studioclient"
	"github.com/dahai80/factory-ai/internal/tree"
	"gopkg.in/yaml.v3"
)

// Probe IDs and human names, in fixed report order. Item IDs match the
// spec (§6.0) names P1-P4 so the UI and rpc surface can reference them.
const (
	P1 = "P1"
	P2 = "P2"
	P3 = "P3"
	P4 = "P4"
	P5 = "P5"

	StatusPass = "pass"
	StatusFail = "fail"

	probeInterval  = 30 * time.Second
	studioTimeout  = 2 * time.Second
	draftsDirName  = "drafts"
	outboundFile   = "outbound.yaml"
	probeIDUnknown = "unknown probe id"
)

var probeNames = map[string]string{
	P1: "config integrity",
	P2: "project template",
	P3: "team binding",
	P4: "outbound ready",
	P5: "platform source",
}

// Item is one probe result. CheckedAt is UTC.
type Item struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Status    string    `json:"status"`
	Detail    string    `json:"detail"`
	CheckedAt time.Time `json:"checked_at"`
}

// ReadinessStatus is the full probe set. Open is fail-closed: true only
// when every item passed.
type ReadinessStatus struct {
	Open  bool   `json:"open"`
	Items []Item `json:"items"`
}

// Service runs the P1-P4 readiness probes. Status() re-runs every probe
// live; Probe(id) re-runs one. Start(ctx) re-evaluates every 30s until the
// context is canceled.
type Service struct {
	cfg        *config.Config
	tr         *tree.Tree
	studioSock string

	// studio delegates the agent-studio transport and auth bootstrap
	// (#326 RPC auth enforcement) to the shared studioclient package. The
	// loopback key keeps the historical "factory-ai-p3" name so the probe
	// path does not issue a second, differently labeled key.
	studio *studioclient.Client

	// emailHealth is the P1 email leg probe (M2 task 8): the channel-bridge
	// sidecar health + IMAP credential check. Wired by main.go; nil in
	// deployments where the sidecar could not be constructed.
	emailHealth func() error

	// platformStatus is the P5 platform connector probe (M2 task 9): returns
	// the connector Poller's (state, detail). Wired by main.go; nil in
	// deployments without a wired connector (dormant v1 stays a pass).
	platformStatus func() (string, string)
}

// New builds the readiness service. cfg comes from config.Load + Validate
// (spec §8: config is parsed and validated before readiness probes); tr is
// the artifact tree whose leads root receives the P4 dry-run draft;
// studioSock is the resolved agent-studio UDS path (controller ruling 1).
func New(cfg *config.Config, tr *tree.Tree, studioSock string) *Service {
	s := &Service{
		cfg:        cfg,
		tr:         tr,
		studioSock: studioSock,
		studio:     studioclient.NewNamed(studioSock, "factory-ai-p3"),
	}
	log.Printf("readiness: service ready config_root=%s studio_sock=%s", s.configRoot(), studioSock)
	return s
}

// SetEmailHealth registers the P1 email leg probe (channel-bridge sidecar
// health + IMAP credential check). Safe to call before any probe run.
func (s *Service) SetEmailHealth(fn func() error) {
	s.emailHealth = fn
	log.Printf("readiness: email health probe registered")
}

// SetPlatformStatus registers the P5 platform connector probe (M2 task 9):
// the connector Poller's (state, detail) accessor. Safe to call before any
// probe run.
func (s *Service) SetPlatformStatus(fn func() (string, string)) {
	s.platformStatus = fn
	log.Printf("readiness: platform status probe registered")
}

// Status runs all five probes, stores the results, and returns them.
// Any probe error becomes a fail item with detail — never a panic (the
// runner recovers). Open is true only when all five items pass.
func (s *Service) Status() ReadinessStatus {
	items := make([]Item, 0, len(probeNames))
	open := true
	for _, id := range []string{P1, P2, P3, P4, P5} {
		it := s.runProbe(id)
		if it.Status != StatusPass {
			open = false
		}
		items = append(items, it)
	}
	log.Printf("readiness: status open=%t items=%d", open, len(items))
	return ReadinessStatus{Open: open, Items: items}
}

// Probe re-runs one probe on demand and returns the fresh item. An
// unknown id fails closed rather than erroring (string-only signature
// cannot carry an error meaningfully for the rpc surface).
func (s *Service) Probe(itemID string) Item {
	id := strings.ToUpper(strings.TrimSpace(itemID))
	if _, ok := probeNames[id]; !ok {
		it := Item{ID: itemID, Name: probeIDUnknown, Status: StatusFail, Detail: probeIDUnknown, CheckedAt: time.Now().UTC()}
		log.Printf("readiness: probe %q rejected: %s", itemID, probeIDUnknown)
		return it
	}
	it := s.runProbe(id)
	return it
}

// Start re-evaluates all probes every 30s until ctx is done. The caller
// decides whether to run it; the loop owns no resources beyond the ticker
// and stops cleanly on cancellation (no goroutine leak).
func (s *Service) Start(ctx context.Context) {
	go s.loop(ctx)
}

// loop is the Start body, split out so tests can run it synchronously.
func (s *Service) loop(ctx context.Context) {
	ticker := time.NewTicker(probeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Printf("readiness: periodic re-eval stopped")
			return
		case <-ticker.C:
			s.Status()
		}
	}
}

// runProbe executes one probe body, converts any panic into a fail item,
// stamps CheckedAt, and logs the run.
func (s *Service) runProbe(id string) Item {
	name := probeNames[id]
	st, detail := func() (st, detail string) {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("readiness: probe %s panic recovered: %v", id, r)
				st = StatusFail
				detail = fmt.Sprintf("probe panicked: %v", r)
			}
		}()
		return s.probeBody(id)
	}()
	if st != StatusPass && st != StatusFail {
		st = StatusFail
		detail = fmt.Sprintf("probe returned invalid status %q", st)
	}
	return Item{ID: id, Name: name, Status: st, Detail: detail, CheckedAt: time.Now().UTC()}
}

// probeBody dispatches to the concrete probe.
func (s *Service) probeBody(id string) (string, string) {
	switch id {
	case P1:
		return s.probeP1()
	case P2:
		return s.probeP2()
	case P3:
		return s.probeP3()
	case P4:
		return s.probeP4()
	case P5:
		return s.probeP5()
	default:
		return StatusFail, probeIDUnknown
	}
}

// configRoot returns the configuration root directory (parent of
// req-policy.md) or "" when unavailable.
func (s *Service) configRoot() string {
	if s.cfg == nil || s.cfg.PolicyPath == "" {
		return ""
	}
	return filepath.Dir(s.cfg.PolicyPath)
}

// deriveLeadsRoot returns the tree's leads root via tree.Root(). Returns ""
// when the tree is nil or has no usable root.
func (s *Service) deriveLeadsRoot() string {
	if s.tr == nil {
		return ""
	}
	return s.tr.Root()
}

// looksLikeKeychainRef applies the M0 credential-reference rule (controller
// ruling 2, kept deliberately simple): the reference must be a non-empty
// string and must not look like an inline value — any "://" scheme prefix
// suggests a URL with embedded credentials. Keychain refs are bare names,
// so this rejects raw secrets without trying to fingerprint them all.
// looksLikeKeychainRef enforces the one credential-ref convention: a bare
// keychain service name (what `security find-generic-password -s` and the
// sidecar env override expect). Inline "://" URLs carry embedded secrets and
// a "keychain:" scheme prefix double-encodes the reference — both are config
// errors, never runtime fallbacks.
func looksLikeKeychainRef(ref string) error {
	if strings.TrimSpace(ref) == "" {
		return errors.New("credential reference is empty")
	}
	if strings.Contains(ref, "://") {
		return errors.New("credential reference looks like an inline URL with embedded credentials, not a keychain ref")
	}
	if strings.Contains(ref, ":") {
		return errors.New(`credential reference must be a bare keychain service name (drop the "keychain:" prefix)`)
	}
	return nil
}

// probeP1 checks config integrity: req-policy.md parseable, every
// sources/*.yaml parseable, credential references valid.
//
// Choices (noted per controller ruling 2):
//   - "parseable" for req-policy.md is minimal: readable + non-empty. The
//     M0 policy file is prose markdown; deeper structure checks land with
//     the policy schema work.
//   - sources/*.yaml strict-decode into config.SourceConfig (exported) via
//     the same yaml.v3 KnownFields(true) rules config.Load uses, so an
//     unknown field fails here exactly as it fails at startup.
//   - Credential references are validated wherever they are declared. The
//     current M0 source schema declares none, so a lenient yaml.Node walk
//     looks for credential-ish keys; today it finds none (strict decode
//     already rejects undeclared fields), but it becomes live the moment
//     the config model grows a credential field. A sources dir with no
//     .yaml files fails, mirroring config.Load.
func (s *Service) probeP1() (string, string) {
	if s.cfg == nil {
		return StatusFail, "config not loaded"
	}
	policy, err := os.ReadFile(s.cfg.PolicyPath)
	if err != nil {
		return StatusFail, fmt.Sprintf("req-policy.md unreadable: %v", err)
	}
	if len(bytes.TrimSpace(policy)) == 0 {
		return StatusFail, "req-policy.md is empty"
	}

	root := s.configRoot()
	if root == "" {
		return StatusFail, "config root not resolvable from PolicyPath"
	}
	srcDir := filepath.Join(root, "sources")
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return StatusFail, fmt.Sprintf("sources dir unreadable: %v", err)
	}
	parsed := 0
	var emailSrc *config.SourceConfig
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		path := filepath.Join(srcDir, e.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return StatusFail, fmt.Sprintf("sources/%s unreadable: %v", e.Name(), err)
		}
		var src config.SourceConfig
		dec := yaml.NewDecoder(bytes.NewReader(data))
		dec.KnownFields(true)
		if err := dec.Decode(&src); err != nil {
			return StatusFail, fmt.Sprintf("sources/%s unparseable under strict decode: %v", e.Name(), err)
		}
		refs, err := credentialRefsInYAML(data)
		if err != nil {
			return StatusFail, fmt.Sprintf("sources/%s credential scan failed: %v", e.Name(), err)
		}
		for _, ref := range refs {
			if err := looksLikeKeychainRef(ref); err != nil {
				return StatusFail, fmt.Sprintf("sources/%s credential reference invalid: %v", e.Name(), err)
			}
		}
		if e.Name() == "email.yaml" {
			s := src
			emailSrc = &s
		}
		parsed++
	}
	if parsed == 0 {
		return StatusFail, fmt.Sprintf("sources dir %s contains no .yaml files", srcDir)
	}
	detail := fmt.Sprintf("req-policy.md ok, %d sources parsed, credential references ok", parsed)
	if emailSrc == nil {
		return StatusPass, detail + "; no email source configured"
	}
	dormant, derr := s.emailSourceState(*emailSrc)
	if derr != nil {
		return StatusFail, fmt.Sprintf("email source degraded: %v", derr)
	}
	if dormant {
		return StatusPass, detail + "; email source dormant: no selection rules or placeholder account, polling disabled"
	}
	return StatusPass, detail + "; email leg ok"
}

// placeholderAddress reports whether an email address/host is a seed or doc
// placeholder rather than a configured account (issue #2/#3).
func placeholderAddress(v string) bool {
	v = strings.ToLower(strings.TrimSpace(v))
	if v == "" {
		return true
	}
	for _, suffix := range []string{"example.com", "example.local", "example.org"} {
		if strings.HasSuffix(v, "@"+suffix) || v == suffix || strings.HasSuffix(v, "."+suffix) {
			return true
		}
	}
	return false
}

// emailSourceState classifies the P1 email leg: dormant (no selection rules
// or a placeholder seed account — polling disabled by design, a pass, same
// semantics as the P5 platform leg), or an error when a filled-in source is
// degraded (issue #2). The sidecar health probe only runs for a live source.
func (s *Service) emailSourceState(src config.SourceConfig) (bool, error) {
	if strings.TrimSpace(src.Credential) == "" {
		return false, errors.New("credential reference missing")
	}
	if err := looksLikeKeychainRef(src.Credential); err != nil {
		return false, fmt.Errorf("credential reference invalid: %v", err)
	}
	if strings.TrimSpace(src.Host) == "" || strings.TrimSpace(src.Username) == "" {
		return false, errors.New("imap host/username missing")
	}
	if len(src.Rules) == 0 || placeholderAddress(src.Username) {
		return true, nil
	}
	if s.emailHealth == nil {
		return false, errors.New("sidecar health check not wired")
	}
	if err := s.emailHealth(); err != nil {
		return false, err
	}
	return false, nil
}

// credentialRefsInYAML leniently decodes one yaml document and collects
// scalar values under keys whose name mentions credential or secret.
func credentialRefsInYAML(data []byte) ([]string, error) {
	var node yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(false)
	if err := dec.Decode(&node); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, err
	}
	var refs []string
	var walk func(*yaml.Node)
	walk = func(n *yaml.Node) {
		if n == nil {
			return
		}
		switch n.Kind {
		case yaml.MappingNode:
			for i := 0; i+1 < len(n.Content); i += 2 {
				key := strings.ToLower(n.Content[i].Value)
				val := n.Content[i+1]
				if val.Kind == yaml.ScalarNode && (strings.Contains(key, "credential") || strings.Contains(key, "secret")) {
					refs = append(refs, val.Value)
				}
				walk(val)
			}
		case yaml.SequenceNode:
			for _, c := range n.Content {
				walk(c)
			}
		}
	}
	walk(&node)
	return refs, nil
}

// probeP2 checks the project template: ai-template/ with a non-empty docs/
// skeleton and a deploy/ template dir. Choice (controller ruling 2): the
// spec §6.0 git push dry-run for P2 is out of M0 scope; template presence
// is the deterministic part verified here.
func (s *Service) probeP2() (string, string) {
	root := s.configRoot()
	if root == "" {
		return StatusFail, "config root not resolvable from PolicyPath"
	}
	templateDir := filepath.Join(root, "ai-template")
	fi, err := os.Stat(templateDir)
	if err != nil {
		return StatusFail, fmt.Sprintf("ai-template/ missing: %v", err)
	}
	if !fi.IsDir() {
		return StatusFail, "ai-template/ is not a directory"
	}
	docsDir := filepath.Join(templateDir, "docs")
	docsEntries, err := os.ReadDir(docsDir)
	if err != nil {
		return StatusFail, fmt.Sprintf("ai-template/docs skeleton missing: %v", err)
	}
	if len(docsEntries) == 0 {
		return StatusFail, "ai-template/docs skeleton is empty"
	}
	deployDir := filepath.Join(templateDir, "deploy")
	fi, err = os.Stat(deployDir)
	if err != nil {
		return StatusFail, fmt.Sprintf("ai-template/deploy template dir missing: %v", err)
	}
	if !fi.IsDir() {
		return StatusFail, "ai-template/deploy is not a directory"
	}
	return StatusPass, fmt.Sprintf("ai-template ok: docs skeleton has %d entries, deploy/ template dir present", len(docsEntries))
}

// studioMember is one team member as teams.list reports it. The real
// agent-studio daemon (checked read-only in fusion-agent-studio) returns
// members as bare name strings with no cli/model_family; the tolerant
// UnmarshalJSON below also accepts object members carrying cli and
// model_family so the full comparison applies whenever the daemon surface
// (or a fake server in tests) provides them.
type studioMember struct {
	Name        string `json:"name"`
	CLI         string `json:"cli"`
	ModelFamily string `json:"model_family"`

	isObject bool
}

func (m *studioMember) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		return nil
	}
	if data[0] == '"' {
		var name string
		if err := json.Unmarshal(data, &name); err != nil {
			return err
		}
		m.Name = name
		return nil
	}
	type plain studioMember
	var p plain
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	m.Name = p.Name
	m.CLI = p.CLI
	m.ModelFamily = p.ModelFamily
	m.isObject = true
	return nil
}

type studioTeam struct {
	Name    string         `json:"name"`
	Members []studioMember `json:"members"`
}

// listTeams runs teams.list against the agent-studio daemon via the
// shared studioclient. Transport, framing, auth bootstrap (cached-key
// re-login on 401, exactly one retry), and the _auth JWT injection all
// live in studioclient.CallWithAuth now; this side keeps only the
// teams.list result shape and status check. Each underlying call keeps
// the hard 2s deadline chosen here via ctx (controller ruling 7); the
// bootstrap path adds up to two more short local-socket round trips on
// first use.
func (s *Service) listTeams() ([]studioTeam, error) {
	ctx, cancel := context.WithTimeout(context.Background(), studioTimeout)
	defer cancel()
	var result struct {
		Status string       `json:"status"`
		Teams  []studioTeam `json:"teams"`
	}
	if err := s.studio.CallWithAuth(ctx, "teams.list", map[string]any{}, &result); err != nil {
		return nil, err
	}
	if result.Status != "" && result.Status != "ok" {
		return nil, fmt.Errorf("teams.list status %q", result.Status)
	}
	return result.Teams, nil
}

// probeP3 checks team binding: dial agent-studio teams.list and compare
// the five team.yaml workers against registered team members. Comparison
// covers names always, plus CLI and model family when the daemon reports
// them (object members); the current daemon reports names only, which is
// noted in the pass detail (controller ruling 4: adapt to the protocol
// the daemon actually speaks).
func (s *Service) probeP3() (string, string) {
	if s.cfg == nil {
		return StatusFail, "config not loaded"
	}
	workers := s.cfg.Team.Workers
	if len(workers) == 0 {
		return StatusFail, "team.yaml declares no workers"
	}
	if s.studioSock == "" {
		return StatusFail, "agent-studio socket not configured"
	}
	teams, err := s.listTeams()
	if err != nil {
		return StatusFail, fmt.Sprintf("agent-studio teams.list: %v", err)
	}
	sorted := make([]studioTeam, len(teams))
	copy(sorted, teams)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	workerNames := make([]string, 0, len(workers))
	for _, w := range workers {
		workerNames = append(workerNames, w.Name)
	}
	var firstProblems string
	for _, team := range sorted {
		members := make(map[string]studioMember, len(team.Members))
		for _, m := range team.Members {
			members[m.Name] = m
		}
		missing := false
		for _, w := range workers {
			if _, ok := members[w.Name]; !ok {
				missing = true
				break
			}
		}
		if missing {
			continue
		}
		namesOnly := true
		var problems []string
		for _, w := range workers {
			m := members[w.Name]
			if m.isObject {
				namesOnly = false
			}
			if m.CLI != "" && m.CLI != w.CLI {
				problems = append(problems, fmt.Sprintf("worker %s cli mismatch: team.yaml=%q studio=%q", w.Name, w.CLI, m.CLI))
			}
			if m.ModelFamily != "" && m.ModelFamily != w.ModelFamily {
				problems = append(problems, fmt.Sprintf("worker %s model_family mismatch: team.yaml=%q studio=%q", w.Name, w.ModelFamily, m.ModelFamily))
			}
		}
		if len(problems) == 0 {
			if namesOnly {
				return StatusPass, fmt.Sprintf("team %q members match %d workers by names only (daemon teams.list exposes no member cli/model_family)", team.Name, len(workers))
			}
			return StatusPass, fmt.Sprintf("team %q members match %d workers on name, cli, and model_family", team.Name, len(workers))
		}
		if firstProblems == "" {
			firstProblems = strings.Join(problems, "; ")
		}
	}
	if firstProblems != "" {
		return StatusFail, firstProblems
	}
	return StatusFail, fmt.Sprintf("no registered team contains the %d workers [%s] (got %d teams)", len(workers), strings.Join(workerNames, ", "), len(teams))
}

// TransmitConfig is the optional outbound.yaml transmit block (M2 task 4):
// enabled flips outbound.transmit from draft-mode-only to a real sidecar
// send, credential is the keychain reference the sidecar resolves SMTP
// credentials from. Absent block = zero value = disabled, so existing
// outbound.yaml files keep their render-only behavior.
type TransmitConfig struct {
	Enabled    bool   `yaml:"enabled"`
	Credential string `yaml:"credential"`
}

// ReportConfig is the optional outbound.yaml report block (M2 task 10): to
// is the operator report address the weekly self-send goes to, credential
// the keychain reference backing the report SMTP leg, interval the build
// cadence as a Go duration string (empty = weekly default). An absent block
// keeps the report artifact-only (no self-send), so existing outbound.yaml
// files keep their behavior.
type ReportConfig struct {
	To         string `yaml:"to"`
	Credential string `yaml:"credential"`
	Interval   string `yaml:"interval"`
}

// OutboundConfig is the minimal outbound channel definition (controller
// ruling 5): the spec §8 config model declares no dedicated outbound
// config, so M0 defines outbound.yaml in the config root with SMTP
// host/port/from plus a keychain credential reference. Exported so the
// outbound package reuses this loader instead of duplicating validation.
type OutboundConfig struct {
	SMTPHost string `yaml:"smtp_host"`
	SMTPPort int    `yaml:"smtp_port"`
	From     string `yaml:"from"`
	// Username is the optional SMTP login name; when empty the sidecar logs
	// in with the from address (most SMTP accounts use the sending address).
	Username   string         `yaml:"username"`
	Credential string         `yaml:"credential"`
	Transmit   TransmitConfig `yaml:"transmit"`
	Report     ReportConfig   `yaml:"report"`
}

// LoadOutboundConfig reads and validates one outbound.yaml file: strict
// decode (unknown fields fail), non-empty smtp_host, a valid smtp_port,
// non-empty from, and a syntactic keychain credential reference (no
// "://" scheme). The single source of the outbound channel rules — the
// readiness P4 probe and the outbound service share it.
func LoadOutboundConfig(path string) (OutboundConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return OutboundConfig{}, fmt.Errorf("outbound config %s missing or unreadable: %v", filepath.Base(path), err)
	}
	var ob OutboundConfig
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&ob); err != nil {
		return OutboundConfig{}, fmt.Errorf("%s unparseable under strict decode: %v", filepath.Base(path), err)
	}
	if strings.TrimSpace(ob.SMTPHost) == "" {
		return OutboundConfig{}, errors.New("outbound smtp_host is empty")
	}
	if ob.SMTPPort <= 0 || ob.SMTPPort > 65535 {
		return OutboundConfig{}, fmt.Errorf("outbound smtp_port %d is not a valid port", ob.SMTPPort)
	}
	if strings.TrimSpace(ob.From) == "" {
		return OutboundConfig{}, errors.New("outbound from is empty")
	}
	if err := looksLikeKeychainRef(ob.Credential); err != nil {
		return OutboundConfig{}, fmt.Errorf("outbound credential invalid: %v", err)
	}
	// Transmit block (M2 task 4): enabled with an empty credential is NOT a
	// config error — transmit treats missing credentials as the draft-mode
	// fallback, so only a syntactically bad reference fails validation here.
	if ob.Transmit.Credential != "" {
		if err := looksLikeKeychainRef(ob.Transmit.Credential); err != nil {
			return OutboundConfig{}, fmt.Errorf("outbound transmit credential invalid: %v", err)
		}
	}
	// Report block (M2 task 10): an absent block is NOT a config error —
	// the weekly report stays artifact-only without a recipient. When the
	// block is present, the address must be a single email address, the
	// credential must be a syntactic keychain ref, and the interval (when
	// set) must parse as a Go duration.
	if ob.Report.To != "" && (!strings.Contains(ob.Report.To, "@") || strings.ContainsAny(ob.Report.To, " \t")) {
		return OutboundConfig{}, fmt.Errorf("outbound report to %q is not a single email address", ob.Report.To)
	}
	if ob.Report.Credential != "" {
		if err := looksLikeKeychainRef(ob.Report.Credential); err != nil {
			return OutboundConfig{}, fmt.Errorf("outbound report credential invalid: %v", err)
		}
	}
	if ob.Report.Interval != "" {
		if _, err := time.ParseDuration(ob.Report.Interval); err != nil {
			return OutboundConfig{}, fmt.Errorf("outbound report interval %q is not a Go duration: %v", ob.Report.Interval, err)
		}
	}
	return ob, nil
}

// probeP4 checks the outbound channel: outbound.yaml present and valid,
// then a dry-run render of a delivery draft into the tree. Draft-only mode
// (transmit disabled, placeholder smtp settings, or no credential) is
// reported explicitly as "draft-only" in the detail — it is a pass with a
// configuration hint, never a green "outbound ready" (issue #3). The dry
// run overwrites a single drafts/readiness-dry-run.md file so repeated
// probes do not accumulate files, and performs no network send — no send
// code path exists in this package.
func (s *Service) probeP4() (string, string) {
	root := s.configRoot()
	if root == "" {
		return StatusFail, "config root not resolvable from PolicyPath"
	}
	ob, err := LoadOutboundConfig(filepath.Join(root, outboundFile))
	if err != nil {
		return StatusFail, err.Error()
	}

	leadsRoot := s.deriveLeadsRoot()
	if leadsRoot == "" {
		return StatusFail, "leads root not resolvable from artifact tree"
	}
	draftPath, err := writeOutboundDraft(leadsRoot, ob)
	if err != nil {
		return StatusFail, fmt.Sprintf("dry-run draft render failed: %v", err)
	}
	draftOnly := ob.Credential == "" ||
		placeholderAddress(ob.SMTPHost) || placeholderAddress(ob.From)
	if draftOnly {
		return StatusPass, fmt.Sprintf("draft-only: transmit not configured (smtp %s:%d from %s); dry-run draft at %s; configure SMTP + credential to send", ob.SMTPHost, ob.SMTPPort, ob.From, draftPath)
	}
	return StatusPass, fmt.Sprintf("outbound config ok (smtp %s:%d from %s); dry-run draft at %s; nothing sent", ob.SMTPHost, ob.SMTPPort, ob.From, draftPath)
}

// writeOutboundDraft renders the dry-run delivery draft to
// <leadsRoot>/drafts/readiness-dry-run.md, overwriting the previous probe's
// render (issue #3: a timestamped file per probe accumulated ~2,880 files
// a day on an idle daemon).
func writeOutboundDraft(leadsRoot string, ob OutboundConfig) (string, error) {
	dir := filepath.Join(leadsRoot, draftsDirName)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("create drafts dir %s: %w", dir, err)
	}
	now := time.Now().UTC()
	content := fmt.Sprintf(`# Delivery draft (dry-run)

Generated: %s
Channel: email
From: %s
SMTP host: %s
SMTP port: %d
Credential ref: %s

This draft is a readiness dry-run render. Nothing was sent: the outbound
send path requires human approval with a hash-bound payload before any
delivery happens (spec §12), and this probe implements render only.
`, now.Format(time.RFC3339), ob.From, ob.SMTPHost, ob.SMTPPort, ob.Credential)
	path := filepath.Join(dir, "readiness-dry-run.md")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return "", fmt.Errorf("write draft %s: %w", path, err)
	}
	log.Printf("readiness: outbound dry-run draft written path=%s", path)
	return path, nil
}

// probeP5 checks the platform connector leg (M2 task 9, dormant v1). The
// dormant state (empty credentials, polling disabled) is a pass with an
// explicit detail — it is the designed v1 condition, not an operator error,
// and must never block readiness Open. Only a degraded connector (a source
// that is active but whose poll cycles fail) fails the probe.
func (s *Service) probeP5() (string, string) {
	if s.platformStatus == nil {
		if s.cfg != nil {
			if src, ok := s.cfg.Sources["platform"]; ok && src.Kind == "platform" {
				return StatusPass, "platform connector status not wired (dormant v1)"
			}
		}
		return StatusPass, "no platform source configured"
	}
	state, detail := s.platformStatus()
	switch state {
	case "ok":
		return StatusPass, "platform connector ok: " + detail
	case "disabled":
		return StatusPass, "platform source dormant: " + detail
	default:
		return StatusFail, "platform connector degraded: " + detail
	}
}
