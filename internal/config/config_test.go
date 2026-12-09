package config

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func copyFixture(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	err := filepath.WalkDir(src, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
	if err != nil {
		t.Fatalf("copy fixture %s: %v", src, err)
	}
	return dst
}

func TestLoadValidateValid(t *testing.T) {
	cfg, err := Load(filepath.Join("testdata", "valid"))
	if err != nil {
		t.Fatalf("load valid fixture: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate valid fixture: %v", err)
	}

	if len(cfg.Team.Workers) != 5 {
		t.Errorf("want 5 workers, got %d", len(cfg.Team.Workers))
	}
	if cfg.PolicyPath == "" {
		t.Error("PolicyPath is empty")
	}
	if _, err := os.Stat(cfg.PolicyPath); err != nil {
		t.Errorf("PolicyPath does not exist: %v", err)
	}

	var s1 *Stage
	for i := range cfg.Pipeline.Stages {
		if cfg.Pipeline.Stages[i].ID == "S1" {
			s1 = &cfg.Pipeline.Stages[i]
		}
	}
	if s1 == nil {
		t.Fatal("stage S1 not found")
	}
	if len(s1.Gates) != 2 {
		t.Errorf("stage S1 want 2 gates (G1 + G1b), got %d", len(s1.Gates))
	}
	if len(cfg.Sources) != 2 {
		t.Errorf("want 2 sources, got %d", len(cfg.Sources))
	}
	for _, name := range []string{"upload", "manual"} {
		if _, ok := cfg.Sources[name]; !ok {
			t.Errorf("source %q missing", name)
		}
	}
}

func TestLoadValidateInvalidStageRef(t *testing.T) {
	cfg, err := Load(filepath.Join("testdata", "invalid-stage-ref"))
	if err != nil {
		t.Fatalf("load should succeed at parse level: %v", err)
	}
	err = cfg.Validate()
	if err == nil {
		t.Fatal("want validate error for stage role absent from team")
	}
	if !strings.Contains(err.Error(), "role") {
		t.Fatalf("error should mention role, got: %v", err)
	}
}

func TestLoadValidateUnknownField(t *testing.T) {
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	teamPath := filepath.Join(dir, "team.yaml")
	// append a top-level field that the TeamConfig struct does not know
	f, err := os.OpenFile(teamPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open team.yaml: %v", err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			t.Errorf("close team.yaml: %v", cerr)
		}
	}()
	if _, err := f.WriteString("\nlegacy_key: removed\n"); err != nil {
		t.Fatalf("append unknown field: %v", err)
	}

	_, err = Load(dir)
	if err == nil {
		t.Fatal("want load error for unknown yaml field")
	}
	if !strings.Contains(err.Error(), "legacy_key") {
		t.Fatalf("error should name the unknown field, got: %v", err)
	}
}

func TestLoadValidateDupStageID(t *testing.T) {
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	pipelinePath := filepath.Join(dir, "pipeline.yaml")
	f, err := os.OpenFile(pipelinePath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open pipeline.yaml: %v", err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			t.Errorf("close pipeline.yaml: %v", cerr)
		}
	}()
	// appends continue the stages sequence at the end of the file
	if _, err := f.WriteString("    - id: S0\n      role: req\n"); err != nil {
		t.Fatalf("append duplicate stage: %v", err)
	}

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	err = cfg.Validate()
	if err == nil {
		t.Fatal("want validate error for duplicate stage id")
	}
	if !strings.Contains(err.Error(), "stage") || !strings.Contains(err.Error(), "twice") {
		t.Fatalf("error should name duplicate stage id, got: %v", err)
	}
}

func TestLoadValidateDupGateID(t *testing.T) {
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	pipelinePath := filepath.Join(dir, "pipeline.yaml")
	data, err := os.ReadFile(pipelinePath)
	if err != nil {
		t.Fatalf("read pipeline.yaml: %v", err)
	}
	// rename gate G2 to G1 so the gates section declares G1 twice
	data = []byte(strings.Replace(string(data), "    - id: G2\n", "    - id: G1\n", 1))
	if err := os.WriteFile(pipelinePath, data, 0o644); err != nil {
		t.Fatalf("write pipeline.yaml: %v", err)
	}

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	err = cfg.Validate()
	if err == nil {
		t.Fatal("want validate error for duplicate gate id")
	}
	if !strings.Contains(err.Error(), "gate") || !strings.Contains(err.Error(), "twice") {
		t.Fatalf("error should name duplicate gate id, got: %v", err)
	}
}

func TestLoadValidateInvalidProviderPolicy(t *testing.T) {
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	teamPath := filepath.Join(dir, "team.yaml")
	data, err := os.ReadFile(teamPath)
	if err != nil {
		t.Fatalf("read team.yaml: %v", err)
	}
	data = []byte(strings.ReplaceAll(string(data), "provider_policy: local-only", "provider_policy: cloud-only"))
	if err := os.WriteFile(teamPath, data, 0o644); err != nil {
		t.Fatalf("write team.yaml: %v", err)
	}

	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	err = cfg.Validate()
	if err == nil {
		t.Fatal("want validate error for invalid provider_policy")
	}
	if !strings.Contains(err.Error(), "provider_policy") {
		t.Fatalf("error should mention provider_policy, got: %v", err)
	}
}

// TestLoadValidateDeployedPipelineFixture loads a copy of the deployed
// repo-root config set (pipeline.yaml + team.yaml + req-policy.md + sources/)
// and pins the M1 gate bindings per plan Ruling 6: G0 (S0), G1/G1b (S1),
// G2 (S4), G3 (S3), G5a/G5b (S5). A drift guard byte-compares the repo-root
// pipeline.yaml against the testdata fixture so the fixture can never
// silently diverge from what is actually deployed.
func TestLoadValidateDeployedPipelineFixture(t *testing.T) {
	cfg, err := Load(filepath.Join("testdata", "deployed"))
	if err != nil {
		t.Fatalf("load deployed fixture: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate deployed fixture: %v", err)
	}

	// Drift guard: the fixture must stay byte-identical to the deployed
	// repo-root pipeline.yaml, otherwise this test validates a config that
	// is no longer in use. The root path is resolved relative to this test
	// file: internal/config -> factory-ai (repo root).
	fixtureData, err := os.ReadFile(filepath.Join("testdata", "deployed", "pipeline.yaml"))
	if err != nil {
		t.Fatalf("read fixture pipeline.yaml: %v", err)
	}
	rootData, err := os.ReadFile(filepath.Join("..", "..", "pipeline.yaml"))
	if err != nil {
		t.Errorf("deployed repo-root pipeline.yaml not readable, drift guard cannot run: %v", err)
	} else if !bytes.Equal(fixtureData, rootData) {
		t.Errorf("testdata/deployed/pipeline.yaml drifted from repo-root pipeline.yaml; re-sync the fixture so this test validates the deployed config")
	}

	// Same drift guard for budget.yaml (M2 task 6): the fixture copy must stay
	// byte-identical to the deployed repo-root budget.yaml.
	fixtureBudget, err := os.ReadFile(filepath.Join("testdata", "deployed", "budget.yaml"))
	if err != nil {
		t.Errorf("fixture budget.yaml not readable, drift guard cannot run: %v", err)
	}
	rootBudget, err := os.ReadFile(filepath.Join("..", "..", "budget.yaml"))
	if err != nil {
		t.Errorf("deployed repo-root budget.yaml not readable, drift guard cannot run: %v", err)
	} else if !bytes.Equal(fixtureBudget, rootBudget) {
		t.Errorf("testdata/deployed/budget.yaml drifted from repo-root budget.yaml; re-sync the fixture so this test validates the deployed config")
	}

	if cfg.Budget.PerProjectTokens <= 0 {
		t.Errorf("deployed budget.yaml must carry a positive per_project_tokens, got %d", cfg.Budget.PerProjectTokens)
	}

	gateTypes := map[string]string{}
	for _, g := range cfg.Pipeline.Gates {
		gateTypes[g.ID] = g.Type
	}
	wantGates := map[string]string{
		"G0":  "human+review",
		"G1":  "human",
		"G1b": "human+review",
		"G2":  "review",
		"G3":  "review",
		"G5a": "human",
		"G5b": "human",
	}
	if len(gateTypes) != len(wantGates) {
		t.Fatalf("declared gates = %v, want exactly %v", gateTypes, wantGates)
	}
	for id, typ := range wantGates {
		if gateTypes[id] != typ {
			t.Errorf("gate %s type = %q, want %q", id, gateTypes[id], typ)
		}
	}

	stageByID := map[string]Stage{}
	for _, s := range cfg.Pipeline.Stages {
		stageByID[s.ID] = s
	}
	if len(stageByID) != 6 {
		t.Fatalf("declared stages = %d, want 6 (S0..S5)", len(stageByID))
	}

	wantBindings := map[string]struct {
		gates   []string
		reviews []string
		outputs []string
	}{
		"S0": {[]string{"G0"}, []string{"requirements-brief"}, []string{"requirements-brief"}},
		"S1": {[]string{"G1", "G1b"}, []string{"quote"}, []string{"quote-ref", "award-plan"}},
		"S2": {[]string{}, []string{}, []string{"delivery-plan"}},
		"S3": {[]string{"G3"}, []string{"acceptance-pack"}, []string{"acceptance-pack"}},
		"S4": {[]string{"G2"}, []string{"acceptance-report"}, []string{"acceptance-report"}},
		"S5": {[]string{"G5a", "G5b"}, []string{}, []string{"launch-checklist", "delivery-package.md"}},
	}
	for id, want := range wantBindings {
		s, ok := stageByID[id]
		if !ok {
			t.Fatalf("stage %s missing", id)
		}
		if !equalStrings(s.Gates, want.gates) {
			t.Errorf("stage %s gates = %v, want %v", id, s.Gates, want.gates)
		}
		if !equalStrings(s.Reviews, want.reviews) {
			t.Errorf("stage %s reviews = %v, want %v", id, s.Reviews, want.reviews)
		}
		if !equalStrings(s.Outputs, want.outputs) {
			t.Errorf("stage %s outputs = %v, want %v", id, s.Outputs, want.outputs)
		}
	}
}

// TestLocalEndpointDefaultedAndValidated pins the local_endpoint contract:
// the key is optional in pipeline.yaml and defaults to the loopback fusion
// gateway, and a configured value must be an http(s) URL (anything else is a
// validation error).
func TestLocalEndpointDefaultedAndValidated(t *testing.T) {
	cfg, err := Load(filepath.Join("testdata", "valid"))
	if err != nil {
		t.Fatalf("load valid fixture: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate valid fixture: %v", err)
	}
	if cfg.Pipeline.LocalEndpoint != "http://127.0.0.1:11432/v1" {
		t.Errorf("local_endpoint default = %q, want http://127.0.0.1:11432/v1", cfg.Pipeline.LocalEndpoint)
	}

	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	pipelinePath := filepath.Join(dir, "pipeline.yaml")
	data, err := os.ReadFile(pipelinePath)
	if err != nil {
		t.Fatalf("read pipeline.yaml: %v", err)
	}
	// prepend a top-level scalar key; the file's first key is currently gates
	data = append([]byte("local_endpoint: \"ftp://example.com/v1\"\n"), data...)
	if err := os.WriteFile(pipelinePath, data, 0o644); err != nil {
		t.Fatalf("write pipeline.yaml: %v", err)
	}
	bad, err := Load(dir)
	if err != nil {
		t.Fatalf("load with local_endpoint set: %v", err)
	}
	err = bad.Validate()
	if err == nil {
		t.Fatal("want validate error for non-http local_endpoint")
	}
	if !strings.Contains(err.Error(), "local_endpoint") {
		t.Errorf("error should name local_endpoint, got: %v", err)
	}
}

// TestNoBudgetFileMeansNoCaps pins the optional-file rule: a config root
// without budget.yaml loads and validates with zero budget caps (the caps
// are inert, dispatch is unrestricted).
func TestNoBudgetFileMeansNoCaps(t *testing.T) {
	cfg, err := Load(filepath.Join("testdata", "valid"))
	if err != nil {
		t.Fatalf("load valid fixture without budget.yaml: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate without budget.yaml: %v", err)
	}
	if cfg.Budget.PerProjectTokens != 0 {
		t.Errorf("PerProjectTokens = %d, want 0 (no cap)", cfg.Budget.PerProjectTokens)
	}
	if len(cfg.Budget.PerStageTokens) != 0 {
		t.Errorf("PerStageTokens = %v, want empty (no caps)", cfg.Budget.PerStageTokens)
	}
}

// TestBudgetFileParsed pins the parse contract: budget.yaml at the config
// root decodes per_project_tokens and per_stage_tokens strictly (unknown
// fields fail closed) into BudgetConfig.
func TestBudgetFileParsed(t *testing.T) {
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	body := "per_project_tokens: 1000000\nper_stage_tokens:\n    S0: 200000\n    S1: 300000\n"
	if err := os.WriteFile(filepath.Join(dir, "budget.yaml"), []byte(body), 0o644); err != nil {
		t.Fatalf("write budget.yaml: %v", err)
	}
	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("load with budget.yaml: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate with budget.yaml: %v", err)
	}
	if cfg.Budget.PerProjectTokens != 1000000 {
		t.Errorf("PerProjectTokens = %d, want 1000000", cfg.Budget.PerProjectTokens)
	}
	if cfg.Budget.PerStageTokens["S0"] != 200000 || cfg.Budget.PerStageTokens["S1"] != 300000 {
		t.Errorf("PerStageTokens = %v, want S0:200000 S1:300000", cfg.Budget.PerStageTokens)
	}
}

// TestBudgetValidateRejectsBadValues pins fail-closed validation: a negative
// project cap and a non-positive stage cap are config errors, never silent
// no-ops.
func TestBudgetValidateRejectsBadValues(t *testing.T) {
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	if err := os.WriteFile(filepath.Join(dir, "budget.yaml"),
		[]byte("per_project_tokens: -5\n"), 0o644); err != nil {
		t.Fatalf("write budget.yaml: %v", err)
	}
	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("load negative project cap: %v", err)
	}
	err = cfg.Validate()
	if err == nil {
		t.Fatal("want validate error for negative per_project_tokens")
	}
	if !strings.Contains(err.Error(), "per_project_tokens") {
		t.Errorf("error should name per_project_tokens, got: %v", err)
	}

	dir = copyFixture(t, filepath.Join("testdata", "valid"))
	if err := os.WriteFile(filepath.Join(dir, "budget.yaml"),
		[]byte("per_stage_tokens:\n    S0: 0\n"), 0o644); err != nil {
		t.Fatalf("write budget.yaml: %v", err)
	}
	cfg, err = Load(dir)
	if err != nil {
		t.Fatalf("load zero stage cap: %v", err)
	}
	err = cfg.Validate()
	if err == nil {
		t.Fatal("want validate error for zero per_stage_tokens entry")
	}
	if !strings.Contains(err.Error(), "S0") {
		t.Errorf("error should name the offending stage, got: %v", err)
	}
}

// TestBudgetUnknownFieldFailsClosed pins strict decoding: an unknown key in
// budget.yaml is a load error, not silently dropped.
func TestBudgetUnknownFieldFailsClosed(t *testing.T) {
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	if err := os.WriteFile(filepath.Join(dir, "budget.yaml"),
		[]byte("per_project_tokens: 1000\nlegacy_key: removed\n"), 0o644); err != nil {
		t.Fatalf("write budget.yaml: %v", err)
	}
	_, err := Load(dir)
	if err == nil {
		t.Fatal("want load error for unknown budget.yaml field")
	}
	if !strings.Contains(err.Error(), "legacy_key") {
		t.Errorf("error should name the unknown field, got: %v", err)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestEmailSourceConfigParsesAndValidates pins the M2 task 8 email source
// schema (inline fixture, not a testdata copy: the deployed sources/email.yaml
// is untracked and no drift guard covers sources/). A full email.yaml parses
// under strict decode and validates; an unknown field fails the strict
// decode; a selection rule with an unknown field or an empty matches value
// fails validation; an inline-URL credential always fails validation.
func TestEmailSourceConfigParsesAndValidates(t *testing.T) {
	emailYAML := `kind: email
credential: factory-ai-email-imap
host: imap.example.com
username: leads@example.com
folder: INBOX
poll_limit: 20
rules:
  - field: subject
    matches: quotation
  - field: from
    matches: acme
`
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	if err := os.WriteFile(filepath.Join(dir, "sources", "email.yaml"), []byte(emailYAML), 0o644); err != nil {
		t.Fatalf("write email.yaml: %v", err)
	}
	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("load config with email source: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate config with email source: %v", err)
	}
	src, ok := cfg.Sources["email"]
	if !ok {
		t.Fatal("email source missing from cfg.Sources")
	}
	if src.Kind != "email" || src.Credential != "factory-ai-email-imap" ||
		src.Host != "imap.example.com" || src.Username != "leads@example.com" ||
		src.Folder != "INBOX" || src.PollLimit != 20 || len(src.Rules) != 2 {
		t.Errorf("email source decoded wrong: %+v", src)
	}
	if src.Rules[0].Field != "subject" || src.Rules[0].Matches != "quotation" {
		t.Errorf("rule[0] = %+v, want subject/quotation", src.Rules[0])
	}

	writeEmail := func(content string) (*Config, error) {
		t.Helper()
		d := copyFixture(t, filepath.Join("testdata", "valid"))
		if err := os.WriteFile(filepath.Join(d, "sources", "email.yaml"), []byte(content), 0o644); err != nil {
			t.Fatalf("write email.yaml: %v", err)
		}
		return Load(d)
	}

	// An unknown email source field fails the strict decode at Load time —
	// the same rule probeP1 applies to every sources/*.yaml.
	if _, err := writeEmail("kind: email\nbogus: true\n"); err == nil || !strings.Contains(err.Error(), "bogus") {
		t.Errorf("unknown email source field must fail the strict decode, got %v", err)
	}
	if cfg, err := writeEmail("kind: email\nrules:\n  - field: topic\n    matches: x\n"); err != nil || cfg.Validate() == nil || !strings.Contains(cfg.Validate().Error(), "field") {
		t.Errorf("unknown rule field must fail validation naming the field, got %v", err)
	}
	if cfg, err := writeEmail("kind: email\nrules:\n  - field: subject\n    matches: \"  \"\n"); err != nil || cfg.Validate() == nil || !strings.Contains(cfg.Validate().Error(), "matches") {
		t.Errorf("empty matches must fail validation, got %v", err)
	}
	if cfg, err := writeEmail("kind: email\ncredential: smtp://user:pass@h\n"); err != nil || cfg.Validate() == nil || !strings.Contains(cfg.Validate().Error(), "credential") {
		t.Errorf("inline-URL credential must fail validation, got %v", err)
	}
	// Missing credential / empty rules are NOT validation errors: polling
	// stays disabled and readiness degrades instead (fail-closed at probe).
	if cfg, err := writeEmail("kind: email\n"); err != nil || cfg.Validate() != nil {
		t.Errorf("bare email source must load (polling disabled), got %v", err)
	}
}

// TestPlatformSourceConfigParsesAndValidates pins the M2 task 9 platform
// connector schema (inline fixture, not a testdata copy: the deployed
// sources/platform.yaml is untracked and no drift guard covers sources/).
// A full active platform.yaml parses under strict decode and validates; an
// unknown field fails the strict decode; a bad poll_interval, a non-http(s)
// api_base, or a credential with an incomplete API/OAuth config fails
// validation; an all-empty source loads and validates (dormant v1 state).
func TestPlatformSourceConfigParsesAndValidates(t *testing.T) {
	platformYAML := `kind: platform
credential: factory-ai-platform-oauth
api_base: https://api.example.com/v1
poll_interval: 90s
poll_limit: 40
selection:
  query: booking website
  categories:
    - web
oauth:
  client_id: cid
  authorize_url: https://auth.example.com/oauth/authorize
  token_url: https://auth.example.com/oauth/token
  scopes:
    - listings:read
    - messages:read
`
	writePlatform := func(content string) (*Config, error) {
		t.Helper()
		d := copyFixture(t, filepath.Join("testdata", "valid"))
		if err := os.WriteFile(filepath.Join(d, "sources", "platform.yaml"), []byte(content), 0o644); err != nil {
			t.Fatalf("write platform.yaml: %v", err)
		}
		cfg, err := Load(d)
		if err != nil {
			return nil, err
		}
		return cfg, cfg.Validate()
	}

	cfg, err := writePlatform(platformYAML)
	if err != nil {
		t.Fatalf("load config with platform source: %v", err)
	}
	src, ok := cfg.Sources["platform"]
	if !ok {
		t.Fatal("platform source missing from cfg.Sources")
	}
	if src.Kind != "platform" || src.Credential != "factory-ai-platform-oauth" ||
		src.APIBase != "https://api.example.com/v1" || src.PollInterval != "90s" ||
		src.PollLimit != 40 || src.Selection.Query != "booking website" ||
		len(src.Selection.Categories) != 1 || src.OAuth.ClientID != "cid" ||
		len(src.OAuth.Scopes) != 2 {
		t.Errorf("platform source decoded wrong: %+v", src)
	}

	// An unknown platform source field fails the strict decode at Load time.
	if _, err := writePlatform("kind: platform\nbogus: true\n"); err == nil || !strings.Contains(err.Error(), "bogus") {
		t.Errorf("unknown platform source field must fail the strict decode, got %v", err)
	}
	if _, err := writePlatform("kind: platform\npoll_interval: bogus\n"); err == nil || !strings.Contains(err.Error(), "poll_interval") {
		t.Errorf("bad poll_interval must fail validation, got %v", err)
	}
	if _, err := writePlatform("kind: platform\npoll_interval: 0s\n"); err == nil || !strings.Contains(err.Error(), "poll_interval") {
		t.Errorf("non-positive poll_interval must fail validation, got %v", err)
	}
	if _, err := writePlatform("kind: platform\ncredential: c\napi_base: ftp://h\n"); err == nil || !strings.Contains(err.Error(), "api_base") {
		t.Errorf("non-http api_base must fail validation, got %v", err)
	}
	// Declaring a credential declares the source active: a partial API or
	// OAuth config must fail closed instead of half-polling.
	if _, err := writePlatform("kind: platform\ncredential: c\n"); err == nil || !strings.Contains(err.Error(), "api_base") {
		t.Errorf("credential without api_base must fail validation, got %v", err)
	}
	if _, err := writePlatform("kind: platform\ncredential: c\napi_base: https://api.example.com/v1\n"); err == nil || !strings.Contains(err.Error(), "oauth") {
		t.Errorf("credential without oauth block must fail validation, got %v", err)
	}
	// Inline-URL credentials fail for the platform source too.
	if _, err := writePlatform("kind: platform\ncredential: https://user:pass@h\n"); err == nil || !strings.Contains(err.Error(), "credential") {
		t.Errorf("inline-URL credential must fail validation, got %v", err)
	}
	// The all-empty source is the deployed dormant state: it must load.
	if cfg, err := writePlatform("kind: platform\n"); err != nil || cfg.Validate() != nil {
		t.Errorf("bare platform source must load (dormant), got %v", err)
	}
}

// TestNoRatesFileMeansZeroConfig pins the optional-file contract: a config
// root without rates.yaml loads with the zero RatesConfig (no rates, no
// threshold override) and is not an error.
func TestNoRatesFileMeansZeroConfig(t *testing.T) {
	cfg, err := Load(filepath.Join("testdata", "valid"))
	if err != nil {
		t.Fatalf("load valid fixture without rates.yaml: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate without rates.yaml: %v", err)
	}
	if cfg.Rates.Currency != "" || cfg.Rates.VarianceThresholdPct != 0 || len(cfg.Rates.Roles) != 0 {
		t.Errorf("Rates = %+v, want zero config", cfg.Rates)
	}
}

// TestRatesFileParsed pins the rates.yaml schema: currency, the variance
// threshold, and per-role reference rates decode strictly into RatesConfig.
func TestRatesFileParsed(t *testing.T) {
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	body := "currency: CNY\nvariance_threshold_pct: 20\nroles:\n    req:\n        hourly_rate: 0\n        unit: CNY/hour\n"
	if err := os.WriteFile(filepath.Join(dir, "rates.yaml"), []byte(body), 0o644); err != nil {
		t.Fatalf("write rates.yaml: %v", err)
	}
	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("load with rates.yaml: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate with rates.yaml: %v", err)
	}
	if cfg.Rates.Currency != "CNY" {
		t.Errorf("Currency = %q, want CNY", cfg.Rates.Currency)
	}
	if cfg.Rates.VarianceThresholdPct != 20 {
		t.Errorf("VarianceThresholdPct = %v, want 20", cfg.Rates.VarianceThresholdPct)
	}
	if cfg.Rates.Roles["req"].HourlyRate != 0 || cfg.Rates.Roles["req"].Unit != "CNY/hour" {
		t.Errorf("Roles[req] = %+v, want hourly_rate 0 unit CNY/hour", cfg.Rates.Roles["req"])
	}
}

// TestRatesValidateRejectsBadValues pins fail-closed validation: a negative
// threshold or a negative per-role rate is a config error.
func TestRatesValidateRejectsBadValues(t *testing.T) {
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	if err := os.WriteFile(filepath.Join(dir, "rates.yaml"),
		[]byte("currency: CNY\nvariance_threshold_pct: -1\n"), 0o644); err != nil {
		t.Fatalf("write rates.yaml: %v", err)
	}
	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("load negative threshold: %v", err)
	}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "variance_threshold_pct") {
		t.Errorf("negative variance_threshold_pct must fail validation, got %v", err)
	}

	dir = copyFixture(t, filepath.Join("testdata", "valid"))
	if err := os.WriteFile(filepath.Join(dir, "rates.yaml"),
		[]byte("currency: CNY\nroles:\n    req:\n        hourly_rate: -3\n"), 0o644); err != nil {
		t.Fatalf("write rates.yaml: %v", err)
	}
	cfg, err = Load(dir)
	if err != nil {
		t.Fatalf("load negative role rate: %v", err)
	}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "req") {
		t.Errorf("negative role rate must fail validation naming the role, got %v", err)
	}
}

// TestRatesConfigStrictParse pins strict decoding: an unknown key in
// rates.yaml is a load error, not silently dropped.
func TestRatesConfigStrictParse(t *testing.T) {
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	if err := os.WriteFile(filepath.Join(dir, "rates.yaml"),
		[]byte("currency: CNY\nlegacy_key: removed\n"), 0o644); err != nil {
		t.Fatalf("write rates.yaml: %v", err)
	}
	_, err := Load(dir)
	if err == nil {
		t.Fatal("want load error for unknown rates.yaml field")
	}
	if !strings.Contains(err.Error(), "rates.yaml") || !strings.Contains(err.Error(), "legacy_key") {
		t.Errorf("error should name rates.yaml and the unknown field, got: %v", err)
	}
}

// TestRatesDeployedFixture pins the committed deployed rates.yaml fixture:
// it loads and validates, carries the documented defaults, and stays
// byte-identical to the deployed repo-root rates.yaml whenever that file
// exists (the deployed root currently ships none — the fixture then documents
// the defaults a future deployment adopts).
func TestRatesDeployedFixture(t *testing.T) {
	fixturePath := filepath.Join("..", "..", "testdata", "deployed", "rates.yaml")
	fixtureData, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Fatalf("read deployed rates fixture %s: %v", fixturePath, err)
	}
	dir := copyFixture(t, filepath.Join("testdata", "valid"))
	if err := os.WriteFile(filepath.Join(dir, "rates.yaml"), fixtureData, 0o644); err != nil {
		t.Fatalf("seed rates.yaml: %v", err)
	}
	cfg, err := Load(dir)
	if err != nil {
		t.Fatalf("load deployed rates fixture: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate deployed rates fixture: %v", err)
	}
	if cfg.Rates.Currency != "CNY" {
		t.Errorf("fixture Currency = %q, want CNY", cfg.Rates.Currency)
	}
	if cfg.Rates.VarianceThresholdPct != 20 {
		t.Errorf("fixture VarianceThresholdPct = %v, want 20", cfg.Rates.VarianceThresholdPct)
	}
	if len(cfg.Rates.Roles) == 0 {
		t.Errorf("fixture roles empty, want the per-role reference rates")
	}
	rootData, rootErr := os.ReadFile(filepath.Join("..", "..", "rates.yaml"))
	if rootErr != nil {
		t.Logf("deployed repo-root rates.yaml not present (%v), drift guard skipped: fixture documents the defaults", rootErr)
		return
	}
	if !bytes.Equal(fixtureData, rootData) {
		t.Errorf("testdata/deployed/rates.yaml drifted from repo-root rates.yaml; re-sync the fixture so it stays byte-identical to the deployed config")
	}
}

func TestValidateStageKind(t *testing.T) {
	cfg, err := Load(filepath.Join("testdata", "valid"))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	cfg.Pipeline.Stages[0].Kind = StageKindBuild
	if err := cfg.Validate(); err != nil {
		t.Errorf("build kind must validate: %v", err)
	}
	cfg.Pipeline.Stages[0].Kind = "deploy"
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "invalid kind") {
		t.Errorf("unknown kind must fail, got %v", err)
	}
}
