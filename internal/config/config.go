package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Accepted enum values, fail-closed: anything else is a validation error.
var (
	validGateTypes = map[string]bool{
		"human":        true,
		"review":       true,
		"human+review": true,
	}
	validProviderPolicies = map[string]bool{
		"local-only":                  true,
		"cloud-allowed-with-approval": true,
	}
	validSourceKinds = map[string]bool{
		"email":    true,
		"platform": true,
		"upload":   true,
		"manual":   true,
	}

	// defaultLocalEndpoint is the fusion-gateway OpenAI-compatible base URL
	// on the loopback interface; pipeline.yaml omits local_endpoint in the
	// common single-host deployment, so Load stamps it in.
	defaultLocalEndpoint = "http://127.0.0.1:11432/v1"
)

type Config struct {
	PolicyPath string
	Team       TeamConfig
	Pipeline   PipelineConfig
	Sources    map[string]SourceConfig
	// Budget carries the optional token budget caps from budget.yaml. The
	// zero value (missing file) means no caps — dispatch is unrestricted.
	Budget BudgetConfig
	// Rates carries the optional retro reference rates from rates.yaml (M3a
	// W3). The zero value (missing file) means no rates — the retro builder
	// then uses the documented defaults (DefaultCurrency,
	// DefaultVarianceThresholdPct) and records no reference-rate table.
	Rates RatesConfig
}

// BudgetConfig is the M2 task 6 token budget caps: a project-wide ceiling and
// optional per-stage ceilings over recorded tokens_in+tokens_out. A zero
// PerProjectTokens (key absent) means no project cap; a stage cap present in
// the map applies to that stage only.
type BudgetConfig struct {
	PerProjectTokens int64            `yaml:"per_project_tokens"`
	PerStageTokens   map[string]int64 `yaml:"per_stage_tokens"`
}

// Documented defaults for the optional rates.yaml (M3a retro): when the file
// is absent the retro builder falls back to these values instead of failing —
// rates are reference data, never a computation input.
const (
	DefaultCurrency             = "CNY"
	DefaultVarianceThresholdPct = 20.0
)

// RatesConfig is the M3a rates.yaml schema: the retro currency, the S2
// variance-note threshold in percent, and per-role reference rates. The role
// rates are reference data recorded verbatim into the retro markdown — they
// are never used to compute variance (controller ruling: variance is quote
// price vs machine-readable actuals only).
type RatesConfig struct {
	Currency             string              `yaml:"currency"`
	VarianceThresholdPct float64             `yaml:"variance_threshold_pct"`
	Roles                map[string]RoleRate `yaml:"roles"`
}

// RoleRate is one per-role reference rate entry. Unit is a free-form label
// (e.g. "CNY/hour") recorded verbatim next to the rate.
type RoleRate struct {
	HourlyRate float64 `yaml:"hourly_rate"`
	Unit       string  `yaml:"unit"`
}

type TeamConfig struct {
	Workers []Worker `yaml:"workers"`
}

type PipelineConfig struct {
	Gates  []Gate  `yaml:"gates"`
	Stages []Stage `yaml:"stages"`
	// LocalEndpoint is the local LLM endpoint the privacy leg probes before a
	// local-only member run. Optional in pipeline.yaml — Load fills the
	// fusion-gateway default when absent; Validate requires an http(s) URL.
	LocalEndpoint string `yaml:"local_endpoint"`
}

// Stage.Gates is plural per ledger ruling: stage S1 carries two gates
// (G1 quote approval + G1b award).
type Stage struct {
	ID      string   `yaml:"id"`
	Role    string   `yaml:"role"`
	Gates   []string `yaml:"gates"`
	Inputs  []string `yaml:"inputs"`
	Outputs []string `yaml:"outputs"`
	Reviews []string `yaml:"reviews"`
	// Kind selects the stage's work mode. Empty (or "doc") is the original
	// document stage: read-only member, the run report becomes the output
	// artifacts. "build" is a code-producing stage: the member writes the
	// runnable product into the project tree (<artifacts>/<code>/product/) with
	// write-capable file tools, the run report becomes the output artifacts,
	// and an ok run that left the product directory empty is recorded as
	// failed (a refusal or a plan-only answer is never a delivery).
	Kind string `yaml:"kind,omitempty"`
}

// Stage kinds (pipeline.yaml stages[].kind).
const (
	StageKindDoc   = "doc"
	StageKindBuild = "build"
)

// IsBuild reports whether s is a code-producing stage.
func (s Stage) IsBuild() bool { return s.Kind == StageKindBuild }

type Gate struct {
	ID   string `yaml:"id"`
	Type string `yaml:"type"`
}

type Worker struct {
	Name           string `yaml:"name"`
	CLI            string `yaml:"cli"`
	ProviderPolicy string `yaml:"provider_policy"`
	ModelFamily    string `yaml:"model_family"`
	WorkDir        string `yaml:"work_dir"`

	// Optional per-role tuning (all zero values keep the previous fixed
	// behaviour). They are passed through to the agent-studio team
	// definition (teams.register member fields) except RunTimeoutMinutes,
	// which bounds the factory-ai side run deadline.
	//
	// Label is the operator-facing display name (any text); Name stays the
	// stable identifier that pipeline.yaml stage roles reference.
	Label string `yaml:"label,omitempty"`
	// Description is the member role text the studio injects into briefs.
	Description string `yaml:"description,omitempty"`
	// ModelTier is the studio kernel tier hint: "" (policy decides),
	// "cheap" or "strong".
	ModelTier string `yaml:"model_tier,omitempty"`
	// Model pins the role to one model the studio gateway serves (for
	// example the model of one of the operator's console workers); "" keeps
	// the gateway default. Passed as the teams.register member "model".
	Model string `yaml:"model,omitempty"`
	// BudgetTokens is the per-run member token budget; 0 = default.
	BudgetTokens int `yaml:"budget_tokens,omitempty"`
	// MaxConcurrency is the member's parallel run limit; 0 = 1.
	MaxConcurrency int `yaml:"max_concurrency,omitempty"`
	// PermissionMode is the member tool permission mode; "" = default.
	PermissionMode string `yaml:"permission_mode,omitempty"`
	// ToolAllowlist is the member's tool surface; empty = the read-only file
	// tools (agent-studio itself gives an allowlist-less member no tools).
	ToolAllowlist []string `yaml:"tool_allowlist,omitempty"`
	// Context is the resident per-member brief the studio prepends.
	Context string `yaml:"context,omitempty"`
	// RunTimeoutMinutes bounds one member run; 0 = the 30 minute default.
	RunTimeoutMinutes int `yaml:"run_timeout_minutes,omitempty"`
}

// Worker tuning bounds, fail-closed at Validate.
const (
	MaxWorkerBudgetTokens   = 5_000_000
	MaxWorkerConcurrency    = 8
	MaxWorkerRunTimeoutMins = 240
	MaxWorkerContextBytes   = 8 * 1024
	MaxWorkerToolAllowlist  = 64
	MaxWorkerModelBytes     = 200
)

var (
	validModelTiers      = map[string]bool{"": true, "cheap": true, "strong": true}
	validPermissionModes = map[string]bool{"": true, "default": true, "acceptEdits": true, "plan": true, "bypassPermissions": true}
	workerNamePattern    = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
)

// ValidateNewWorkerName enforces the identifier shape for roles created
// through team.update. Existing deployed names are not re-checked (Validate
// stays backward compatible with hand-written team.yaml files).
func ValidateNewWorkerName(name string) error {
	if !workerNamePattern.MatchString(name) {
		return fmt.Errorf("worker name %q must match %s", name, workerNamePattern.String())
	}
	return nil
}

// ValidateWorker checks one worker's identity and optional tuning fields.
// Exported so the team.update RPC rejects a bad edit before any file write.
func ValidateWorker(w Worker) error {
	if w.Name == "" {
		return errors.New("team worker has empty name")
	}
	if !validProviderPolicies[w.ProviderPolicy] {
		return fmt.Errorf("worker %q has invalid provider_policy %q (want local-only or cloud-allowed-with-approval)", w.Name, w.ProviderPolicy)
	}
	if !validModelTiers[w.ModelTier] {
		return fmt.Errorf("worker %q has invalid model_tier %q (want empty, cheap or strong)", w.Name, w.ModelTier)
	}
	if len(w.Model) > MaxWorkerModelBytes || strings.ContainsAny(w.Model, " \t\r\n") {
		return fmt.Errorf("worker %q has invalid model %q (no spaces, at most %d bytes)", w.Name, w.Model, MaxWorkerModelBytes)
	}
	if !validPermissionModes[w.PermissionMode] {
		return fmt.Errorf("worker %q has invalid permission_mode %q", w.Name, w.PermissionMode)
	}
	if w.BudgetTokens < 0 || w.BudgetTokens > MaxWorkerBudgetTokens {
		return fmt.Errorf("worker %q budget_tokens %d out of range 0..%d", w.Name, w.BudgetTokens, MaxWorkerBudgetTokens)
	}
	if w.MaxConcurrency < 0 || w.MaxConcurrency > MaxWorkerConcurrency {
		return fmt.Errorf("worker %q max_concurrency %d out of range 0..%d", w.Name, w.MaxConcurrency, MaxWorkerConcurrency)
	}
	if w.RunTimeoutMinutes < 0 || w.RunTimeoutMinutes > MaxWorkerRunTimeoutMins {
		return fmt.Errorf("worker %q run_timeout_minutes %d out of range 0..%d", w.Name, w.RunTimeoutMinutes, MaxWorkerRunTimeoutMins)
	}
	if len(w.Context) > MaxWorkerContextBytes {
		return fmt.Errorf("worker %q context is %d bytes (max %d)", w.Name, len(w.Context), MaxWorkerContextBytes)
	}
	if len(w.ToolAllowlist) > MaxWorkerToolAllowlist {
		return fmt.Errorf("worker %q tool_allowlist has %d entries (max %d)", w.Name, len(w.ToolAllowlist), MaxWorkerToolAllowlist)
	}
	for _, t := range w.ToolAllowlist {
		if strings.TrimSpace(t) == "" {
			return fmt.Errorf("worker %q tool_allowlist has an empty entry", w.Name)
		}
	}
	return nil
}

// SourceConfig is one sources/*.yaml file. Kind is the M0 field; the email
// fields (M2 task 8) are only used when kind is email, the platform fields
// (M2 task 9) only when kind is platform — other sources leave them unset,
// and strict decode still rejects unknown keys for every kind.
type SourceConfig struct {
	Kind string `yaml:"kind"`
	// Credential is the bare keychain reference the runtime resolves the
	// source secret (IMAP password, OAuth client secret) from — never an
	// inline secret (no "://" scheme). Empty credential = the source stays
	// dormant (no polling), which is the deliberate v1 platform state.
	Credential string `yaml:"credential"`
	// Host and Username are the non-secret IMAP account fields.
	Host     string `yaml:"host"`
	Username string `yaml:"username"`
	// Folder overrides the IMAP folder (default INBOX); PollLimit caps one
	// poll batch.
	Folder    string `yaml:"folder"`
	PollLimit int    `yaml:"poll_limit"`
	// Rules are the email selection rules (OR-combined). An empty rule set
	// means the email source selects nothing — polling stays disabled.
	Rules []SourceRule `yaml:"rules"`
	// Platform connector fields (M2 task 9): APIBase is the contract REST
	// base URL, PollInterval a duration string ("90s", "2m"; default 1m),
	// Selection narrows which listings are fetched, OAuth carries the
	// non-secret OAuth2 client fields. All empty = dormant.
	APIBase      string            `yaml:"api_base"`
	PollInterval string            `yaml:"poll_interval"`
	Selection    PlatformSelection `yaml:"selection"`
	OAuth        PlatformOAuth     `yaml:"oauth"`
}

// PlatformSelection narrows which platform listings the connector fetches:
// a free-form search query plus optional category filter. Both optional.
type PlatformSelection struct {
	Query      string   `yaml:"query"`
	Categories []string `yaml:"categories"`
}

// PlatformOAuth carries the non-secret OAuth2 authorization-code client
// fields. The client secret is resolved from the keychain via the source's
// credential reference — never declared here.
type PlatformOAuth struct {
	ClientID     string   `yaml:"client_id"`
	AuthorizeURL string   `yaml:"authorize_url"`
	TokenURL     string   `yaml:"token_url"`
	Scopes       []string `yaml:"scopes"`
}

// SourceRule is one email selection rule: the case-insensitive substring
// Matches must appear in the named Field (subject, from, or body).
type SourceRule struct {
	Field   string `yaml:"field"`
	Matches string `yaml:"matches"`
}

func Load(dir string) (*Config, error) {
	policyPath := filepath.Join(dir, "req-policy.md")
	data, err := os.ReadFile(policyPath)
	if err != nil {
		return nil, fmt.Errorf("read req-policy.md: %w", err)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("req-policy.md is empty")
	}
	cfg := &Config{PolicyPath: policyPath}

	if err := decodeFile(filepath.Join(dir, "team.yaml"), &cfg.Team); err != nil {
		return nil, fmt.Errorf("team.yaml: %w", err)
	}
	if err := decodeFile(filepath.Join(dir, "pipeline.yaml"), &cfg.Pipeline); err != nil {
		return nil, fmt.Errorf("pipeline.yaml: %w", err)
	}
	if strings.TrimSpace(cfg.Pipeline.LocalEndpoint) == "" {
		cfg.Pipeline.LocalEndpoint = defaultLocalEndpoint
	}
	sources, err := loadSources(filepath.Join(dir, "sources"))
	if err != nil {
		return nil, err
	}
	cfg.Sources = sources
	budget, err := loadBudget(filepath.Join(dir, "budget.yaml"))
	if err != nil {
		return nil, fmt.Errorf("budget.yaml: %w", err)
	}
	cfg.Budget = budget
	rates, err := loadRates(filepath.Join(dir, "rates.yaml"))
	if err != nil {
		return nil, fmt.Errorf("rates.yaml: %w", err)
	}
	cfg.Rates = rates
	log.Printf("factory-ai config loaded dir=%s workers=%d stages=%d gates=%d sources=%d budget_project_cap=%d budget_stage_caps=%d rates_roles=%d rates_currency=%s rates_threshold=%g",
		dir, len(cfg.Team.Workers), len(cfg.Pipeline.Stages), len(cfg.Pipeline.Gates), len(cfg.Sources),
		cfg.Budget.PerProjectTokens, len(cfg.Budget.PerStageTokens), len(cfg.Rates.Roles), cfg.Rates.Currency, cfg.Rates.VarianceThresholdPct)
	return cfg, nil
}

// loadBudget reads the optional budget.yaml (M2 task 6): a missing file means
// no caps and is not an error; a present file is decoded strictly (unknown
// fields fail closed). An empty file is a decode error, same as the other
// config files.
func loadBudget(path string) (BudgetConfig, error) {
	var b BudgetConfig
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return b, nil
		}
		return b, fmt.Errorf("read: %w", err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&b); err != nil {
		if errors.Is(err, io.EOF) {
			return b, errors.New("file is empty")
		}
		return b, fmt.Errorf("decode: %w", err)
	}
	return b, nil
}

// loadRates reads the optional rates.yaml (M3a W3): a missing file means no
// rates and is not an error (the retro builder falls back to the documented
// defaults); a present file is decoded strictly (unknown fields fail closed).
// An empty file is a decode error, same as the other config files.
func loadRates(path string) (RatesConfig, error) {
	var r RatesConfig
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return r, nil
		}
		return r, fmt.Errorf("read: %w", err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&r); err != nil {
		if errors.Is(err, io.EOF) {
			return r, errors.New("file is empty")
		}
		return r, fmt.Errorf("decode: %w", err)
	}
	return r, nil
}

// decodeFile reads one yaml file strictly: unknown fields fail closed.
func decodeFile(path string, out any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(out); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("file is empty")
		}
		return fmt.Errorf("decode: %w", err)
	}
	return nil
}

// LoadSource decodes one source yaml (sources/<source>.yaml) strictly —
// the single-file reload source.rules.apply uses after its atomic write.
func LoadSource(dir, source string) (SourceConfig, error) {
	var src SourceConfig
	if err := decodeFile(filepath.Join(dir, "sources", source+".yaml"), &src); err != nil {
		return SourceConfig{}, fmt.Errorf("sources/%s.yaml: %w", source, err)
	}
	return src, nil
}

func loadSources(dir string) (map[string]SourceConfig, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read sources dir: %w", err)
	}
	sources := map[string]SourceConfig{}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		var src SourceConfig
		if err := decodeFile(filepath.Join(dir, e.Name()), &src); err != nil {
			return nil, fmt.Errorf("sources/%s: %w", e.Name(), err)
		}
		sources[strings.TrimSuffix(e.Name(), ".yaml")] = src
	}
	if len(sources) == 0 {
		return nil, fmt.Errorf("sources dir %s contains no .yaml files", dir)
	}
	return sources, nil
}

func (c *Config) Validate() error {
	// Budget caps fail closed: a negative project cap is always an error
	// (zero means no cap); a stage map entry only exists when written, so it
	// must be positive.
	if c.Budget.PerProjectTokens < 0 {
		return fmt.Errorf("budget per_project_tokens %d must be positive when set", c.Budget.PerProjectTokens)
	}
	for stage, stageCap := range c.Budget.PerStageTokens {
		if stageCap <= 0 {
			return fmt.Errorf("budget per_stage_tokens[%s] = %d must be positive when set", stage, stageCap)
		}
	}

	// Rates fail closed: a negative threshold or a negative per-role
	// reference rate is always an error; zero values mean "unset" and fall
	// back to the documented defaults.
	if c.Rates.VarianceThresholdPct < 0 {
		return fmt.Errorf("rates variance_threshold_pct %g must not be negative", c.Rates.VarianceThresholdPct)
	}
	for role, rate := range c.Rates.Roles {
		if rate.HourlyRate < 0 {
			return fmt.Errorf("rates roles[%s].hourly_rate %g must not be negative", role, rate.HourlyRate)
		}
	}

	if c.Pipeline.LocalEndpoint != "" {
		u, err := url.Parse(c.Pipeline.LocalEndpoint)
		if err != nil {
			return fmt.Errorf("pipeline local_endpoint %q: %w", c.Pipeline.LocalEndpoint, err)
		}
		if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("pipeline local_endpoint %q must be an http(s) URL with a host", c.Pipeline.LocalEndpoint)
		}
	}

	workers := map[string]bool{}
	for _, w := range c.Team.Workers {
		if err := ValidateWorker(w); err != nil {
			return err
		}
		if workers[w.Name] {
			return fmt.Errorf("team worker %q declared twice", w.Name)
		}
		workers[w.Name] = true
	}

	gates := map[string]bool{}
	for _, g := range c.Pipeline.Gates {
		if g.ID == "" {
			return errors.New("gate has empty id")
		}
		if gates[g.ID] {
			return fmt.Errorf("gate id %q declared twice", g.ID)
		}
		gates[g.ID] = true
		if !validGateTypes[g.Type] {
			return fmt.Errorf("gate %q has invalid type %q (want human, review, or human+review)", g.ID, g.Type)
		}
	}

	stages := map[string]bool{}
	for _, s := range c.Pipeline.Stages {
		if s.ID == "" {
			return errors.New("stage has empty id")
		}
		if stages[s.ID] {
			return fmt.Errorf("stage id %q declared twice", s.ID)
		}
		stages[s.ID] = true
		if s.Role == "" {
			return fmt.Errorf("stage %q has empty role", s.ID)
		}
		if s.Kind != "" && s.Kind != StageKindDoc && s.Kind != StageKindBuild {
			return fmt.Errorf("stage %q has invalid kind %q (want doc or build)", s.ID, s.Kind)
		}
		if !workers[s.Role] {
			return fmt.Errorf("stage %q role %q not found in team workers", s.ID, s.Role)
		}
		for _, gateID := range s.Gates {
			if !gates[gateID] {
				return fmt.Errorf("stage %q references undeclared gate %q", s.ID, gateID)
			}
		}
		for _, name := range s.Inputs {
			if strings.TrimSpace(name) == "" {
				return fmt.Errorf("stage %q has empty input artifact name", s.ID)
			}
		}
		for _, name := range s.Outputs {
			if strings.TrimSpace(name) == "" {
				return fmt.Errorf("stage %q has empty output artifact name", s.ID)
			}
		}
		for _, name := range s.Reviews {
			if strings.TrimSpace(name) == "" {
				return fmt.Errorf("stage %q has empty review artifact name", s.ID)
			}
		}
	}

	for _, name := range sortedSourceKeys(c.Sources) {
		src := c.Sources[name]
		if !validSourceKinds[src.Kind] {
			return fmt.Errorf("source %q has invalid kind %q (want email, platform, upload, or manual)", name, src.Kind)
		}
		if src.Kind == "email" {
			if err := validateEmailSource(src); err != nil {
				return fmt.Errorf("source %q: %w", name, err)
			}
		}
		if src.Kind == "platform" {
			if err := validatePlatformSource(src); err != nil {
				return fmt.Errorf("source %q: %w", name, err)
			}
		}
	}
	return nil
}

// validateEmailSource checks the email source fields that ARE set: the
// credential must stay a bare keychain service name (an inline URL with
// embedded credentials or a "keychain:" scheme prefix is always a config
// error), and every selection rule must name a known field with a non-empty
// matches value. A missing credential or an empty rule set is NOT a Load
// error — polling simply stays disabled and the readiness P1 email leg
// degrades (fail-closed).
func validateEmailSource(src SourceConfig) error {
	if err := validateCredentialRef(src.Credential); err != nil {
		return err
	}
	for _, rule := range src.Rules {
		switch rule.Field {
		case "subject", "from", "body":
		default:
			return fmt.Errorf("selection rule field %q must be subject, from, or body", rule.Field)
		}
		if strings.TrimSpace(rule.Matches) == "" {
			return errors.New("selection rule has an empty matches value")
		}
	}
	return nil
}

// validatePlatformSource checks the platform connector fields that ARE set
// (M2 task 9). Empty credentials are allowed — that is the deliberate
// dormant v1 state — but a source that declares a credential is declaring
// itself active and must then carry a complete, sane contract API + OAuth
// configuration (fail closed on partial activation instead of half-polling).
func validatePlatformSource(src SourceConfig) error {
	if err := validateCredentialRef(src.Credential); err != nil {
		return err
	}
	active := strings.TrimSpace(src.Credential) != ""
	if src.APIBase != "" {
		if err := validateHTTPURL(src.APIBase); err != nil {
			return fmt.Errorf("api_base %q: %w", src.APIBase, err)
		}
	} else if active {
		return errors.New("credential set but api_base missing: declare the contract API base or drop the credential")
	}
	if src.PollInterval != "" {
		d, err := time.ParseDuration(src.PollInterval)
		if err != nil {
			return fmt.Errorf("poll_interval %q is not a duration (want e.g. 90s or 2m)", src.PollInterval)
		}
		if d <= 0 {
			return fmt.Errorf("poll_interval %q must be positive", src.PollInterval)
		}
	}
	for _, u := range []string{src.OAuth.AuthorizeURL, src.OAuth.TokenURL} {
		if u != "" {
			if err := validateHTTPURL(u); err != nil {
				return fmt.Errorf("oauth url %q: %w", u, err)
			}
		}
	}
	if active {
		if src.OAuth.ClientID == "" || src.OAuth.AuthorizeURL == "" || src.OAuth.TokenURL == "" {
			return errors.New("credential set but oauth client_id/authorize_url/token_url incomplete: declare all three or drop the credential")
		}
	}
	return nil
}

// validateCredentialRef enforces the shared credential-reference convention:
// a bare keychain service name. Inline "://" URLs carry embedded secrets and
// a "keychain:" scheme prefix double-encodes the reference — both are config
// errors. Empty is allowed (dormant source).
func validateCredentialRef(ref string) error {
	if strings.Contains(ref, "://") {
		return errors.New("credential looks like an inline URL with embedded credentials, not a keychain ref")
	}
	if strings.Contains(ref, ":") {
		return errors.New(`credential must be a bare keychain service name (drop the "keychain:" prefix)`)
	}
	return nil
}

// validateHTTPURL requires an http(s) URL with a host.
func validateHTTPURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("must be an http(s) URL with a host")
	}
	return nil
}

func sortedSourceKeys(m map[string]SourceConfig) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
