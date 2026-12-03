package rpc

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/dispatch"
	"gopkg.in/yaml.v3"
)

// teamSyncDeadline bounds the studio round trip team.update/team.sync make.
const teamSyncDeadline = 20 * time.Second

// teamWorkerPayload is one team.yaml worker on the wire (snake_case, the
// same field names as the yaml file).
type teamWorkerPayload struct {
	Name              string   `json:"name"`
	Label             string   `json:"label"`
	Description       string   `json:"description"`
	CLI               string   `json:"cli"`
	ProviderPolicy    string   `json:"provider_policy"`
	ModelFamily       string   `json:"model_family"`
	WorkDir           string   `json:"work_dir"`
	ModelTier         string   `json:"model_tier"`
	Model             string   `json:"model"`
	BudgetTokens      int      `json:"budget_tokens"`
	MaxConcurrency    int      `json:"max_concurrency"`
	PermissionMode    string   `json:"permission_mode"`
	ToolAllowlist     []string `json:"tool_allowlist"`
	Context           string   `json:"context"`
	RunTimeoutMinutes int      `json:"run_timeout_minutes"`
}

func workerPayloadFrom(w config.Worker) teamWorkerPayload {
	tools := w.ToolAllowlist
	if tools == nil {
		tools = []string{}
	}
	return teamWorkerPayload{
		Name: w.Name, Label: w.Label, Description: w.Description, CLI: w.CLI,
		ProviderPolicy: w.ProviderPolicy, ModelFamily: w.ModelFamily, WorkDir: w.WorkDir,
		ModelTier: w.ModelTier, Model: w.Model, BudgetTokens: w.BudgetTokens, MaxConcurrency: w.MaxConcurrency,
		PermissionMode: w.PermissionMode, ToolAllowlist: tools, Context: w.Context,
		RunTimeoutMinutes: w.RunTimeoutMinutes,
	}
}

func (p teamWorkerPayload) worker() config.Worker {
	var tools []string
	for _, t := range p.ToolAllowlist {
		if t = strings.TrimSpace(t); t != "" {
			tools = append(tools, t)
		}
	}
	return config.Worker{
		Name: strings.TrimSpace(p.Name), Label: strings.TrimSpace(p.Label),
		Description: strings.TrimSpace(p.Description), CLI: strings.TrimSpace(p.CLI),
		ProviderPolicy: strings.TrimSpace(p.ProviderPolicy), ModelFamily: strings.TrimSpace(p.ModelFamily),
		WorkDir: strings.TrimSpace(p.WorkDir), ModelTier: strings.TrimSpace(p.ModelTier), Model: strings.TrimSpace(p.Model),
		BudgetTokens: p.BudgetTokens, MaxConcurrency: p.MaxConcurrency,
		PermissionMode: strings.TrimSpace(p.PermissionMode), ToolAllowlist: tools,
		Context: strings.TrimSpace(p.Context), RunTimeoutMinutes: p.RunTimeoutMinutes,
	}
}

type teamGateOut struct {
	ID   string `json:"id"`
	Type string `json:"type"`
}

type teamStageOut struct {
	ID      string        `json:"id"`
	Role    string        `json:"role"`
	Gates   []teamGateOut `json:"gates"`
	Outputs []string      `json:"outputs"`
}

type teamLimitsOut struct {
	MaxBudgetTokens      int `json:"max_budget_tokens"`
	DefaultBudgetTokens  int `json:"default_budget_tokens"`
	MaxConcurrency       int `json:"max_concurrency"`
	MaxRunTimeoutMinutes int `json:"max_run_timeout_minutes"`
	DefaultRunTimeoutMin int `json:"default_run_timeout_minutes"`
}

type teamGetOut struct {
	Team    string              `json:"team"`
	Workers []teamWorkerPayload `json:"workers"`
	Stages  []teamStageOut      `json:"stages"`
	Limits  teamLimitsOut       `json:"limits"`
	// Sync is set by team.update: the studio registration outcome.
	Sync *dispatch.SyncResult `json:"sync,omitempty"`
	// SyncError is set when the file edit stood but the studio refresh
	// failed (it is retried by the next dispatch).
	SyncError string `json:"sync_error,omitempty"`
}

func (s *Service) teamPayload() teamGetOut {
	gateType := map[string]string{}
	for _, g := range s.cfg.Pipeline.Gates {
		gateType[g.ID] = g.Type
	}
	out := teamGetOut{
		Team:    "factory-ai",
		Workers: make([]teamWorkerPayload, 0, len(s.cfg.Team.Workers)),
		Stages:  make([]teamStageOut, 0, len(s.cfg.Pipeline.Stages)),
		Limits: teamLimitsOut{
			MaxBudgetTokens: config.MaxWorkerBudgetTokens, DefaultBudgetTokens: 50000,
			MaxConcurrency: config.MaxWorkerConcurrency, MaxRunTimeoutMinutes: config.MaxWorkerRunTimeoutMins,
			DefaultRunTimeoutMin: 30,
		},
	}
	for _, w := range s.cfg.Team.Workers {
		out.Workers = append(out.Workers, workerPayloadFrom(w))
	}
	for _, st := range s.cfg.Pipeline.Stages {
		gates := make([]teamGateOut, 0, len(st.Gates))
		for _, g := range st.Gates {
			gates = append(gates, teamGateOut{ID: g, Type: gateType[g]})
		}
		outputs := st.Outputs
		if outputs == nil {
			outputs = []string{}
		}
		out.Stages = append(out.Stages, teamStageOut{ID: st.ID, Role: st.Role, Gates: gates, Outputs: outputs})
	}
	return out
}

// teamGet returns the deployed roles (team.yaml workers with their optional
// tuning), the stage -> role assignment and the accepted tuning bounds.
func (s *Service) teamGet(_ json.RawMessage) (any, error) {
	if s.cfg == nil {
		return nil, fmt.Errorf("team.get: config not loaded")
	}
	return s.teamPayload(), nil
}

// teamUpdate replaces the team.yaml worker list and (optionally) reassigns
// stage roles in pipeline.yaml. The edit is validated as a whole config
// before any write; both files are written atomically and the live config is
// reloaded from disk — a reload failure restores both files. The in-memory
// team and stage roles are then swapped and the studio team refreshed
// (deferred while runs are in flight).
func (s *Service) teamUpdate(params json.RawMessage) (any, error) {
	var p struct {
		Workers    []teamWorkerPayload `json:"workers"`
		StageRoles map[string]string   `json:"stage_roles"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if s.cfg == nil || s.configRoot == "" {
		return nil, fmt.Errorf("team.update: config root not set")
	}
	if len(p.Workers) == 0 {
		return nil, invalidParam("team.update: at least one worker is required")
	}
	existing := map[string]bool{}
	for _, w := range s.cfg.Team.Workers {
		existing[w.Name] = true
	}
	workers := make([]config.Worker, 0, len(p.Workers))
	seen := map[string]bool{}
	for _, wp := range p.Workers {
		w := wp.worker()
		if !existing[w.Name] {
			if err := config.ValidateNewWorkerName(w.Name); err != nil {
				return nil, invalidParam("team.update: %v", err)
			}
		}
		if err := config.ValidateWorker(w); err != nil {
			return nil, invalidParam("team.update: %v", err)
		}
		if seen[w.Name] {
			return nil, invalidParam("team.update: worker %q declared twice", w.Name)
		}
		seen[w.Name] = true
		workers = append(workers, w)
	}
	stages := make([]config.Stage, len(s.cfg.Pipeline.Stages))
	copy(stages, s.cfg.Pipeline.Stages)
	stageIdx := map[string]int{}
	for i, st := range stages {
		stageIdx[st.ID] = i
	}
	for stageID, role := range p.StageRoles {
		i, ok := stageIdx[stageID]
		if !ok {
			return nil, invalidParam("team.update: stage %q is not declared in pipeline.yaml", stageID)
		}
		stages[i].Role = strings.TrimSpace(role)
	}
	for _, st := range stages {
		if !seen[st.Role] {
			return nil, invalidParam("team.update: stage %s is assigned to role %q, which is not in the worker list (reassign the stage first)", st.ID, st.Role)
		}
	}
	candidate := *s.cfg
	candidate.Team = config.TeamConfig{Workers: workers}
	candidate.Pipeline.Stages = stages
	if err := candidate.Validate(); err != nil {
		return nil, invalidParam("team.update: %v", err)
	}

	teamPath := filepath.Join(s.configRoot, "team.yaml")
	pipePath := filepath.Join(s.configRoot, "pipeline.yaml")
	oldTeam, err := os.ReadFile(teamPath)
	if err != nil {
		return nil, fmt.Errorf("team.update: read team.yaml: %w", err)
	}
	oldPipe, err := os.ReadFile(pipePath)
	if err != nil {
		return nil, fmt.Errorf("team.update: read pipeline.yaml: %w", err)
	}
	newTeam, err := yaml.Marshal(config.TeamConfig{Workers: workers})
	if err != nil {
		return nil, fmt.Errorf("team.update: encode team.yaml: %w", err)
	}
	newPipe, err := rewriteStageRoles(oldPipe, stages)
	if err != nil {
		return nil, fmt.Errorf("team.update: %w", err)
	}
	if err := writeAtomic(teamPath, newTeam); err != nil {
		return nil, fmt.Errorf("team.update: write team.yaml: %w", err)
	}
	if err := writeAtomic(pipePath, newPipe); err != nil {
		_ = writeAtomic(teamPath, oldTeam)
		return nil, fmt.Errorf("team.update: write pipeline.yaml: %w", err)
	}
	loaded, err := config.Load(s.configRoot)
	if err == nil {
		err = loaded.Validate()
	}
	if err != nil {
		_ = writeAtomic(teamPath, oldTeam)
		_ = writeAtomic(pipePath, oldPipe)
		return nil, invalidParam("team.update: edited config fails to load, both files restored: %v", err)
	}
	// Swap only the edited sections into the shared config the dispatch and
	// readiness services read.
	s.cfg.Team = loaded.Team
	s.cfg.Pipeline.Stages = loaded.Pipeline.Stages
	names := make([]string, 0, len(workers))
	for _, w := range workers {
		names = append(names, w.Name)
	}
	log.Printf("rpc: team.updated workers=%s", strings.Join(names, ","))
	if _, err := s.evlog.Append(nil, nowRFC3339(), "team.updated", "team", "team.yaml",
		map[string]any{"workers": names, "stage_roles": p.StageRoles}); err != nil {
		return nil, fmt.Errorf("team.update: config written but the team.updated event failed (config already stands): %w", err)
	}
	out := s.teamPayload()
	if s.disp != nil {
		ctx, cancel := context.WithTimeout(context.Background(), teamSyncDeadline)
		defer cancel()
		res, err := s.disp.SyncTeam(ctx)
		if err != nil {
			out.SyncError = err.Error()
		} else {
			out.Sync = &res
		}
	}
	return out, nil
}

// teamSync registers (or refreshes) the factory-ai team on the agent-studio
// daemon now, so the team-binding probe passes before the first dispatch.
func (s *Service) teamSync(_ json.RawMessage) (any, error) {
	if s.disp == nil {
		return nil, fmt.Errorf("team.sync: dispatch backend not wired")
	}
	ctx, cancel := context.WithTimeout(context.Background(), teamSyncDeadline)
	defer cancel()
	res, err := s.disp.SyncTeam(ctx)
	if err != nil {
		return nil, fmt.Errorf("team.sync: %w", err)
	}
	return res, nil
}

// rewriteStageRoles sets each stage's role in the pipeline.yaml node tree,
// leaving every other key, comment and ordering untouched.
func rewriteStageRoles(data []byte, stages []config.Stage) ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("pipeline.yaml unparseable: %w", err)
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, fmt.Errorf("pipeline.yaml is not a yaml mapping")
	}
	roles := map[string]string{}
	for _, st := range stages {
		roles[st.ID] = st.Role
	}
	root := doc.Content[0]
	var seq *yaml.Node
	for i := 0; i+1 < len(root.Content); i += 2 {
		if root.Content[i].Value == "stages" {
			seq = root.Content[i+1]
		}
	}
	if seq == nil || seq.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("pipeline.yaml has no stages sequence")
	}
	for _, st := range seq.Content {
		if st.Kind != yaml.MappingNode {
			continue
		}
		id := ""
		for i := 0; i+1 < len(st.Content); i += 2 {
			if st.Content[i].Value == "id" {
				id = st.Content[i+1].Value
			}
		}
		role, ok := roles[id]
		if !ok {
			continue
		}
		setMappingScalar(st, "role", role)
	}
	return yaml.Marshal(&doc)
}

// writeAtomic writes data to path via a sibling temp file and rename.
func writeAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}
