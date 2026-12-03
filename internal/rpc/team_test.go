package rpc

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/config"
)

// seedTeamRoot copies the valid fixture config root into a temp dir and
// wires it as the live config root, so team.update writes real files.
func seedTeamRoot(t *testing.T, f *fixture) string {
	t.Helper()
	dir := t.TempDir()
	src := filepath.Join("testdata", "valid")
	err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		dst := filepath.Join(dir, rel)
		if info.IsDir() {
			return os.MkdirAll(dst, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dst, data, 0o644)
	})
	if err != nil {
		t.Fatalf("copy fixture: %v", err)
	}
	// The pipeline comment must survive the stage-role rewrite.
	pipe := filepath.Join(dir, "pipeline.yaml")
	data, _ := os.ReadFile(pipe)
	if err := os.WriteFile(pipe, append([]byte("# operator pipeline\n"), data...), 0o644); err != nil {
		t.Fatalf("seed comment: %v", err)
	}
	f.svc.SetConfigRoot(dir)
	return dir
}

func teamUpdateParams(t *testing.T, workers []teamWorkerPayload, roles map[string]string) json.RawMessage {
	t.Helper()
	return mustJSON(t, map[string]any{"workers": workers, "stage_roles": roles})
}

// lastEventType returns the newest event type in the log.
func lastEventType(t *testing.T, f *fixture) string {
	t.Helper()
	var typ string
	if err := f.st.DB().QueryRow("SELECT type FROM events ORDER BY rowid DESC LIMIT 1").Scan(&typ); err != nil {
		t.Fatalf("read last event: %v", err)
	}
	return typ
}

func TestTeamGetListsWorkersStagesAndLimits(t *testing.T) {
	f := newFixture(t)
	seedTeamRoot(t, f)
	res, err := f.svc.teamGet(nil)
	if err != nil {
		t.Fatalf("team.get: %v", err)
	}
	out := res.(teamGetOut)
	if out.Team != "factory-ai" || len(out.Workers) != 2 || out.Workers[0].Name != "req" {
		t.Fatalf("workers = %#v", out.Workers)
	}
	if len(out.Stages) == 0 || out.Stages[0].ID != "S0" || out.Stages[0].Role != "req" {
		t.Fatalf("stages = %#v", out.Stages)
	}
	if out.Limits.MaxConcurrency != config.MaxWorkerConcurrency || out.Limits.DefaultBudgetTokens != 50000 {
		t.Fatalf("limits = %#v", out.Limits)
	}
}

func TestTeamUpdateAddsRoleAndReassignsStage(t *testing.T) {
	f := newFixture(t)
	dir := seedTeamRoot(t, f)
	cur := f.svc.teamPayload().Workers
	design := teamWorkerPayload{
		Name: "design", Label: "界面设计", Description: "UI design and copy",
		ProviderPolicy: "local-only", ModelTier: "strong", Model: " gpt-6.2-sol ", BudgetTokens: 80000,
		MaxConcurrency: 2, PermissionMode: "acceptEdits", ToolAllowlist: []string{"file_read", " file_write "},
		Context: "Follow the brand guide.", RunTimeoutMinutes: 45,
	}
	res, err := f.svc.teamUpdate(teamUpdateParams(t, append(cur, design), map[string]string{"S1": "design"}))
	if err != nil {
		t.Fatalf("team.update: %v", err)
	}
	out := res.(teamGetOut)
	if len(out.Workers) != 3 || out.Workers[2].Name != "design" || out.Workers[2].ToolAllowlist[1] != "file_write" {
		t.Fatalf("workers after update = %#v", out.Workers)
	}
	// Live config swapped in place.
	if f.svc.cfg.Pipeline.Stages[1].Role != "design" || len(f.svc.cfg.Team.Workers) != 3 {
		t.Fatalf("live config not swapped: stage1=%s workers=%d", f.svc.cfg.Pipeline.Stages[1].Role, len(f.svc.cfg.Team.Workers))
	}
	// Files reload cleanly and keep the comment.
	loaded, err := config.Load(dir)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	w := loaded.Team.Workers[2]
	if w.Label != "界面设计" || w.ModelTier != "strong" || w.Model != "gpt-6.2-sol" || w.BudgetTokens != 80000 || w.RunTimeoutMinutes != 45 {
		t.Fatalf("persisted worker = %#v", w)
	}
	pipe, _ := os.ReadFile(filepath.Join(dir, "pipeline.yaml"))
	if !strings.Contains(string(pipe), "# operator pipeline") {
		t.Errorf("pipeline.yaml comment lost:\n%s", pipe)
	}
	ev := lastEventType(t, f)
	if ev != "team.updated" {
		t.Errorf("last event = %q, want team.updated", ev)
	}
}

func TestTeamUpdateRejectsInvalidEdits(t *testing.T) {
	f := newFixture(t)
	dir := seedTeamRoot(t, f)
	before, _ := os.ReadFile(filepath.Join(dir, "team.yaml"))
	cur := f.svc.teamPayload().Workers
	cases := map[string][]byte{
		"remove assigned role": teamUpdateParams(t, cur[:1], nil),
		"bad tier":             teamUpdateParams(t, append(cur, teamWorkerPayload{Name: "x1", ProviderPolicy: "local-only", ModelTier: "huge"}), nil),
		"bad model":            teamUpdateParams(t, append(cur, teamWorkerPayload{Name: "x3", ProviderPolicy: "local-only", Model: "gpt 6"}), nil),
		"bad new name":         teamUpdateParams(t, append(cur, teamWorkerPayload{Name: "Bad Name", ProviderPolicy: "local-only"}), nil),
		"duplicate":            teamUpdateParams(t, append(cur, cur[0]), nil),
		"unknown stage":        teamUpdateParams(t, cur, map[string]string{"S9": "req"}),
		"budget over cap":      teamUpdateParams(t, append(cur, teamWorkerPayload{Name: "x2", ProviderPolicy: "local-only", BudgetTokens: config.MaxWorkerBudgetTokens + 1}), nil),
		"empty":                teamUpdateParams(t, nil, nil),
	}
	for name, params := range cases {
		_, err := f.svc.teamUpdate(params)
		var re *rpcError
		if err == nil || !errors.As(err, &re) || re.code != codeInvalidParam {
			t.Errorf("%s: want invalid-params error, got %v", name, err)
		}
	}
	after, _ := os.ReadFile(filepath.Join(dir, "team.yaml"))
	if string(before) != string(after) {
		t.Errorf("rejected edits must not touch team.yaml")
	}
}

func TestTeamSyncWithoutDispatchFailsVisibly(t *testing.T) {
	f := newFixture(t)
	if _, err := f.svc.teamSync(nil); err == nil {
		t.Fatal("team.sync without a dispatch backend must fail")
	}
}
