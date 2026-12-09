package dispatch

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/studioclient"
)

// TestMemberDefinitionPassesTuningThrough pins the team.yaml -> studio
// member mapping: tuning fields ride through under the studio names, and
// zero values keep the previous fixed defaults.
func TestMemberDefinitionPassesTuningThrough(t *testing.T) {
	plain := memberDefinition(config.Worker{Name: "req", ProviderPolicy: "local-only"}, false)
	if plain["role"] != "req" || plain["privacy"] != "local-only" || plain["budget_tokens"] != briefTokenBudget || plain["max_concurrency"] != 1 {
		t.Fatalf("plain member = %#v", plain)
	}
	for _, k := range []string{"model_tier", "model", "permission_mode", "context"} {
		if _, ok := plain[k]; ok {
			t.Errorf("plain member must not carry %s", k)
		}
	}
	// An allowlist-less worker still gets the read-only file tools: the
	// studio registers an empty allowlist as a zero-tool member.
	if got := plain["tool_allowlist"]; !reflect.DeepEqual(got, defaultMemberTools) {
		t.Errorf("plain member tool_allowlist = %#v, want %#v", got, defaultMemberTools)
	}
	tuned := memberDefinition(config.Worker{
		Name: "rnd", ProviderPolicy: "cloud-allowed-with-approval", Description: "builds it",
		ModelTier: "strong", Model: "gpt-6.2-sol", BudgetTokens: 120000, MaxConcurrency: 3, PermissionMode: "acceptEdits",
		ToolAllowlist: []string{"file_read"}, Context: "use go", RunTimeoutMinutes: 90,
	}, false)
	if tuned["role"] != "builds it" || tuned["privacy"] != "" || tuned["budget_tokens"] != 120000 ||
		tuned["max_concurrency"] != 3 || tuned["model_tier"] != "strong" || tuned["permission_mode"] != "approved" ||
		tuned["context"] != "use go" || tuned["model"] != "gpt-6.2-sol" {
		t.Fatalf("tuned member = %#v", tuned)
	}
	if got := tuned["tool_allowlist"]; !reflect.DeepEqual(got, []string{"file_read"}) {
		t.Errorf("explicit tool_allowlist = %#v, want [file_read]", got)
	}
	if got := workerRunDeadline(config.Worker{RunTimeoutMinutes: 90}); got != 90*time.Minute {
		t.Errorf("run deadline = %s", got)
	}
	if got := workerRunDeadline(config.Worker{}); got != runDeadline {
		t.Errorf("default run deadline = %s", got)
	}
}

// TestMemberDefinitionMapsPermissionModesToStudioNames pins the
// team.yaml -> agent-studio permission vocabulary: the Claude-CLI names are
// translated, the shared names pass through unchanged.
func TestMemberDefinitionMapsPermissionModesToStudioNames(t *testing.T) {
	for in, want := range map[string]string{
		"acceptEdits":       "approved",
		"bypassPermissions": "bypass",
		"default":           "default",
		"plan":              "plan",
	} {
		got := memberDefinition(config.Worker{Name: "rnd", PermissionMode: in}, false)["permission_mode"]
		if got != want {
			t.Errorf("permission_mode %q -> %v, want %q", in, got, want)
		}
	}
}

// TestSyncTeamReplacesStaleDefinitionWhenIdle pins the refresh path: the
// studio already holds an unknown definition, nothing runs, so SyncTeam
// disbands and re-registers; a second call is a no-op.
func TestSyncTeamReplacesStaleDefinitionWhenIdle(t *testing.T) {
	f := newFixture(t)
	svc := f.newService("")
	registered := false
	registers, disbands := 0, 0
	svc.registerFn = func(context.Context, map[string]any) error {
		registers++
		if registered {
			return studioclient.ErrTeamAlreadyRegistered
		}
		registered = true
		return nil
	}
	svc.disbandFn = func(context.Context, string) error {
		disbands++
		registered = false
		return nil
	}
	registered = true // a previous process registered an older definition
	res, err := svc.SyncTeam(context.Background())
	if err != nil || !res.Registered || !res.Applied {
		t.Fatalf("SyncTeam = %#v, %v", res, err)
	}
	if disbands != 1 || registers != 2 {
		t.Fatalf("disbands=%d registers=%d, want 1/2", disbands, registers)
	}
	res, err = svc.SyncTeam(context.Background())
	if err != nil || !res.Applied || disbands != 1 {
		t.Fatalf("second SyncTeam = %#v, %v (disbands=%d)", res, err, disbands)
	}
	// An edited team (new definition) is applied on the next sync.
	f.cfg.Team.Workers[0].BudgetTokens = 70000
	if res, err = svc.SyncTeam(context.Background()); err != nil || !res.Applied || disbands != 2 {
		t.Fatalf("SyncTeam after edit = %#v, %v (disbands=%d)", res, err, disbands)
	}
}

// TestSyncTeamDefersWhileRunsInFlight pins the safety rule: a running member
// is never torn down — the stale definition stays until the runs finish.
func TestSyncTeamDefersWhileRunsInFlight(t *testing.T) {
	f := newFixture(t)
	f.seedProject("proj-1", "active")
	if _, err := f.st.DB().Exec(
		"INSERT INTO runs (id, project_id, stage, role, task_id, status, tokens_spent, created_at) VALUES ('run-x', 'proj-1', 'S0', 'req', 'proj-1-S0', 'running', 0, ?)",
		fixtureTS,
	); err != nil {
		t.Fatalf("seed running run: %v", err)
	}
	svc := f.newService("")
	svc.registerFn = func(context.Context, map[string]any) error { return studioclient.ErrTeamAlreadyRegistered }
	disbands := 0
	svc.disbandFn = func(context.Context, string) error { disbands++; return nil }
	res, err := svc.SyncTeam(context.Background())
	if err != nil || !res.Registered || res.Applied || res.Pending == "" {
		t.Fatalf("SyncTeam = %#v, %v", res, err)
	}
	if disbands != 0 {
		t.Fatalf("disbanded a team with a run in flight")
	}
}
