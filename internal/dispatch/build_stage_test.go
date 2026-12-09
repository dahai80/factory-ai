package dispatch

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/studioclient"
)

// markBuild turns stage id of the fixture pipeline into a build stage.
func markBuild(t *testing.T, f *fixture, id string) {
	t.Helper()
	for i := range f.cfg.Pipeline.Stages {
		if f.cfg.Pipeline.Stages[i].ID == id {
			f.cfg.Pipeline.Stages[i].Kind = config.StageKindBuild
			return
		}
	}
	t.Fatalf("fixture has no stage %s", id)
}

// buildService wires a service whose member run is fn (studio calls stubbed).
func buildService(t *testing.T, f *fixture, fn func(brief map[string]any) studioclient.RunResult) *Service {
	t.Helper()
	_, sock := newFakeStudio(t, nil)
	svc := f.newService(sock)
	svc.studioWorkspace = filepath.Join(f.root, "studio-ws")
	svc.registerFn = func(context.Context, map[string]any) error { return nil }
	svc.addTaskFn = func(context.Context, string, string, string, string) error { return nil }
	svc.runFn = func(_ context.Context, _, _, _ string, brief map[string]any) (studioclient.RunResult, error) {
		return fn(brief), nil
	}
	return svc
}

func TestBuildStageEmptyProductDirFailsRun(t *testing.T) {
	f := newFixture(t)
	markBuild(t, f, "S0")
	f.seedProject("proj-1", "active")
	var gotBrief map[string]any
	svc := buildService(t, f, func(brief map[string]any) studioclient.RunResult {
		gotBrief = brief
		return studioclient.RunResult{Status: "completed", Summary: "Here is the plan; please paste the inputs.", TokensSpent: 10}
	})
	res, err := svc.Dispatch("proj-1", "S0")
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	runID := res["run_id"].(string)
	waitFor(t, "empty build run to be recorded as error", func() bool {
		return f.runRow(t, runID)["status"] == "error"
	})
	if e, _ := f.runRow(t, runID)["error"].(string); !strings.Contains(e, "produced no files") {
		t.Errorf("error = %q, want the empty-product reason", e)
	}
	want := filepath.Join(f.root, "studio-ws", teamName, "ai-0001", buildDirName)
	if got := briefBuildDir(gotBrief); got != want {
		t.Errorf("brief build_dir = %q, want %q", got, want)
	}
	if obj, _ := gotBrief["objective"].(string); !strings.Contains(obj, want+"/index.html") || !strings.Contains(obj, "file_write") {
		t.Errorf("build objective must name the product dir and file_write: %q", obj)
	}
	if obj, _ := gotBrief["objective"].(string); !strings.Contains(obj, "inside your writable workspace") {
		t.Errorf("build objective must place the product inside the studio workspace: %q", obj)
	}
	if strings.HasSuffix(want, "/app") {
		t.Errorf("product dir must not end in /app (studio framing calls /app read-only): %s", want)
	}
	if g, _ := gotBrief["tool_guidance"].(string); strings.Contains(g, "read-only") {
		t.Errorf("build tool_guidance must allow writes: %q", g)
	}
	if n := countRows(t, f.st.DB(), "SELECT COUNT(*) FROM artifacts"); n != 0 {
		t.Errorf("failed build run must record no artifacts, got %d", n)
	}
}

func TestBuildStageWithProductRecordsReport(t *testing.T) {
	f := newFixture(t)
	markBuild(t, f, "S0")
	f.seedProject("proj-1", "active")
	svc := buildService(t, f, func(brief map[string]any) studioclient.RunResult {
		dir := briefBuildDir(brief)
		if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("<!doctype html><canvas></canvas>"), 0o644); err != nil {
			t.Errorf("write product: %v", err)
		}
		return studioclient.RunResult{Status: "completed", Summary: "# Build report\n\n- index.html", TokensSpent: 10}
	})
	res, err := svc.Dispatch("proj-1", "S0")
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	runID := res["run_id"].(string)
	waitFor(t, "build run with product to finish ok", func() bool {
		return f.runRow(t, runID)["status"] == statusOK
	})
	waitFor(t, "build report recorded as the stage artifact", func() bool {
		return countRows(t, f.st.DB(), "SELECT COUNT(*) FROM artifacts") > 0
	})
	got, err := os.ReadFile(filepath.Join(f.root, "ai-0001", buildDirName, "index.html"))
	if err != nil || !strings.Contains(string(got), "<canvas>") {
		t.Errorf("product must be copied into the project tree: %v %q", err, got)
	}
}

func TestBuildStageRerunStartsFromEmptyWorkDir(t *testing.T) {
	f := newFixture(t)
	markBuild(t, f, "S0")
	f.seedProject("proj-1", "active")
	stale := filepath.Join(f.root, "studio-ws", teamName, "ai-0001", buildDirName)
	_ = os.MkdirAll(stale, 0o755)
	_ = os.WriteFile(filepath.Join(stale, "index.html"), []byte("old"), 0o644)
	svc := buildService(t, f, func(map[string]any) studioclient.RunResult {
		return studioclient.RunResult{Status: "completed", Summary: "cannot write there", TokensSpent: 1}
	})
	res, err := svc.Dispatch("proj-1", "S0")
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	runID := res["run_id"].(string)
	waitFor(t, "rerun with only stale files to fail", func() bool {
		return f.runRow(t, runID)["status"] == "error"
	})
}

func TestDocStageBriefUnchangedAndNoBuildCheck(t *testing.T) {
	stage := config.Stage{ID: "S2", Role: "rnd", Outputs: []string{"delivery-plan"}}
	brief := buildBrief("proj-1", stage, config.Worker{Name: "rnd"}, "t", nil, nil, "")
	if briefBuildDir(brief) != "" {
		t.Error("document stage brief must carry no build_dir")
	}
	if g, _ := brief["tool_guidance"].(string); g != "read-only analysis; no egress; no shell" {
		t.Errorf("document tool_guidance changed: %q", g)
	}
}

func TestBuildRoleMemberGetsWriteToolsAndBudget(t *testing.T) {
	m := memberDefinition(config.Worker{Name: "rnd"}, true)
	want := append(append([]string(nil), defaultMemberTools...), buildMemberTools...)
	if got := m["tool_allowlist"]; !reflect.DeepEqual(got, want) {
		t.Errorf("build member tools = %#v, want %#v", got, want)
	}
	if m["budget_tokens"] != buildTokenBudget {
		t.Errorf("build member budget = %v, want %d", m["budget_tokens"], buildTokenBudget)
	}
	explicit := memberDefinition(config.Worker{Name: "rnd", ToolAllowlist: []string{"file_read", "file_write"}, BudgetTokens: 80000}, true)
	if got := explicit["tool_allowlist"]; !reflect.DeepEqual(got, []string{"file_read", "file_write", "file_edit"}) {
		t.Errorf("explicit build member tools = %#v", got)
	}
	if explicit["budget_tokens"] != 80000 {
		t.Errorf("explicit budget must win, got %v", explicit["budget_tokens"])
	}
	if got := memberDefinition(config.Worker{Name: "req"}, false)["tool_allowlist"]; !reflect.DeepEqual(got, defaultMemberTools) {
		t.Errorf("document member tools changed: %#v", got)
	}
}

func TestCountProductFiles(t *testing.T) {
	dir := t.TempDir()
	if countProductFiles(dir) != 0 || countProductFiles(filepath.Join(dir, "missing")) != 0 {
		t.Fatal("empty/missing dir must count zero")
	}
	_ = os.MkdirAll(filepath.Join(dir, "js"), 0o755)
	_ = os.WriteFile(filepath.Join(dir, "js", "game.js"), []byte("x"), 0o644)
	if n := countProductFiles(dir); n != 1 {
		t.Errorf("count = %d, want 1", n)
	}
}
