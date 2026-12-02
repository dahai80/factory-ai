package seed

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSeedFreshRootWritesAllTemplates(t *testing.T) {
	root := t.TempDir()
	created, err := Seed(root)
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	for _, want := range []string{
		"pipeline.yaml", "team.yaml", "rates.yaml", "budget.yaml",
		"outbound.yaml", "req-policy.md",
		filepath.Join("sources", "email.yaml"),
		filepath.Join("sources", "manual.yaml"),
		filepath.Join("sources", "upload.yaml"),
		filepath.Join("sources", "platform.yaml"),
		filepath.Join("ai-template", "docs", "README.md"),
		filepath.Join("ai-template", "deploy", "README.md"),
	} {
		if _, err := os.Stat(filepath.Join(root, want)); err != nil {
			t.Errorf("template %s not seeded: %v", want, err)
		}
	}
	if len(created) != 12 {
		t.Errorf("created %d files, want 12: %v", len(created), created)
	}
}

func TestSeedIdempotentNeverOverwrites(t *testing.T) {
	root := t.TempDir()
	if _, err := Seed(root); err != nil {
		t.Fatalf("first seed: %v", err)
	}
	marker := []byte("DEPLOYED-DO-NOT-TOUCH")
	if err := os.WriteFile(filepath.Join(root, "team.yaml"), marker, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Seed(root); err != nil {
		t.Fatalf("second seed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(root, "team.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(marker) {
		t.Fatalf("deployed team.yaml overwritten: %q", got)
	}
}

func TestSeedTemplatesCarryNoSecretMaterial(t *testing.T) {
	root := t.TempDir()
	if _, err := Seed(root); err != nil {
		t.Fatalf("seed: %v", err)
	}
	banned := []string{"huhmvcguvvdacbbg", "121743945@qq.com", "BEGIN PRIVATE KEY", "api_key:"}
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		for _, b := range banned {
			if strings.Contains(string(data), b) {
				t.Errorf("template %s contains banned material %q", filepath.Base(path), b)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
