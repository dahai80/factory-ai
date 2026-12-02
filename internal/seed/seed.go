// Package seed writes the default configuration template into a fresh
// config root. PyPI and Homebrew installs ship no config directory, so the
// daemon would otherwise fail closed on first start with eight missing-file
// errors. Seeding is additive only: an existing file is never read,
// compared, or overwritten — a deployed config root is untouched. The
// templates carry placeholders (neutral rate card, dormant platform and
// email sources) and the readiness probes then tell the operator exactly
// what to fill in.
package seed

import (
	"embed"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
)

//go:embed all:templates
var templates embed.FS

// TemplatesRoot is the embedded prefix stripped when mapping onto the
// config root.
const TemplatesRoot = "templates"

// Seed writes every embedded template that does not exist under configRoot
// (creating parent directories as needed) and returns the relative paths it
// created. Existing files, including empty ones, are left alone.
func Seed(configRoot string) ([]string, error) {
	created := []string{}
	err := fs.WalkDir(templates, TemplatesRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, trimErr := filepath.Rel(TemplatesRoot, path)
		if trimErr != nil || rel == "." {
			return trimErr
		}
		target := filepath.Join(configRoot, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if _, statErr := os.Lstat(target); statErr == nil {
			return nil
		} else if !os.IsNotExist(statErr) {
			return statErr
		}
		data, readErr := templates.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		if mkErr := os.MkdirAll(filepath.Dir(target), 0o755); mkErr != nil {
			return mkErr
		}
		if writeErr := os.WriteFile(target, data, 0o644); writeErr != nil {
			return writeErr
		}
		created = append(created, rel)
		return nil
	})
	if err != nil {
		return created, fmt.Errorf("seed config templates: %w", err)
	}
	if len(created) > 0 {
		log.Printf("factory-ai: seeded %d template file(s) into %s: %s",
			len(created), configRoot, strings.Join(created, ", "))
	}
	return created, nil
}
