package production

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// defaultApprovedOrigins are the public package origins reachable during
// deps-resolve. Everything else — including commercial endpoints — is
// denied; the allowlist is closed.
var defaultApprovedOrigins = []string{
	"pypi.org", "files.pythonhosted.org",
	"registry.npmjs.org",
	"proxy.golang.org",
}

func isolationRoot(root, tenantID, runID string) string {
	return filepath.Join(root, tenantID, runID)
}

func isolationDirEntries(path string) ([]os.DirEntry, error) {
	entries, err := os.ReadDir(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	return entries, nil
}

func prepareIsolationDirs(manifest IsolationManifest) error {
	for _, dir := range []string{manifest.Root, manifest.Workspace, manifest.Dependencies, manifest.Cache, manifest.Temp, manifest.Env["HOME"]} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	return nil
}

func writeIsolationManifest(root string, encoded []byte) error {
	path := filepath.Join(root, "isolation-manifest.json")
	return os.WriteFile(path, encoded, 0o600)
}

// SetApprovedOrigins replaces the closed allowlist of package origins.
func (s *Service) SetApprovedOrigins(origins []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.approvedOrigins = append([]string(nil), origins...)
}

func (s *Service) originAllowed(origin string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	approved := s.approvedOrigins
	if approved == nil {
		approved = defaultApprovedOrigins
	}
	for _, entry := range approved {
		if strings.EqualFold(strings.TrimSpace(origin), entry) {
			return true
		}
	}
	return false
}

// CheckOrigin denies any origin not on the approved public allowlist.
// Commercial endpoints (freelancer.com, upwork.com, ...) are therefore
// unreachable during deps-resolve by construction.
func (s *Service) CheckOrigin(origin string) error {
	origin = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(origin)), "https://")
	origin = strings.TrimPrefix(origin, "http://")
	origin = strings.TrimSuffix(origin, "/")
	if origin == "" || !s.originAllowed(origin) {
		return fmt.Errorf("%w: %s", ErrOriginDenied, origin)
	}
	return nil
}
