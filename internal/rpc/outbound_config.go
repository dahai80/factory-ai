package rpc

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/dahai80/factory-ai/internal/readiness"
	"gopkg.in/yaml.v3"
)

// outboundConfigPath is the write/read target: outbound.yaml at the config
// root (same file the readiness P4 probe and the outbound service load).
func (s *Service) outboundConfigPath() string {
	return filepath.Join(s.configRoot, "outbound.yaml")
}

// outboundTransmitPayload and outboundReportPayload mirror the outbound.yaml
// blocks on the wire. Credentials travel as the keychain REF string only —
// no secret material ever enters a response.
type outboundTransmitPayload struct {
	Enabled    bool   `json:"enabled"`
	Credential string `json:"credential"`
}

type outboundReportPayload struct {
	To         string `json:"to"`
	Credential string `json:"credential"`
	Interval   string `json:"interval"`
}

type outboundConfigPayload struct {
	SMTPHost   string                  `json:"smtp_host"`
	SMTPPort   int                     `json:"smtp_port"`
	From       string                  `json:"from"`
	Username   string                  `json:"username"`
	Credential string                  `json:"credential"`
	Transmit   outboundTransmitPayload `json:"transmit"`
	Report     outboundReportPayload   `json:"report"`
}

func outboundPayloadFrom(ob readiness.OutboundConfig) outboundConfigPayload {
	return outboundConfigPayload{
		SMTPHost: ob.SMTPHost, SMTPPort: ob.SMTPPort, From: ob.From,
		Username: ob.Username, Credential: ob.Credential,
		Transmit: outboundTransmitPayload{Enabled: ob.Transmit.Enabled, Credential: ob.Transmit.Credential},
		Report:   outboundReportPayload{To: ob.Report.To, Credential: ob.Report.Credential, Interval: ob.Report.Interval},
	}
}

// outboundConfigGet returns the current outbound.yaml as the editor read
// leg. Missing/unparseable file is a fail-visible server error — never
// fabricated defaults presented as the live config.
func (s *Service) outboundConfigGet(params json.RawMessage) (any, error) {
	ob, err := readiness.LoadOutboundConfig(s.outboundConfigPath())
	if err != nil {
		return nil, fmt.Errorf("outbound.config.get: %w", err)
	}
	return outboundPayloadFrom(ob), nil
}

// looksLikeBareKeychainRef rejects credential refs that are not bare
// keychain names (no "://" scheme, no whitespace) — mirrors the readiness
// loader's syntactic rule at the RPC boundary.
func looksLikeBareKeychainRef(v string) error {
	if v == "" {
		return nil
	}
	if strings.Contains(v, "://") {
		return fmt.Errorf("credential %q must be a bare keychain name (no scheme)", v)
	}
	if strings.ContainsAny(v, " \t\r\n") {
		return fmt.Errorf("credential %q must be a bare keychain name (no whitespace)", v)
	}
	return nil
}

// outboundConfigUpdate validates the edited outbound fields, rewrites
// outbound.yaml through a yaml.Node tree edit (only the editable keys are
// touched — comments and the report block survive verbatim), validates the
// result through the shared readiness loader BEFORE the atomic rename,
// re-applies the live sidecar send config (the boot-time SetSendConfig is
// stale the moment the file changes), and records an outbound.config.updated
// event. Report block is deliberately not editable here (fixed operator
// address, exempt from approvals).
func (s *Service) outboundConfigUpdate(params json.RawMessage) (any, error) {
	var p outboundConfigPayload
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if strings.TrimSpace(p.SMTPHost) == "" {
		return nil, invalidParam("outbound.config.update: smtp_host must not be empty")
	}
	if p.SMTPPort <= 0 || p.SMTPPort > 65535 {
		return nil, invalidParam("outbound.config.update: smtp_port %d is not a valid port (1-65535)", p.SMTPPort)
	}
	if strings.TrimSpace(p.From) == "" {
		return nil, invalidParam("outbound.config.update: from must not be empty")
	}
	if err := looksLikeBareKeychainRef(p.Credential); err != nil {
		return nil, invalidParam("outbound.config.update: %v", err)
	}
	if err := looksLikeBareKeychainRef(p.Transmit.Credential); err != nil {
		return nil, invalidParam("outbound.config.update: transmit %v", err)
	}
	if p.Transmit.Enabled {
		if strings.TrimSpace(p.SMTPHost) == "" {
			return nil, invalidParam("outbound.config.update: transmit enabled requires a non-empty smtp_host")
		}
		if strings.TrimSpace(p.Username) == "" {
			return nil, invalidParam("outbound.config.update: transmit enabled requires a non-empty username")
		}
	}

	path := s.outboundConfigPath()
	if s.configRoot == "" {
		return nil, fmt.Errorf("outbound.config.update: config root not set")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("outbound.config.update: read current config: %w", err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("outbound.config.update: current config unparseable: %w", err)
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, fmt.Errorf("outbound.config.update: current config is not a yaml mapping")
	}
	root := doc.Content[0]
	setScalar := func(key string, val any) {
		for i := 0; i < len(root.Content); i += 2 {
			if root.Content[i].Value == key {
				root.Content[i+1].Value = fmt.Sprint(val)
				root.Content[i+1].Tag = "!!str"
				if _, ok := val.(int); ok {
					root.Content[i+1].Tag = "!!int"
				}
				return
			}
		}
		root.Content = append(root.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: key, Tag: "!!str"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: fmt.Sprint(val), Tag: "!!str"})
		if _, ok := val.(int); ok {
			root.Content[len(root.Content)-1].Tag = "!!int"
		}
	}
	setScalar("smtp_host", p.SMTPHost)
	setScalar("smtp_port", p.SMTPPort)
	setScalar("from", p.From)
	setScalar("username", p.Username)
	setScalar("credential", p.Credential)
	// transmit block: find or create the mapping, then set enabled+credential.
	var transmit *yaml.Node
	for i := 0; i < len(root.Content); i += 2 {
		if root.Content[i].Value == "transmit" {
			transmit = root.Content[i+1]
			break
		}
	}
	if transmit == nil || transmit.Kind != yaml.MappingNode {
		if transmit != nil {
			return nil, fmt.Errorf("outbound.config.update: transmit block is not a mapping")
		}
		transmit = &yaml.Node{Kind: yaml.MappingNode}
		root.Content = append(root.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "transmit", Tag: "!!str"}, transmit)
	}
	setMappingBool(transmit, "enabled", p.Transmit.Enabled)
	setMappingScalar(transmit, "credential", p.Transmit.Credential)

	out, err := yaml.Marshal(&doc)
	if err != nil {
		return nil, fmt.Errorf("outbound.config.update: encode: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, out, 0o644); err != nil {
		return nil, fmt.Errorf("outbound.config.update: write tmp: %w", err)
	}
	if _, err := readiness.LoadOutboundConfig(tmp); err != nil {
		_ = os.Remove(tmp)
		return nil, invalidParam("outbound.config.update: edited config fails validation: %v", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return nil, fmt.Errorf("outbound.config.update: atomic rename: %w", err)
	}
	if s.obReconfig != nil {
		if err := s.obReconfig(); err != nil {
			return nil, fmt.Errorf("outbound.config.update: config written but the live send config re-apply failed (the new SMTP account needs a daemon restart to take effect): %w", err)
		}
	} else {
		log.Printf("rpc: outbound.config.update: no live send path registered, re-apply skipped")
	}
	log.Printf("rpc: outbound.config.updated transmit_enabled=%v port=%d", p.Transmit.Enabled, p.SMTPPort)
	if _, err := s.evlog.Append(nil, nowRFC3339(), "outbound.config.updated", "outbound", "outbound.yaml",
		map[string]any{"transmit_enabled": p.Transmit.Enabled, "smtp_port": p.SMTPPort}); err != nil {
		return nil, fmt.Errorf("outbound.config.update: config written but the outbound.config.updated event failed (config already stands): %w", err)
	}
	ob, err := readiness.LoadOutboundConfig(path)
	if err != nil {
		return nil, fmt.Errorf("outbound.config.update: reload after write: %w", err)
	}
	return outboundPayloadFrom(ob), nil
}

// setMappingScalar sets key=val on a mapping node, appending when absent.
func setMappingScalar(m *yaml.Node, key, val string) {
	for i := 0; i < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1].Value = val
			m.Content[i+1].Tag = "!!str"
			return
		}
	}
	m.Content = append(m.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Value: key, Tag: "!!str"},
		&yaml.Node{Kind: yaml.ScalarNode, Value: val, Tag: "!!str"})
}

// setMappingBool sets key=true/false on a mapping node, appending when absent.
func setMappingBool(m *yaml.Node, key string, val bool) {
	s := "false"
	tag := "!!bool"
	if val {
		s = "true"
	}
	for i := 0; i < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1].Value = s
			m.Content[i+1].Tag = tag
			return
		}
	}
	m.Content = append(m.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Value: key, Tag: "!!str"},
		&yaml.Node{Kind: yaml.ScalarNode, Value: s, Tag: tag})
}
