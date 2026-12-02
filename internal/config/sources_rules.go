package config

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"
)

// SaveSourceRules rewrites the rules block of one source yaml
// (sources/<source>.yaml) atomically: the document is parsed into a yaml
// node tree, ONLY the rules key is replaced (order, comments, and every
// other key survive byte-identical in meaning), and the result is written
// tmp-then-rename so a crash never leaves a half-written source file.
// An empty rules slice writes `rules: []` (selection disabled), it does not
// remove the key — the schema keeps the field explicit.
func SaveSourceRules(dir, source string, rules []SourceRule) error {
	path := filepath.Join(dir, "sources", source+".yaml")
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		return fmt.Errorf("%s: not a yaml document", path)
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		return fmt.Errorf("%s: top level must be a mapping", path)
	}
	rulesNode := sourceRulesNode(rules)
	replaced := false
	for i, keyNode := range root.Content {
		if i%2 == 0 && keyNode.Value == "rules" {
			root.Content[i+1] = rulesNode
			replaced = true
			break
		}
	}
	if !replaced {
		root.Content = append(root.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "rules"},
			rulesNode)
	}
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	if err := enc.Encode(&doc); err != nil {
		return fmt.Errorf("encode %s: %w", path, err)
	}
	if err := enc.Close(); err != nil {
		return fmt.Errorf("close encoder: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, out.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename %s into place: %w", path, err)
	}
	return nil
}

// sourceRulesNode builds the yaml sequence node for one rules block.
func sourceRulesNode(rules []SourceRule) *yaml.Node {
	seq := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
	for _, r := range rules {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		m.Content = append(m.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "field"},
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: r.Field},
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "matches"},
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: r.Matches},
		)
		seq.Content = append(seq.Content, m)
	}
	return seq
}
