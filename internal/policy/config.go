package policy

import (
	"fmt"
	"os"
	"path"
	"time"

	"gopkg.in/yaml.v3"
)

func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	var s string
	if err := node.Decode(&s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	*d = Duration(parsed)
	return nil
}

func LoadFromFile(policyPath string) ([]Policy, error) {
	data, err := os.ReadFile(policyPath)
	if err != nil {
		return nil, fmt.Errorf("reading file %q: %w", policyPath, err)
	}

	var doc struct {
		Policies []Policy `yaml:"policies"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parsing yaml: %w", err)
	}

	// validate patterns compile
	for _, p := range doc.Policies {
		if _, err := path.Match(p.Match, "test"); err != nil {
			return nil, fmt.Errorf("policy %q: invalid match pattern %q: %w", p.Name, p.Match, err)
		}
	}
	return doc.Policies, nil
}
