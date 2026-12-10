// Package config loads the bounded, machine-specific collector inventory.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	"gopkg.in/yaml.v3"
)

var identifier = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)

type Inventory struct {
	Collectors []Collector `yaml:"collectors"`
}
type Duration time.Duration

func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return errors.New("duration must be a scalar")
	}
	parsed, err := time.ParseDuration(node.Value)
	if err != nil {
		return fmt.Errorf("invalid duration: %w", err)
	}
	*d = Duration(parsed)
	return nil
}

type Collector struct {
	ID       string   `yaml:"id"`
	Module   string   `yaml:"module"`
	Target   string   `yaml:"target"`
	Interval Duration `yaml:"interval"`
	Timeout  Duration `yaml:"timeout"`
}

func Load(r io.Reader) (Inventory, error) {
	data, err := io.ReadAll(io.LimitReader(r, (1<<20)+1))
	if err != nil {
		return Inventory{}, fmt.Errorf("read inventory: %w", err)
	}
	if len(data) > 1<<20 {
		return Inventory{}, errors.New("inventory exceeds 1 MiB")
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var inventory Inventory
	if err := dec.Decode(&inventory); err != nil {
		return Inventory{}, fmt.Errorf("decode inventory: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Inventory{}, errors.New("inventory must contain exactly one YAML document")
	}
	if err := inventory.Validate(); err != nil {
		return Inventory{}, err
	}
	return inventory, nil
}

func (i Inventory) Validate() error {
	if len(i.Collectors) == 0 || len(i.Collectors) > 512 {
		return errors.New("inventory must contain 1..512 collectors")
	}
	seen := make(map[string]struct{}, len(i.Collectors))
	for _, c := range i.Collectors {
		if !identifier.MatchString(c.ID) || !identifier.MatchString(c.Module) || !identifier.MatchString(c.Target) {
			return fmt.Errorf("invalid collector identity")
		}
		if _, ok := seen[c.ID]; ok {
			return fmt.Errorf("duplicate collector id")
		}
		seen[c.ID] = struct{}{}
		interval, timeout := time.Duration(c.Interval), time.Duration(c.Timeout)
		if interval < 5*time.Second || interval > 24*time.Hour || timeout <= 0 || timeout > interval {
			return fmt.Errorf("invalid interval or timeout for collector %q", c.ID)
		}
	}
	return nil
}
