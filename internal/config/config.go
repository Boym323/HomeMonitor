// Package config loads the bounded, machine-specific collector inventory.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Boym323/HomeMonitor/internal/alerts"
	"gopkg.in/yaml.v3"
)

var identifier = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
var metricName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]{0,127}$`)
var unitName = regexp.MustCompile(`^[a-zA-Z0-9._/%-]{1,32}$`)
var metricPath = regexp.MustCompile(`^(?:[a-zA-Z_][a-zA-Z0-9_]*|[0-9]{1,4})(?:\.(?:[a-zA-Z_][a-zA-Z0-9_]*|[0-9]{1,4})){0,31}$`)
var htmlElementID = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.:-]{0,127}$`)
var environmentName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

var ErrVersionConflict = errors.New("configuration changed since it was read")

type Inventory struct {
	Collectors []Collector   `yaml:"collectors"`
	AlertRules []alerts.Rule `yaml:"alert_rules,omitempty"`
}
type Duration time.Duration

func (d Duration) MarshalYAML() (any, error) {
	return time.Duration(d).String(), nil
}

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
	ID           string   `yaml:"id"`
	Module       string   `yaml:"module"`
	Target       string   `yaml:"target"`
	Enabled      *bool    `yaml:"enabled,omitempty"`
	Endpoint     string   `yaml:"endpoint,omitempty"`
	TokenEnv     string   `yaml:"token_env,omitempty"`
	CommunityEnv string   `yaml:"community_env,omitempty"`
	Metrics      []Metric `yaml:"metrics,omitempty"`
	Interval     Duration `yaml:"interval"`
	Timeout      Duration `yaml:"timeout"`
}

func (c Collector) IsEnabled() bool { return c.Enabled == nil || *c.Enabled }

type Metric struct {
	Name     string `yaml:"name"`
	Unit     string `yaml:"unit"`
	Kind     string `yaml:"kind"`
	Path     string `yaml:"path,omitempty"`
	Selector string `yaml:"selector,omitempty"`
	OID      string `yaml:"oid,omitempty"`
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
	if _, err := alerts.New(i.AlertRules, nil); err != nil {
		return fmt.Errorf("invalid alert rules: %w", err)
	}
	targets := make(map[string]struct{}, len(i.Collectors))
	gpsdTargets := make(map[string]struct{}, len(i.Collectors))
	chronyTargets := make(map[string]struct{}, len(i.Collectors))
	snmpTargets := make(map[string]struct{}, len(i.Collectors))
	for _, c := range i.Collectors {
		if !identifier.MatchString(c.ID) || !identifier.MatchString(c.Module) || !identifier.MatchString(c.Target) {
			return fmt.Errorf("invalid collector identity")
		}
		switch c.Module {
		case "http_json", "http_html":
			if c.CommunityEnv != "" {
				return errors.New("HTTP collector does not accept community_env")
			}
			if err := validateHTTPSource(c, c.Module); err != nil {
				return fmt.Errorf("invalid HTTP source for collector %q: %w", c.ID, err)
			}
			if _, ok := targets[c.Target]; ok {
				return fmt.Errorf("duplicate HTTP target %q", c.Target)
			}
			targets[c.Target] = struct{}{}
		case "gpsd":
			if _, ok := gpsdTargets[c.Target]; ok {
				return fmt.Errorf("duplicate GPSD target %q", c.Target)
			}
			if c.TokenEnv != "" || c.CommunityEnv != "" || len(c.Metrics) != 0 {
				return errors.New("GPSD collector does not accept token or metric mappings")
			}
			if err := validateGPSDSource(c.Endpoint); err != nil {
				return fmt.Errorf("invalid GPSD source for collector %q: %w", c.ID, err)
			}
			gpsdTargets[c.Target] = struct{}{}
		case "chrony":
			if c.TokenEnv != "" || c.CommunityEnv != "" || len(c.Metrics) != 0 {
				return errors.New("Chrony collector does not accept credentials or metric mappings")
			}
			if err := ValidateChronyEndpoint(c.Endpoint); err != nil {
				return fmt.Errorf("invalid Chrony source for collector %q: %w", c.ID, err)
			}
			if time.Duration(c.Timeout) > 15*time.Second {
				return errors.New("Chrony timeout cannot exceed 15 seconds")
			}
			if _, ok := chronyTargets[c.Target]; ok {
				return fmt.Errorf("duplicate Chrony target %q", c.Target)
			}
			chronyTargets[c.Target] = struct{}{}
		case "snmp_v2c":
			if err := ValidateSNMPSource(c); err != nil {
				return fmt.Errorf("invalid SNMP source for collector %q: %w", c.ID, err)
			}
			if _, ok := snmpTargets[c.Target]; ok {
				return fmt.Errorf("duplicate SNMP target %q", c.Target)
			}
			snmpTargets[c.Target] = struct{}{}
		case "self":
			if !c.IsEnabled() {
				return errors.New("self-process collector cannot be disabled")
			}
			if c.Endpoint != "" || c.TokenEnv != "" || c.CommunityEnv != "" || len(c.Metrics) > 0 {
				return errors.New("self collector cannot have endpoint mappings")
			}
		default:
			return fmt.Errorf("unsupported collector module %q", c.Module)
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

func ValidateSNMPSource(c Collector) error {
	if c.Endpoint == "" || len(c.Endpoint) > 512 || !environmentName.MatchString(c.CommunityEnv) || len(c.Metrics) == 0 || len(c.Metrics) > 32 || c.TokenEnv != "" {
		return errors.New("SNMP requires a bounded endpoint, community_env, and 1..32 OID mappings")
	}
	if time.Duration(c.Timeout) > 30*time.Second {
		return errors.New("SNMP timeout cannot exceed 30 seconds")
	}
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Scheme != "udp" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.Host == "" {
		return errors.New("SNMP endpoint must be udp://host:port without path or query")
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil || host == "" {
		return errors.New("SNMP endpoint must include a host and port")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return errors.New("SNMP port must be between 1 and 65535")
	}
	seen := make(map[string]struct{}, len(c.Metrics))
	for _, m := range c.Metrics {
		if !metricName.MatchString(m.Name) || !unitName.MatchString(m.Unit) || (m.Kind != "gauge" && m.Kind != "counter") || !validOID(m.OID) || m.Path != "" || m.Selector != "" {
			return errors.New("invalid SNMP metric mapping")
		}
		if _, ok := seen[m.OID]; ok {
			return errors.New("duplicate SNMP OID mapping")
		}
		seen[m.OID] = struct{}{}
	}
	return nil
}

func ValidateChronyEndpoint(raw string) error {
	if raw == "" || len(raw) > 512 {
		return errors.New("Chrony socket path is required and bounded")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "unix" || u.Host != "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || !strings.HasPrefix(u.Path, "/") || strings.Contains(u.Path, "\\") {
		return errors.New("Chrony endpoint must be an absolute unix:///path socket")
	}
	for _, part := range strings.Split(u.Path, "/") {
		if part == ".." || part == "." {
			return errors.New("Chrony socket path cannot traverse directories")
		}
	}
	if !strings.HasPrefix(u.Path, "/run/chrony/") {
		return errors.New("Chrony socket must be below /run/chrony")
	}
	return nil
}

func validOID(raw string) bool {
	if len(raw) < 3 || len(raw) > 128 {
		return false
	}
	parts := strings.Split(strings.TrimPrefix(raw, "."), ".")
	if len(parts) < 2 {
		return false
	}
	values := make([]uint64, len(parts))
	for i, part := range parts {
		if part == "" || (len(part) > 1 && part[0] == '0') {
			return false
		}
		v, err := strconv.ParseUint(part, 10, 32)
		if err != nil {
			return false
		}
		values[i] = v
	}
	return values[0] <= 2 && (values[0] == 2 || values[1] <= 39)
}

func validateGPSDSource(raw string) error {
	if raw == "" || len(raw) > 512 {
		return errors.New("GPSD endpoint is required and bounded")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "tcp" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.Host == "" {
		return errors.New("GPSD endpoint must be tcp://host:port without path or query")
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil || host == "" {
		return errors.New("GPSD endpoint must include a host and port")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return errors.New("GPSD port must be between 1 and 65535")
	}
	return nil
}

func validateHTTPSource(c Collector, module string) error {
	if c.Endpoint == "" || len(c.Endpoint) > 2048 || len(c.Metrics) == 0 || len(c.Metrics) > 128 {
		return errors.New("endpoint and 1..128 metric mappings are required")
	}
	if module == "http_html" && len(c.Metrics) > 32 {
		return errors.New("HTML sources allow at most 32 field selectors")
	}
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" || u.RawQuery != "" {
		return errors.New("endpoint must be an HTTP(S) URL without credentials or query values")
	}
	if module == "http_html" && u.Scheme != "https" {
		return errors.New("HTML sources require HTTPS")
	}
	if c.TokenEnv != "" && (module != "http_json" || !environmentName.MatchString(c.TokenEnv) || u.Scheme != "https") {
		return errors.New("token_env requires a valid environment variable name and HTTPS endpoint")
	}
	seen := make(map[string]struct{}, len(c.Metrics))
	for _, m := range c.Metrics {
		validSource := (module == "http_json" && metricPath.MatchString(m.Path) && m.Selector == "" && m.OID == "") || (module == "http_html" && htmlElementID.MatchString(m.Selector) && m.Path == "" && m.OID == "")
		if !metricName.MatchString(m.Name) || !unitName.MatchString(m.Unit) || !validSource || (m.Kind != "gauge" && m.Kind != "counter" && m.Kind != "state") {
			return errors.New("invalid metric mapping")
		}
		if _, ok := seen[m.Name]; ok {
			return errors.New("duplicate metric mapping")
		}
		seen[m.Name] = struct{}{}
	}
	return nil
}
