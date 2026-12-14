package config

import (
	"os"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestLoadValidatedInventory(t *testing.T) {
	got, err := Load(strings.NewReader("collectors:\n  - id: occupancy\n    module: http_json\n    target: synthetic-source\n    endpoint: https://example.invalid/metrics.json\n    metrics:\n      - name: example_occupancy\n        unit: persons\n        kind: gauge\n        path: data.occupancy\n    interval: 30s\n    timeout: 5s\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Collectors) != 1 || time.Duration(got.Collectors[0].Interval) != 30*time.Second {
		t.Fatalf("unexpected inventory: %+v", got)
	}
}

func TestDurationYAMLRoundTripKeepsHumanReadableUnits(t *testing.T) {
	input := "collectors:\n  - id: self-process\n    module: self\n    target: home-monitor\n    interval: 30s\n    timeout: 5s\n"
	inventory, err := Load(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	data, err := yaml.Marshal(inventory)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "interval: 30s") || !strings.Contains(string(data), "timeout: 5s") {
		t.Fatalf("duration serialization lost units: %s", data)
	}
	if _, err := Load(strings.NewReader(string(data))); err != nil {
		t.Fatalf("serialized inventory did not reload: %v", err)
	}
}

func TestSelfCollectorCannotBeDisabled(t *testing.T) {
	input := "collectors:\n  - id: self-process\n    module: self\n    target: home-monitor\n    enabled: false\n    interval: 30s\n    timeout: 5s\n"
	if _, err := Load(strings.NewReader(input)); err == nil {
		t.Fatal("accepted disabled self-process collector")
	}
}

func TestPublicCollectorExampleIsValid(t *testing.T) {
	data, err := os.ReadFile("../../configs/collectors.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Load(strings.NewReader(string(data))); err != nil {
		t.Fatalf("public collector example is invalid: %v", err)
	}
}

func TestLoadRejectsHTTPSecretsAndDuplicateMappings(t *testing.T) {
	for _, endpoint := range []string{"http://user:pass@example.invalid/data", "https://example.invalid/data?token=placeholder"} {
		input := "collectors:\n  - id: x\n    module: http_json\n    target: public\n    endpoint: " + endpoint + "\n    metrics:\n      - name: sample_value\n        unit: count\n        kind: gauge\n        path: value\n    interval: 30s\n    timeout: 5s\n"
		if _, err := Load(strings.NewReader(input)); err == nil {
			t.Errorf("accepted endpoint with credentials/query: %s", endpoint)
		}
	}
}

func TestLoadRejectsUnknownFieldsAndUnsafeBounds(t *testing.T) {
	for _, input := range []string{
		"collectors:\n  - id: x\n    module: http\n    target: loopback\n    interval: 1s\n    timeout: 1s\n    unexpected: value\n",
		"collectors:\n  - id: x\n    module: http\n    target: loopback\n    interval: 5s\n    timeout: 10s\n",
		"collectors:\n  - id: x\n    module: http\n    target: loopback\n    interval: 30s\n    timeout: 5s\n---\ncollectors: []\n",
	} {
		if _, err := Load(strings.NewReader(input)); err == nil {
			t.Fatal("expected invalid inventory error")
		}
	}
}

func TestLoadValidatesSecretEnvironmentAndJSONArrayPaths(t *testing.T) {
	valid := "collectors:\n  - id: pve-node\n    module: http_json\n    target: pve-example\n    endpoint: https://pve.example.invalid:8006/api2/json/nodes/example/status\n    token_env: HOMEMONITOR_PVE_TOKEN\n    metrics:\n      - name: node_cpu_ratio\n        unit: ratio\n        kind: gauge\n        path: data.cpu\n      - name: first_item_value\n        unit: count\n        kind: gauge\n        path: data.items.0.value\n    interval: 30s\n    timeout: 5s\n"
	if _, err := Load(strings.NewReader(valid)); err != nil {
		t.Fatalf("expected safe HTTPS token reference and array path: %v", err)
	}
	for _, replacement := range []struct{ old, new string }{
		{"https://pve.example.invalid:8006", "http://pve.example.invalid:8006"},
		{"HOMEMONITOR_PVE_TOKEN", "bad-token-name"},
		{"data.items.0.value", "data.items.-1.value"},
	} {
		input := strings.Replace(valid, replacement.old, replacement.new, 1)
		if _, err := Load(strings.NewReader(input)); err == nil {
			t.Errorf("accepted unsafe or unsupported config substitution %q", replacement.new)
		}
	}
}

func TestLoadValidatesGPSDCollectorEndpoint(t *testing.T) {
	valid := "collectors:\n  - id: gpsd-cache\n    module: gpsd\n    target: gpsd-example\n    endpoint: tcp://127.0.0.1:2947\n    interval: 30s\n    timeout: 5s\n"
	if _, err := Load(strings.NewReader(valid)); err != nil {
		t.Fatalf("expected valid GPSD endpoint: %v", err)
	}
	for _, replacement := range []struct{ old, new string }{
		{"tcp://127.0.0.1:2947", "https://127.0.0.1:2947"},
		{"tcp://127.0.0.1:2947", "tcp://127.0.0.1:2947/path"},
		{"tcp://127.0.0.1:2947", "tcp://127.0.0.1:bad"},
	} {
		if _, err := Load(strings.NewReader(strings.Replace(valid, replacement.old, replacement.new, 1))); err == nil {
			t.Errorf("accepted invalid GPSD endpoint %q", replacement.new)
		}
	}
}

func TestLoadValidatesBoundedHTMLIDMappings(t *testing.T) {
	valid := "collectors:\n  - id: html-source\n    module: http_html\n    target: synthetic-html\n    endpoint: https://example.invalid/occupancy.html\n    metrics:\n      - name: pool_occupancy\n        unit: persons\n        kind: gauge\n        selector: pool-count\n    interval: 5m\n    timeout: 10s\n"
	if _, err := Load(strings.NewReader(valid)); err != nil {
		t.Fatalf("expected bounded HTML ID mapping: %v", err)
	}
	for _, replacement := range []struct{ old, new string }{
		{"selector: pool-count", "selector: '#pool-count'"},
		{"selector: pool-count", "selector: pool-count .count"},
		{"endpoint: https://", "endpoint: http://"},
	} {
		if _, err := Load(strings.NewReader(strings.Replace(valid, replacement.old, replacement.new, 1))); err == nil {
			t.Errorf("accepted unsupported HTML mapping %q", replacement.new)
		}
	}
}

func TestLoadValidatesReadOnlySNMPv2cMappings(t *testing.T) {
	valid := "collectors:\n  - id: router-interface\n    module: snmp_v2c\n    target: router-example\n    endpoint: udp://router.example.invalid:161\n    community_env: HOMEMONITOR_SNMP_COMMUNITY\n    metrics:\n      - name: if_in_octets\n        unit: bytes\n        kind: counter\n        oid: 1.3.6.1.2.1.2.2.1.10.1\n    interval: 30s\n    timeout: 5s\n"
	if _, err := Load(strings.NewReader(valid)); err != nil {
		t.Fatalf("valid SNMP config rejected: %v", err)
	}
	for _, replacement := range []struct{ old, new string }{
		{"udp://router.example.invalid:161", "tcp://router.example.invalid:161"},
		{"HOMEMONITOR_SNMP_COMMUNITY", "bad-name"},
		{"1.3.6.1.2.1.2.2.1.10.1", "1.99.6.1"},
		{"kind: counter", "kind: state"},
	} {
		if _, err := Load(strings.NewReader(strings.Replace(valid, replacement.old, replacement.new, 1))); err == nil {
			t.Errorf("accepted invalid SNMP config %q", replacement.new)
		}
	}
}

func TestLoadValidatesLocalChronySocket(t *testing.T) {
	valid := "collectors:\n  - id: chrony-tracking\n    module: chrony\n    target: chrony-example\n    endpoint: unix:///run/chrony/chronyd.sock\n    interval: 30s\n    timeout: 5s\n"
	if _, err := Load(strings.NewReader(valid)); err != nil {
		t.Fatalf("valid local Chrony config rejected: %v", err)
	}
	for _, replacement := range []struct{ old, new string }{
		{"unix:///run/chrony/chronyd.sock", "udp://127.0.0.1:323"},
		{"unix:///run/chrony/chronyd.sock", "unix:///run/../etc/passwd"},
	} {
		if _, err := Load(strings.NewReader(strings.Replace(valid, replacement.old, replacement.new, 1))); err == nil {
			t.Errorf("accepted non-local or traversing Chrony endpoint %q", replacement.new)
		}
	}
}

func TestLoadRejectsOversizedInput(t *testing.T) {
	if _, err := Load(strings.NewReader(strings.Repeat("# synthetic comment\n", 60000))); err == nil {
		t.Fatal("expected oversized inventory rejection")
	}
}
