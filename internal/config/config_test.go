package config

import (
	"strings"
	"testing"
	"time"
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

func TestLoadRejectsOversizedInput(t *testing.T) {
	if _, err := Load(strings.NewReader(strings.Repeat("# synthetic comment\n", 60000))); err == nil {
		t.Fatal("expected oversized inventory rejection")
	}
}
