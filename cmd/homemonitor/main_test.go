package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadInventoryDefaultsToSelfCollector(t *testing.T) {
	inventory, err := loadInventory("")
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Collectors) != 1 || inventory.Collectors[0].Module != "self" || time.Duration(inventory.Collectors[0].Interval) != 30*time.Second {
		t.Fatalf("unexpected default inventory: %+v", inventory)
	}
}

func TestLoadInventoryErrorsDoNotLeakConfiguredValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	data := []byte("collectors:\n  - id: test\n    module: self\n    target: test\n    interval: synthetic-secret-marker\n    timeout: 1s\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	_, err := loadInventory(path)
	if err == nil || strings.Contains(err.Error(), "synthetic-secret-marker") {
		t.Fatalf("configuration value leaked through startup error: %v", err)
	}
}

func TestLoadInventoryAddsSelfAlongsideHTTPJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collectors.yaml")
	data := []byte("collectors:\n  - id: public-json\n    module: http_json\n    target: public-source\n    endpoint: https://example.invalid/metrics.json\n    metrics:\n      - name: example_occupancy\n        unit: persons\n        kind: gauge\n        path: data.occupancy\n    interval: 30s\n    timeout: 5s\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	inventory, err := loadInventory(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Collectors) != 2 || inventory.Collectors[1].Module != "self" {
		t.Fatalf("self collector missing: %+v", inventory)
	}
}
