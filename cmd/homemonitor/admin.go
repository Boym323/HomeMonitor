package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Boym323/HomeMonitor/internal/alerts"
	"github.com/Boym323/HomeMonitor/internal/config"
	"github.com/Boym323/HomeMonitor/internal/engine"
	"github.com/Boym323/HomeMonitor/internal/targetpolicy"
	"gopkg.in/yaml.v3"
)

type pollerAdmin struct {
	path      string
	scheduler *engine.Scheduler
	alerts    *alerts.Processor
	mu        sync.Mutex
}

func (p *pollerAdmin) ReadConfig(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.path == "" {
		return nil, errors.New("configuration path is not configured")
	}
	return canonicalInventory(p.path)
}

func (p *pollerAdmin) ValidateConfig(ctx context.Context, data []byte) error {
	_, _, err := p.parseAndBuild(ctx, data, true)
	return err
}

func (p *pollerAdmin) TestConfig(ctx context.Context, data []byte, collectorID string) error {
	inventory, tasks, err := p.parseAndBuild(ctx, data, false)
	if err != nil {
		return err
	}
	var selected *engine.Task
	for i := range tasks {
		if tasks[i].ID != collectorID {
			continue
		}
		selected = &tasks[i]
	}
	if selected == nil || collectorDefinition(inventory, collectorID).Module == "self" {
		return errors.New("connection test needs one configured external collector")
	}
	definition := collectorDefinition(inventory, collectorID)
	if err := validateCollectorDestinations(ctx, config.Inventory{Collectors: []config.Collector{definition}}); err != nil {
		return err
	}
	timeout := min(selected.Timeout, 10*time.Second)
	testCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, err = selected.Collector.Collect(testCtx, selected.Target)
	if err != nil {
		return errors.New("collector connection test failed")
	}
	return nil
}

func (p *pollerAdmin) SaveConfig(ctx context.Context, data []byte, expectedVersion string) error {
	if p.path == "" {
		return errors.New("configuration path is not configured")
	}
	versionBytes, versionErr := hex.DecodeString(expectedVersion)
	if versionErr != nil || len(versionBytes) != sha256.Size || hex.EncodeToString(versionBytes) != expectedVersion {
		return errors.New("configuration version is invalid")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	current, err := canonicalInventory(p.path)
	if err != nil {
		return errors.New("current configuration is unavailable")
	}
	if digestConfig(current) != expectedVersion {
		return config.ErrVersionConflict
	}
	inventory, tasks, err := p.parseAndBuild(ctx, data, true)
	if err != nil {
		return err
	}
	if len(inventory.AlertRules) > 0 && os.Getenv("HOMEMONITOR_DATA_DIR") == "" {
		return errors.New("persistent data directory is required for alert rules")
	}
	encoded, err := yaml.Marshal(inventory)
	if err != nil {
		return errors.New("configuration serialization failed")
	}
	commitFile, cleanup, err := stageInventoryFile(p.path, encoded, expectedVersion)
	if err != nil {
		return err
	}
	defer cleanup()
	commit := func() error { return commitFile() }
	if p.alerts != nil {
		commit = func() error { return p.alerts.TryReloadRulesWith(inventory.AlertRules, commitFile) }
	}
	if err := p.scheduler.ReloadWith(ctx, tasks, commit); err != nil {
		return errors.New("configuration reload rejected")
	}
	return nil
}

func (p *pollerAdmin) parseAndBuild(ctx context.Context, data []byte, validateDestinations bool) (config.Inventory, []engine.Task, error) {
	if err := ctx.Err(); err != nil {
		return config.Inventory{}, nil, err
	}
	if len(data) == 0 || len(data) > 1<<20 {
		return config.Inventory{}, nil, errors.New("configuration size is invalid")
	}
	inventory, err := config.Load(bytes.NewReader(data))
	if err != nil {
		return config.Inventory{}, nil, errors.New("configuration validation failed")
	}
	if countSelf(inventory) == 0 {
		inventory.Collectors = append(inventory.Collectors, defaultSelfCollector())
	} else if countSelf(inventory) > 1 {
		return config.Inventory{}, nil, errors.New("only one self collector is allowed")
	}
	if err := inventory.Validate(); err != nil {
		return config.Inventory{}, nil, errors.New("configuration validation failed")
	}
	if validateDestinations {
		if err := validateCollectorDestinations(ctx, inventory); err != nil {
			return config.Inventory{}, nil, err
		}
	}
	tasks, err := buildTasks(inventory)
	if err != nil {
		return config.Inventory{}, nil, errors.New("collector configuration is invalid")
	}
	return inventory, tasks, nil
}

func validateCollectorDestinations(ctx context.Context, inventory config.Inventory) error {
	policy, err := targetpolicy.FromEnvironment()
	if err != nil {
		return errors.New("target allowlist configuration is invalid")
	}
	for _, definition := range inventory.Collectors {
		if !definition.IsEnabled() {
			continue
		}
		var host string
		switch definition.Module {
		case "http_json", "http_html":
			parsed, parseErr := url.Parse(definition.Endpoint)
			if parseErr != nil {
				return errors.New("collector destination is invalid")
			}
			host = parsed.Hostname()
		case "gpsd", "snmp_v2c":
			parsed, parseErr := url.Parse(definition.Endpoint)
			if parseErr != nil {
				return errors.New("collector destination is invalid")
			}
			host = parsed.Hostname()
		}
		if host == "" {
			continue
		}
		if _, err := policy.Resolve(ctx, host); err != nil {
			return errors.New("collector destination is outside HOMEMONITOR_ALLOWED_TARGET_CIDRS")
		}
	}
	return nil
}

func countSelf(inventory config.Inventory) int {
	count := 0
	for _, definition := range inventory.Collectors {
		if definition.Module == "self" {
			count++
		}
	}
	return count
}

func defaultSelfCollector() config.Collector {
	return config.Collector{ID: "self-process", Module: "self", Target: "home-monitor", Interval: config.Duration(30 * time.Second), Timeout: config.Duration(5 * time.Second)}
}

func canonicalInventory(path string) ([]byte, error) {
	if path == "" {
		return nil, errors.New("configuration path is not configured")
	}
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		return yaml.Marshal(config.Inventory{Collectors: []config.Collector{defaultSelfCollector()}})
	} else if err != nil {
		return nil, errors.New("inventory unavailable")
	}
	inventory, err := loadInventory(path)
	if err != nil {
		return nil, errors.New("inventory unavailable")
	}
	return yaml.Marshal(inventory)
}

func digestConfig(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func collectorDefinition(inventory config.Inventory, id string) config.Collector {
	for _, collector := range inventory.Collectors {
		if collector.ID == id {
			return collector
		}
	}
	return config.Collector{}
}

func stageInventoryFile(path string, data []byte, expectedVersion string) (func() error, func(), error) {
	if !filepath.IsAbs(path) || hasSymlinkAncestor(path) {
		return nil, func() {}, errors.New("configuration path must be absolute and contain no symlink directories")
	}
	dir := filepath.Dir(path)
	dirInfo, err := os.Lstat(dir)
	if err != nil || !dirInfo.IsDir() || dirInfo.Mode()&os.ModeSymlink != 0 || dirInfo.Mode().Perm()&0022 != 0 || dirInfo.Mode().Perm()&0200 == 0 {
		return nil, func() {}, errors.New("configuration directory permissions are unsafe")
	}
	var original os.FileInfo
	original, err = os.Lstat(path)
	if err == nil {
		if !privateRegularInventory(original) {
			return nil, func() {}, errors.New("existing configuration file permissions are unsafe")
		}
	} else if !os.IsNotExist(err) {
		return nil, func() {}, errors.New("configuration file is unavailable")
	}
	file, err := os.CreateTemp(dir, ".homemonitor-config-*.tmp")
	if err != nil {
		return nil, func() {}, errors.New("temporary configuration file unavailable")
	}
	tempPath := file.Name()
	cleanup := func() { _ = os.Remove(tempPath) }
	if err := file.Chmod(0600); err != nil {
		_ = file.Close()
		cleanup()
		return nil, func() {}, errors.New("temporary configuration permissions unavailable")
	}
	if _, err := io.Copy(file, bytes.NewReader(data)); err != nil {
		_ = file.Close()
		cleanup()
		return nil, func() {}, errors.New("temporary configuration write failed")
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		cleanup()
		return nil, func() {}, errors.New("temporary configuration sync failed")
	}
	if err := file.Close(); err != nil {
		cleanup()
		return nil, func() {}, errors.New("temporary configuration close failed")
	}
	committed := false
	commit := func() error {
		currentConfig, err := canonicalInventory(path)
		if err != nil || digestConfig(currentConfig) != expectedVersion {
			return config.ErrVersionConflict
		}
		current, statErr := os.Lstat(path)
		if original == nil {
			if statErr == nil || !os.IsNotExist(statErr) {
				return errors.New("configuration file changed before commit")
			}
		} else if statErr != nil || !samePrivateInventoryFile(original, current) || !sameFileSnapshot(original, current) {
			return errors.New("configuration file changed before commit")
		}
		if err := os.Rename(tempPath, path); err != nil {
			return errors.New("configuration atomic replace failed")
		}
		if directory, err := os.Open(dir); err == nil {
			_ = directory.Sync()
			_ = directory.Close()
		}
		committed = true
		return nil
	}
	return commit, func() {
		if !committed {
			cleanup()
		}
	}, nil
}
