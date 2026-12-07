package config_test

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v3/config"
	"github.com/go-kratos/kratos/v3/config/env"
	"github.com/go-kratos/kratos/v3/config/file"
)

type reloadEvent struct {
	key   string
	value any
}

func TestConfigHotReloadDeletionFallbackAndTypeChange(t *testing.T) {
	root := t.TempDir()
	basePath := filepath.Join(root, "base.yaml")
	appPath := filepath.Join(root, "app.yaml")

	baseConfig := []byte(`
rule:
  fallback: base-block
base_only: base-value
`)
	initialAppConfig := []byte(`
timeout: 30
rule:
  fallback: app-block
  removed: stale-rule
  offline: file-rule
shared: file-value
`)
	if err := os.WriteFile(basePath, baseConfig, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(appPath, initialAppConfig, 0o644); err != nil {
		t.Fatal(err)
	}

	t.Setenv("KRATOS_RELOAD_TEST_shared", "env-value")
	t.Setenv("KRATOS_RELOAD_TEST_rule.offline", "env-rule")

	c := config.New(config.WithSource(
		file.NewSource(basePath),
		file.NewSource(appPath),
		env.NewSource("KRATOS_RELOAD_TEST_"),
	))
	if err := c.Load(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })

	if got, err := c.Value("rule.fallback").String(); err != nil || got != "app-block" {
		t.Fatalf("initial rule.fallback = %q, %v; want app-block", got, err)
	}
	if got, err := c.Value("rule.offline").String(); err != nil || got != "env-rule" {
		t.Fatalf("initial rule.offline = %q, %v; want env-rule", got, err)
	}
	if got, err := c.Value("shared").String(); err != nil || got != "env-value" {
		t.Fatalf("initial shared = %q, %v; want env-value", got, err)
	}
	if got, err := c.Value("timeout").Int(); err != nil || got != 30 {
		t.Fatalf("initial timeout = %d, %v; want 30", got, err)
	}

	events := make(chan reloadEvent, 128)
	var eventMu sync.Mutex
	observed := make(map[string][]any)
	go func() {
		for event := range events {
			eventMu.Lock()
			observed[event.key] = append(observed[event.key], event.value)
			eventMu.Unlock()
		}
	}()

	for _, key := range []string{"timeout", "rule.fallback", "rule.removed", "rule.offline"} {
		key := key
		if err := c.Watch(key, func(watchedKey string, value config.Value) {
			events <- reloadEvent{key: watchedKey, value: value.Load()}
		}); err != nil {
			t.Fatalf("Watch(%q): %v", key, err)
		}
	}

	updatedAppConfig := []byte(`
timeout: 60.0
rule:
  kept: enabled
shared: file-updated
other: added
`)
	writeAtomicConfig(t, appPath, updatedAppConfig)

	waitForConfigCondition(t, 3*time.Second, func() bool {
		value, ok := c.Value("timeout").Load().(float64)
		return ok && value == 60
	})
	if got := c.Value("timeout").Load(); got != float64(60) {
		t.Fatalf("timeout after float update = %#v (%T); want float64(60)", got, got)
	}
	if got, err := c.Value("timeout").Float(); err != nil || got != 60 {
		t.Fatalf("timeout.Float() = %v, %v; want 60", got, err)
	}

	waitForConfigCondition(t, 3*time.Second, func() bool {
		got, err := c.Value("rule.fallback").String()
		return err == nil && got == "base-block"
	})
	if got, err := c.Value("rule.fallback").String(); err != nil || got != "base-block" {
		t.Fatalf("rule.fallback after deleting app key = %q, %v; want base-block", got, err)
	}

	waitForConfigCondition(t, 3*time.Second, func() bool {
		got, err := c.Value("rule.offline").String()
		return err == nil && got == "env-rule"
	})
	if got, err := c.Value("rule.offline").String(); err != nil || got != "env-rule" {
		t.Fatalf("rule.offline after deleting file key = %q, %v; want env-rule", got, err)
	}
	if got, err := c.Value("shared").String(); err != nil || got != "env-value" {
		t.Fatalf("shared after file update = %q, %v; env must remain above file", got, err)
	}

	waitForConfigCondition(t, 3*time.Second, func() bool {
		return c.Value("rule.removed").Load() == nil
	})
	if got := c.Value("rule.removed").Load(); got != nil {
		t.Fatalf("rule.removed after deletion = %#v; want nil", got)
	}
	if got, err := c.Value("rule.kept").String(); err != nil || got != "enabled" {
		t.Fatalf("rule.kept = %q, %v; want enabled", got, err)
	}
	if got, err := c.Value("other").String(); err != nil || got != "added" {
		t.Fatalf("other = %q, %v; want added", got, err)
	}

	assertObservedEvent(t, &eventMu, observed, "timeout", func(value any) bool {
		number, ok := value.(float64)
		return ok && number == 60
	})
	assertObservedEvent(t, &eventMu, observed, "rule.fallback", func(value any) bool {
		text, ok := value.(string)
		return ok && text == "base-block"
	})
	assertObservedEvent(t, &eventMu, observed, "rule.removed", func(value any) bool {
		return value == nil
	})
}

func writeAtomicConfig(t *testing.T, path string, data []byte) {
	t.Helper()
	directory := filepath.Dir(path)
	temp, err := os.CreateTemp(directory, ".config-*")
	if err != nil {
		t.Fatal(err)
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if _, err := temp.Write(data); err != nil {
		_ = temp.Close()
		t.Fatal(err)
	}
	if err := temp.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tempName, path); err != nil {
		t.Fatal(err)
	}
}

func waitForConfigCondition(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for config condition")
}

func assertObservedEvent(t *testing.T, mu *sync.Mutex, observed map[string][]any, key string, match func(any) bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		values := observed[key]
		mu.Unlock()
		for _, value := range values {
			if match(value) {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	t.Fatalf("did not observe expected %s event; observed=%#v", key, observed[key])
}
