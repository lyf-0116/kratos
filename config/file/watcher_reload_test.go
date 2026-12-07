package file

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v3/config"
)

type watchNextResult struct {
	kvs []*config.KeyValue
	err error
}

func waitWatchNext(t *testing.T, watch config.Watcher, timeout time.Duration) watchNextResult {
	t.Helper()
	resultCh := make(chan watchNextResult, 1)
	go func() {
		kvs, err := watch.Next()
		resultCh <- watchNextResult{kvs: kvs, err: err}
	}()
	select {
	case result := <-resultCh:
		return result
	case <-time.After(timeout):
		t.Fatal("timed out waiting for watcher.Next")
		return watchNextResult{}
	}
}

func TestWatcherFollowsAtomicFileReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("timeout: 30\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	watch, err := NewSource(path).Watch()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = watch.Stop() })

	writeAtomicWatchTestFile(t, path, []byte("timeout: 60.0\n"))
	result := waitWatchNext(t, watch, 2*time.Second)
	if result.err != nil {
		t.Fatalf("Next() error: %v", result.err)
	}
	if len(result.kvs) != 1 || string(result.kvs[0].Value) != "timeout: 60.0\n" {
		t.Fatalf("unexpected kvs: %#v", result.kvs)
	}
}

func TestWatcherFollowsKubernetesStyleSymlinkRotation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink rotation layout is exercised on Unix-like CI")
	}

	root := t.TempDir()
	mount := filepath.Join(root, "config-mount")
	oldVersionDir := filepath.Join(mount, "..20260101-old")
	newVersionDir := filepath.Join(mount, "..20260102-new")
	if err := os.MkdirAll(oldVersionDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(newVersionDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(oldVersionDir, "config.yaml"), []byte("timeout: 30\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(newVersionDir, "config.yaml"), []byte("timeout: 60.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..20260101-old", filepath.Join(mount, "..data")); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(mount, "config.yaml")
	if err := os.Symlink(filepath.Join("..data", "config.yaml"), target); err != nil {
		t.Fatal(err)
	}

	watch, err := NewSource(target).Watch()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = watch.Stop() })

	tmpLink := filepath.Join(mount, "..data.tmp")
	if err := os.Symlink("..20260102-new", tmpLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpLink, filepath.Join(mount, "..data")); err != nil {
		t.Fatal(err)
	}

	result := waitWatchNext(t, watch, 2*time.Second)
	if result.err != nil {
		t.Fatalf("Next() after symlink rotation error: %v", result.err)
	}
	if len(result.kvs) != 1 {
		t.Fatalf("expected one source KV, got %#v", result.kvs)
	}
	if got := string(result.kvs[0].Value); got != "timeout: 60.0\n" {
		t.Fatalf("watcher stayed on old symlink target: %q", got)
	}
}

func TestWatcherRecoversAfterMissingFileIsRecreated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("timeout: 30\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	watch, err := NewSource(path).Watch()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = watch.Stop() })

	removeResultCh := make(chan watchNextResult, 1)
	go func() {
		kvs, nextErr := watch.Next()
		removeResultCh <- watchNextResult{kvs: kvs, err: nextErr}
	}()
	time.Sleep(50 * time.Millisecond)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-removeResultCh:
		if result.err == nil {
			t.Fatalf("expected removal error, got kvs=%#v", result.kvs)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for removal error")
	}

	writeAtomicWatchTestFile(t, path, []byte("timeout: 61\n"))
	result := waitWatchNext(t, watch, 3*time.Second)
	if result.err != nil {
		t.Fatalf("Next() after recreation error: %v", result.err)
	}
	if len(result.kvs) != 1 || string(result.kvs[0].Value) != "timeout: 61\n" {
		t.Fatalf("unexpected recovered kvs: %#v", result.kvs)
	}
}

func writeAtomicWatchTestFile(t *testing.T, path string, data []byte) {
	t.Helper()
	temp, err := os.CreateTemp(filepath.Dir(path), ".config-test-*")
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
