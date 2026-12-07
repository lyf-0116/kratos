package file

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/go-kratos/kratos/v3/config"
)

const (
	watchSettleDelay  = 25 * time.Millisecond
	watchPollInterval = time.Second
)

var _ config.Watcher = (*watcher)(nil)

type watcher struct {
	f  *file
	fw *fsnotify.Watcher

	ctx    context.Context
	cancel context.CancelFunc

	poller *time.Ticker

	closeOnce sync.Once
	closeErr  error

	lastSignature string
	hasSignature  bool
}

func newWatcher(f *file) (config.Watcher, error) {
	fw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}

	info, err := os.Stat(f.path)
	if err != nil {
		_ = fw.Close()
		return nil, err
	}

	watchPath := f.path
	if !info.IsDir() {
		watchPath = filepath.Dir(f.path)
	}
	watchDir, err := filepath.Abs(watchPath)
	if err != nil {
		_ = fw.Close()
		return nil, err
	}
	if err := fw.Add(watchDir); err != nil {
		_ = fw.Close()
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	w := &watcher{
		f:      f,
		fw:     fw,
		ctx:    ctx,
		cancel: cancel,
		poller: time.NewTicker(watchPollInterval),
	}
	if kvs, loadErr := f.Load(); loadErr == nil {
		w.lastSignature = keyValuesSignature(kvs)
		w.hasSignature = true
	}
	return w, nil
}

func (w *watcher) FullSnapshot() bool {
	return true
}

func (w *watcher) Next() ([]*config.KeyValue, error) {
	for {
		select {
		case <-w.ctx.Done():
			return nil, w.ctx.Err()
		case _, ok := <-w.fw.Events:
			if !ok {
				return nil, w.channelClosedError()
			}
			w.waitForSettle()
			kvs, err := w.f.Load()
			if err != nil {
				return nil, err
			}
			w.remember(kvs)
			return kvs, nil
		case err, ok := <-w.fw.Errors:
			if !ok {
				return nil, w.channelClosedError()
			}
			return nil, err
		case <-w.poller.C:
			kvs, err := w.f.Load()
			if err != nil {
				continue
			}
			signature := keyValuesSignature(kvs)
			if w.hasSignature && signature == w.lastSignature {
				continue
			}
			w.remember(kvs)
			return kvs, nil
		}
	}
}

func (w *watcher) waitForSettle() {
	timer := time.NewTimer(watchSettleDelay)
	defer timer.Stop()

	for {
		select {
		case _, ok := <-w.fw.Events:
			if !ok {
				return
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(watchSettleDelay)
		case <-timer.C:
			return
		case <-w.ctx.Done():
			return
		}
	}
}

func (w *watcher) channelClosedError() error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	return errors.New("config/file: watcher channel closed")
}

func (w *watcher) remember(kvs []*config.KeyValue) {
	w.lastSignature = keyValuesSignature(kvs)
	w.hasSignature = true
}

func keyValuesSignature(kvs []*config.KeyValue) string {
	hash := sha256.New()
	for _, kv := range kvs {
		_, _ = hash.Write([]byte(kv.Key))
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write(kv.Value)
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write([]byte(kv.Format))
		_, _ = hash.Write([]byte{0})
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func (w *watcher) Stop() error {
	w.closeOnce.Do(func() {
		w.cancel()
		w.poller.Stop()
		w.closeErr = w.fw.Close()
	})
	return w.closeErr
}
