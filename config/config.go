package config

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"

	// init encoding
	_ "github.com/go-kratos/kratos/v3/encoding/json"
	_ "github.com/go-kratos/kratos/v3/encoding/proto"
	_ "github.com/go-kratos/kratos/v3/encoding/xml"
	_ "github.com/go-kratos/kratos/v3/encoding/yaml"
	"github.com/go-kratos/kratos/v3/log"
)

var _ Config = (*config)(nil)

var ErrNotFound = errors.New("key not found") // ErrNotFound is key not found.

// Observer is config observer.
type Observer func(string, Value)

type fullSnapshotWatcher interface {
	FullSnapshot() bool
}

// Config is a config interface.
type Config interface {
	Load() error
	Scan(v any) error
	Value(key string) Value
	Watch(key string, o Observer) error
	Close() error
}

type config struct {
	opts      options
	reader    Reader
	cached    sync.Map
	observers sync.Map
	watchers  []Watcher
	applyMu   sync.Mutex
}

// New a config with options.
func New(opts ...Option) Config {
	o := options{
		decoder:  defaultDecoder,
		resolver: defaultResolver,
		merge:    defaultMerge,
	}
	for _, opt := range opts {
		opt(&o)
	}
	return &config{
		opts:   o,
		reader: newReader(o),
	}
}

func (c *config) watch(w Watcher, sourceIndex int, snapshots [][]*KeyValue) {
	attempt := 0
	for {
		kvs, err := w.Next()
		if err != nil {
			if errors.Is(err, context.Canceled) {
				log.Info("watcher's ctx cancel", "error", err)
				return
			}
			attempt++
			delay := watchRetryDelay(attempt)
			log.Error("failed to watch next config", "error", err, "attempt", attempt, "retry_in", delay)
			time.Sleep(delay)
			continue
		}
		attempt = 0

		c.applyMu.Lock()
		if _, ok := w.(fullSnapshotWatcher); ok {
			if sourceIndex >= 0 && sourceIndex < len(snapshots) {
				snapshots[sourceIndex] = kvs
			}
			if err := c.replaceSnapshots(snapshots); err != nil {
				c.applyMu.Unlock()
				log.Error("failed to replace config source snapshot", "error", err)
				continue
			}
		} else if err := c.reader.Merge(kvs...); err != nil {
			c.applyMu.Unlock()
			log.Error("failed to merge next config", "error", err)
			continue
		}
		if err := c.reader.Resolve(); err != nil {
			c.applyMu.Unlock()
			log.Error("failed to resolve next config", "error", err)
			continue
		}
		c.applyMu.Unlock()
		c.publishCachedValues()
	}
}

func (c *config) replaceSnapshots(snapshots [][]*KeyValue) error {
	reader, ok := c.reader.(*reader)
	if !ok {
		return fmt.Errorf("config: reader type %T does not support source snapshots", c.reader)
	}
	return reader.ReplaceSources(snapshots)
}

func (c *config) publishCachedValues() {
	c.cached.Range(func(key, value any) bool {
		k := key.(string)
		v := value.(Value)
		n, ok := c.reader.Value(k)
		if !ok {
			if v.Load() != nil {
				v.Store(nil)
				if observer, ok := c.observers.Load(k); ok {
					observer.(Observer)(k, v)
				}
			}
			return true
		}
		if reflect.DeepEqual(n.Load(), v.Load()) {
			return true
		}
		v.Store(n.Load())
		if observer, ok := c.observers.Load(k); ok {
			observer.(Observer)(k, v)
		}
		return true
	})
}

func watchRetryDelay(attempt int) time.Duration {
	const maxRetryDelay = 30 * time.Second
	delay := time.Second
	for i := 1; i < attempt; i++ {
		if delay >= maxRetryDelay {
			return maxRetryDelay
		}
		delay *= 2
	}
	if delay > maxRetryDelay {
		return maxRetryDelay
	}
	return delay
}

func (c *config) Load() error {
	snapshots := make([][]*KeyValue, len(c.opts.sources))
	for sourceIndex, src := range c.opts.sources {
		kvs, err := src.Load()
		if err != nil {
			return err
		}
		for _, v := range kvs {
			log.Debug("config loaded", "key", v.Key, "format", v.Format)
		}
		if err = c.reader.Merge(kvs...); err != nil {
			log.Error("failed to merge config source", "error", err)
			return err
		}
		snapshots[sourceIndex] = kvs
		w, err := src.Watch()
		if err != nil {
			log.Error("failed to watch config source", "error", err)
			return err
		}
		c.watchers = append(c.watchers, w)
		go c.watch(w, sourceIndex, snapshots)
	}
	if err := c.reader.Resolve(); err != nil {
		log.Error("failed to resolve config source", "error", err)
		return err
	}
	return nil
}

func (c *config) Value(key string) Value {
	if v, ok := c.cached.Load(key); ok {
		return v.(Value)
	}
	if v, ok := c.reader.Value(key); ok {
		c.cached.Store(key, v)
		return v
	}
	return &errValue{err: ErrNotFound}
}

func (c *config) Scan(v any) error {
	data, err := c.reader.Source()
	if err != nil {
		return err
	}
	return unmarshalJSON(data, v)
}

func (c *config) Watch(key string, o Observer) error {
	if v := c.Value(key); v.Load() == nil {
		return ErrNotFound
	}
	c.observers.Store(key, o)
	return nil
}

func (c *config) Close() error {
	for _, w := range c.watchers {
		if err := w.Stop(); err != nil {
			return err
		}
	}
	return nil
}

// Get retrieves a config value by key and scans it into the target type.
func Get[T any](c Config, key string) (T, error) {
	var t T
	v := c.Value(key)

	if v.Load() == nil {
		return t, ErrNotFound
	}

	switch any(t).(type) {
	case bool:
		b, err := v.Bool()
		return any(b).(T), err
	case int64:
		i, err := v.Int()
		return any(i).(T), err
	case int:
		i, err := v.Int()
		return any(int(i)).(T), err
	case float64:
		f, err := v.Float()
		return any(f).(T), err
	case string:
		s, err := v.String()
		return any(s).(T), err
	}

	err := v.Scan(&t)
	return t, err
}
