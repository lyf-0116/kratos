package p2c

import (
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v3/registry"
	"github.com/go-kratos/kratos/v3/selector"
	"github.com/go-kratos/kratos/v3/selector/filter"
)

func TestWrr3(t *testing.T) {
	p2c := New()
	var nodes []selector.Node
	for i := 0; i < 3; i++ {
		addr := fmt.Sprintf("127.0.0.%d:8080", i)
		nodes = append(nodes, selector.NewNode(
			"http",
			addr,
			&registry.ServiceInstance{
				ID:       addr,
				Version:  "v2.0.0",
				Metadata: map[string]string{"weight": "10"},
			}))
	}
	p2c.Apply(nodes)
	var count1, count2, count3 int64
	group := &sync.WaitGroup{}
	var lk sync.Mutex
	for i := 0; i < 9000; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			lk.Lock()
			d := time.Duration(rand.IntN(500)) * time.Millisecond
			lk.Unlock()
			time.Sleep(d)
			n, done, err := p2c.Select(context.Background(), selector.WithNodeFilter(filter.Version("v2.0.0")))
			if err != nil {
				t.Errorf("expect %v, got %v", nil, err)
			}
			if n == nil {
				t.Errorf("expect %v, got %v", nil, n)
			}
			if done == nil {
				t.Errorf("expect %v, got %v", nil, done)
			}
			time.Sleep(time.Millisecond * 10)
			done(context.Background(), selector.DoneInfo{})
			if n.Address() == "127.0.0.0:8080" {
				atomic.AddInt64(&count1, 1)
			} else if n.Address() == "127.0.0.1:8080" {
				atomic.AddInt64(&count2, 1)
			} else if n.Address() == "127.0.0.2:8080" {
				atomic.AddInt64(&count3, 1)
			}
		}()
	}
	group.Wait()
	if count1 <= int64(1500) {
		t.Errorf("count1(%v) <= int64(1500)", count1)
	}
	if count1 >= int64(4500) {
		t.Errorf("count1(%v) >= int64(4500),", count1)
	}
	if count2 <= int64(1500) {
		t.Errorf("count2(%v) <= int64(1500)", count2)
	}
	if count2 >= int64(4500) {
		t.Errorf("count2(%v) >= int64(4500),", count2)
	}
	if count3 <= int64(1500) {
		t.Errorf("count3(%v) <= int64(1500)", count3)
	}
	if count3 >= int64(4500) {
		t.Errorf("count3(%v) >= int64(4500),", count3)
	}
}

func TestEmpty(t *testing.T) {
	b := &Balancer{}
	_, _, err := b.Pick(context.Background(), []selector.WeightedNode{})
	if err == nil {
		t.Errorf("expect %v, got %v", nil, err)
	}
}

func TestOne(t *testing.T) {
	p2c := New()
	var nodes []selector.Node
	for i := 0; i < 1; i++ {
		addr := fmt.Sprintf("127.0.0.%d:8080", i)
		nodes = append(nodes, selector.NewNode(
			"http",
			addr,
			&registry.ServiceInstance{
				ID:       addr,
				Version:  "v2.0.0",
				Metadata: map[string]string{"weight": "10"},
			}))
	}
	p2c.Apply(nodes)
	n, done, err := p2c.Select(context.Background(), selector.WithNodeFilter(filter.Version("v2.0.0")))
	if err != nil {
		t.Errorf("expect %v, got %v", nil, err)
	}
	if n == nil {
		t.Errorf("expect %v, got %v", nil, n)
	}
	if done == nil {
		t.Errorf("expect %v, got %v", nil, done)
	}
	if !reflect.DeepEqual("127.0.0.0:8080", n.Address()) {
		t.Errorf("expect %v, got %v", "127.0.0.0:8080", n.Address())
	}
}

func newStickyNodes(addrs ...string) []selector.Node {
	nodes := make([]selector.Node, 0, len(addrs))
	for _, addr := range addrs {
		nodes = append(nodes, selector.NewNode(
			"http",
			addr,
			&registry.ServiceInstance{
				ID:       addr,
				Version:  "v2.0.0",
				Metadata: map[string]string{"weight": "10"},
			}))
	}
	return nodes
}

func TestP2cSticky(t *testing.T) {
	p2c := New()
	p2c.Apply(newStickyNodes("127.0.0.1:8080", "127.0.0.1:9090", "127.0.0.1:7070"))

	var address string
	for i := 0; i < 50; i++ {
		n, done, err := p2c.Select(
			context.Background(),
			selector.WithNodeFilter(filter.Version("v2.0.0")),
			selector.WithStickyKey("tenant-a"),
		)
		if err != nil {
			t.Fatalf("expect no error, got %v", err)
		}
		done(context.Background(), selector.DoneInfo{})
		if address == "" {
			address = n.Address()
		} else if n.Address() != address {
			t.Fatalf("sticky key moved from %s to %s", address, n.Address())
		}
	}
}

func TestP2cStickySurvivesRebuild(t *testing.T) {
	p2c := New()
	p2c.Apply(newStickyNodes("127.0.0.1:8080", "127.0.0.1:9090"))

	first, _, err := p2c.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}

	// Apply rebuilds the ewma nodes; the address based binding must survive.
	p2c.Apply(newStickyNodes("127.0.0.1:8080", "127.0.0.1:9090"))
	second, _, err := p2c.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}
	if second.Address() != first.Address() {
		t.Fatalf("sticky binding should survive rebuild: %s -> %s", first.Address(), second.Address())
	}
}

func TestP2cStickyDropsOnNodeRemoval(t *testing.T) {
	p2c := New()
	p2c.Apply(newStickyNodes("127.0.0.1:8080", "127.0.0.1:9090"))

	first, _, err := p2c.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}

	remaining := "127.0.0.1:9090"
	if first.Address() == remaining {
		remaining = "127.0.0.1:8080"
	}
	p2c.Apply(newStickyNodes(remaining))
	second, _, err := p2c.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}
	if second.Address() != remaining {
		t.Fatalf("expect fallback to %s, got %s", remaining, second.Address())
	}
}

func TestP2cStickySingleNode(t *testing.T) {
	p2c := New()
	p2c.Apply(newStickyNodes("127.0.0.1:8080"))

	first, done, err := p2c.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}
	done(context.Background(), selector.DoneInfo{})
	second, done, err := p2c.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}
	done(context.Background(), selector.DoneInfo{})
	if first.Address() != second.Address() {
		t.Fatalf("single node should stay sticky: %s -> %s", first.Address(), second.Address())
	}
}
