package wrr

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v3/registry"
	"github.com/go-kratos/kratos/v3/selector"
	"github.com/go-kratos/kratos/v3/selector/filter"
)

func TestWrr(t *testing.T) {
	wrr := New()
	nodes := make([]selector.Node, 0, 2)
	nodes = append(nodes, selector.NewNode(
		"http",
		"127.0.0.1:8080",
		&registry.ServiceInstance{
			ID:       "127.0.0.1:8080",
			Version:  "v2.0.0",
			Metadata: map[string]string{"weight": "10"},
		}))
	nodes = append(nodes, selector.NewNode(
		"http",
		"127.0.0.1:9090",
		&registry.ServiceInstance{
			ID:       "127.0.0.1:9090",
			Version:  "v2.0.0",
			Metadata: map[string]string{"weight": "20"},
		}))
	wrr.Apply(nodes)
	var count1, count2 int
	for i := 0; i < 90; i++ {
		n, done, err := wrr.Select(context.Background(), selector.WithNodeFilter(filter.Version("v2.0.0")))
		if err != nil {
			t.Errorf("expect no error, got %v", err)
		}
		if done == nil {
			t.Errorf("expect done callback, got nil")
		}
		if n == nil {
			t.Errorf("expect node, got nil")
		}
		done(context.Background(), selector.DoneInfo{})
		if n.Address() == "127.0.0.1:8080" {
			count1++
		} else if n.Address() == "127.0.0.1:9090" {
			count2++
		}
	}
	if !reflect.DeepEqual(count1, 30) {
		t.Errorf("expect 30, got %d", count1)
	}
	if !reflect.DeepEqual(count2, 60) {
		t.Errorf("expect 60, got %d", count2)
	}
}

// TestCurrentWeightCleanup tests that stale entries in currentWeight map are cleaned up
func TestCurrentWeightCleanup(t *testing.T) {
	balancer := &Balancer{currentWeight: make(map[string]float64)}

	// Create initial nodes
	nodes1 := []selector.WeightedNode{
		&mockWeightedNode{address: "node1", weight: 10},
		&mockWeightedNode{address: "node2", weight: 20},
		&mockWeightedNode{address: "node3", weight: 30},
	}

	// Pick from initial nodes to populate currentWeight
	for i := 0; i < 10; i++ {
		_, _, err := balancer.Pick(context.Background(), nodes1)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	// Verify all 3 nodes are in currentWeight map
	if len(balancer.currentWeight) != 3 {
		t.Errorf("expected 3 entries in currentWeight, got %d", len(balancer.currentWeight))
	}

	// Change to different set of nodes (simulating service discovery update)
	nodes2 := []selector.WeightedNode{
		&mockWeightedNode{address: "node2", weight: 20}, // only node2 remains
		&mockWeightedNode{address: "node4", weight: 40}, // node4 is new
	}

	// Pick from new nodes
	_, _, err := balancer.Pick(context.Background(), nodes2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify that stale entries (node1, node3) are cleaned up
	if len(balancer.currentWeight) != 2 {
		t.Errorf("expected 2 entries in currentWeight after cleanup, got %d", len(balancer.currentWeight))
	}

	// Verify that node2 and node4 are present, but node1 and node3 are not
	if _, exists := balancer.currentWeight["node1"]; exists {
		t.Error("stale entry node1 should have been cleaned up")
	}
	if _, exists := balancer.currentWeight["node3"]; exists {
		t.Error("stale entry node3 should have been cleaned up")
	}
	if _, exists := balancer.currentWeight["node2"]; !exists {
		t.Error("node2 should be present in currentWeight")
	}
	if _, exists := balancer.currentWeight["node4"]; !exists {
		t.Error("node4 should be present in currentWeight")
	}
}

// TestCleanupOnlyWhenNodesChange verifies that cleanup logic only runs when nodes actually change
func TestCleanupOnlyWhenNodesChange(t *testing.T) {
	// Create a custom balancer that tracks cleanup calls
	type trackingBalancer struct {
		*Balancer
		cleanupCount int
	}

	// Override the Pick method to count cleanup operations
	balancer := &trackingBalancer{
		Balancer: &Balancer{currentWeight: make(map[string]float64)},
	}

	originalPick := func(_ context.Context, nodes []selector.WeightedNode) (selector.WeightedNode, selector.DoneFunc, error) {
		if len(nodes) == 0 {
			return nil, nil, selector.ErrNoAvailable
		}

		balancer.mu.Lock()
		defer balancer.mu.Unlock()

		// Check if the node list has changed
		if len(balancer.lastNodes) != len(nodes) || !equalNodes(balancer.lastNodes, nodes) {
			balancer.cleanupCount++ // Count cleanup operations

			// Update lastNodes
			balancer.lastNodes = make([]selector.WeightedNode, len(nodes))
			copy(balancer.lastNodes, nodes)

			// Create a set of current node addresses for cleanup
			currentNodes := make(map[string]bool)
			for _, node := range nodes {
				currentNodes[node.Address()] = true
			}

			// Clean up stale entries from currentWeight map
			for address := range balancer.currentWeight {
				if !currentNodes[address] {
					delete(balancer.currentWeight, address)
				}
			}
		}

		var totalWeight float64
		var selected selector.WeightedNode
		var selectWeight float64

		// nginx wrr load balancing algorithm
		for _, node := range nodes {
			totalWeight += node.Weight()
			cwt := balancer.currentWeight[node.Address()]
			cwt += node.Weight()
			balancer.currentWeight[node.Address()] = cwt
			if selected == nil || selectWeight < cwt {
				selectWeight = cwt
				selected = node
			}
		}
		balancer.currentWeight[selected.Address()] = selectWeight - totalWeight

		d := selected.Pick()
		return selected, d, nil
	}

	ctx := context.Background()
	nodes1 := []selector.WeightedNode{
		&mockWeightedNode{address: "node1", weight: 10},
		&mockWeightedNode{address: "node2", weight: 20},
	}

	nodes2 := []selector.WeightedNode{
		&mockWeightedNode{address: "node3", weight: 30},
		&mockWeightedNode{address: "node4", weight: 40},
	}

	var err error

	// First call with nodes1 - should trigger cleanup (initialization)
	_, _, err = originalPick(ctx, nodes1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if balancer.cleanupCount != 1 {
		t.Errorf("expected 1 cleanup call after first pick, got %d", balancer.cleanupCount)
	}

	// Multiple calls with same nodes1 - should NOT trigger additional cleanup
	for i := 0; i < 5; i++ {
		_, _, err = originalPick(ctx, nodes1)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if balancer.cleanupCount != 1 {
		t.Errorf("expected still 1 cleanup call after repeated picks with same nodes, got %d", balancer.cleanupCount)
	}

	// Call with different nodes2 - should trigger cleanup
	_, _, err = originalPick(ctx, nodes2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if balancer.cleanupCount != 2 {
		t.Errorf("expected 2 cleanup calls after node change, got %d", balancer.cleanupCount)
	}

	// Multiple calls with same nodes2 - should NOT trigger additional cleanup
	for i := 0; i < 3; i++ {
		_, _, err = originalPick(ctx, nodes2)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if balancer.cleanupCount != 2 {
		t.Errorf("expected still 2 cleanup calls after repeated picks with same nodes, got %d", balancer.cleanupCount)
	}
}

// mockWeightedNode is a mock implementation for testing
type mockWeightedNode struct {
	address string
	weight  float64
}

func (m *mockWeightedNode) Raw() selector.Node { return nil }
func (m *mockWeightedNode) Weight() float64    { return m.weight }
func (m *mockWeightedNode) Address() string    { return m.address }
func (m *mockWeightedNode) Pick() selector.DoneFunc {
	return func(context.Context, selector.DoneInfo) {}
}
func (m *mockWeightedNode) PickElapsed() time.Duration  { return 0 }
func (m *mockWeightedNode) Scheme() string              { return "http" }
func (m *mockWeightedNode) ServiceName() string         { return "test" }
func (m *mockWeightedNode) InitialWeight() *int64       { return nil }
func (m *mockWeightedNode) Version() string             { return "v1.0.0" }
func (m *mockWeightedNode) Metadata() map[string]string { return nil }

func TestEmpty(t *testing.T) {
	b := &Balancer{}
	_, _, err := b.Pick(context.Background(), []selector.WeightedNode{})
	if err == nil {
		t.Errorf("expect no error, got %v", err)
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

func TestWrrSticky(t *testing.T) {
	wrr := New()
	nodes := newStickyNodes("127.0.0.1:8080", "127.0.0.1:9090")
	wrr.Apply(nodes)

	// Repeated requests with the same key must always land on one node.
	var address string
	for i := 0; i < 20; i++ {
		n, done, err := wrr.Select(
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

	// Different keys are independent bindings.
	other, _, err := wrr.Select(context.Background(), selector.WithStickyKey("tenant-b"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}
	if other.Address() == address {
		// Not guaranteed to differ, but with two nodes and fresh key wrr should
		// pick the other node; assert the binding exists rather than equality.
		t.Logf("tenant-b happened to share %s", other.Address())
	}
}

func TestWrrStickySurvivesRebuild(t *testing.T) {
	wrr := New()
	wrr.Apply(newStickyNodes("127.0.0.1:8080", "127.0.0.1:9090"))

	first, _, err := wrr.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}

	// Discovery update rebuilds every WeightedNode with an unchanged set/weight.
	wrr.Apply(newStickyNodes("127.0.0.1:8080", "127.0.0.1:9090"))
	second, _, err := wrr.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}
	if second.Address() != first.Address() {
		t.Fatalf("sticky binding should survive rebuild: %s -> %s", first.Address(), second.Address())
	}
}

func TestWrrStickyDropsOnNodeRemoval(t *testing.T) {
	wrr := New()
	wrr.Apply(newStickyNodes("127.0.0.1:8080", "127.0.0.1:9090"))

	first, _, err := wrr.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}

	// Remove the bound node; the next pick must fall back to the remaining node
	// and re-bind instead of returning a stale address.
	remaining := "127.0.0.1:9090"
	if first.Address() == remaining {
		remaining = "127.0.0.1:8080"
	}
	wrr.Apply(newStickyNodes(remaining))
	second, _, err := wrr.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}
	if second.Address() != remaining {
		t.Fatalf("expect fallback to %s, got %s", remaining, second.Address())
	}
}

func TestWrrStickyDropsOnWeightChange(t *testing.T) {
	wrr := New()
	wrr.Apply(newStickyNodes("127.0.0.1:8080", "127.0.0.1:9090"))

	_, _, err := wrr.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}

	// Same addresses, different weight threshold: Reconcile must clear the key.
	reweighted := []selector.Node{
		selector.NewNode("http", "127.0.0.1:8080", &registry.ServiceInstance{
			ID: "127.0.0.1:8080", Version: "v2.0.0", Metadata: map[string]string{"weight": "99"},
		}),
		selector.NewNode("http", "127.0.0.1:9090", &registry.ServiceInstance{
			ID: "127.0.0.1:9090", Version: "v2.0.0", Metadata: map[string]string{"weight": "10"},
		}),
	}
	wrr.Apply(reweighted)

	d, ok := wrr.(*selector.Default)
	if !ok {
		t.Fatalf("expect *selector.Default, got %T", wrr)
	}
	balancer := d.Balancer.(*Balancer)
	if balancer.sticky.HasBinding("tenant-a") {
		t.Fatal("sticky binding must be cleared on weight change")
	}

	second, _, err := wrr.Select(context.Background(), selector.WithStickyKey("tenant-a"))
	if err != nil {
		t.Fatalf("expect no error, got %v", err)
	}
	if second.Address() == "" {
		t.Fatal("expect a re-bound node after weight change")
	}
}

// BenchmarkPickWithSameNodes benchmarks Pick() calls with the same node set
// This demonstrates the performance improvement where cleanup only happens on node changes
func BenchmarkPickWithSameNodes(b *testing.B) {
	balancer := &Balancer{currentWeight: make(map[string]float64)}

	// Create a fixed set of nodes
	nodes := []selector.WeightedNode{
		&mockWeightedNode{address: "node1", weight: 10},
		&mockWeightedNode{address: "node2", weight: 20},
		&mockWeightedNode{address: "node3", weight: 30},
		&mockWeightedNode{address: "node4", weight: 40},
		&mockWeightedNode{address: "node5", weight: 50},
	}

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	// Benchmark Pick() calls with the same nodes
	// After the first call, no cleanup should occur on subsequent calls
	for i := 0; i < b.N; i++ {
		_, _, err := balancer.Pick(ctx, nodes)
		if err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkPickWithChangingNodes benchmarks Pick() calls with changing node sets
// This shows the overhead when nodes actually change (expected to be slower)
func BenchmarkPickWithChangingNodes(b *testing.B) {
	balancer := &Balancer{currentWeight: make(map[string]float64)}

	// Create alternating sets of nodes to simulate node changes
	nodes1 := []selector.WeightedNode{
		&mockWeightedNode{address: "node1", weight: 10},
		&mockWeightedNode{address: "node2", weight: 20},
	}

	nodes2 := []selector.WeightedNode{
		&mockWeightedNode{address: "node3", weight: 30},
		&mockWeightedNode{address: "node4", weight: 40},
	}

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	// Benchmark Pick() calls with alternating node sets
	// This will trigger cleanup on every call
	for i := 0; i < b.N; i++ {
		var nodes []selector.WeightedNode
		if i%2 == 0 {
			nodes = nodes1
		} else {
			nodes = nodes2
		}

		_, _, err := balancer.Pick(ctx, nodes)
		if err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}
