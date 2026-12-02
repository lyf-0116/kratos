package selector

import (
	"context"
	"testing"

	"github.com/go-kratos/kratos/v3/registry"
)

func newStickyWeightedNode(addr, weight string) WeightedNode {
	node := NewNode("http", addr, &registry.ServiceInstance{
		ID:       addr,
		Name:     "helloworld",
		Metadata: map[string]string{"weight": weight},
	})
	return (&mockWeightedNodeBuilder{}).Build(node)
}

func TestStickyContext(t *testing.T) {
	if _, ok := StickyKeyFromContext(context.Background()); ok {
		t.Fatal("expect no sticky key in empty context")
	}
	ctx := NewStickyContext(context.Background(), "tenant-a")
	key, ok := StickyKeyFromContext(ctx)
	if !ok || key != "tenant-a" {
		t.Fatalf("expect tenant-a, got %q (ok=%v)", key, ok)
	}
	// An empty key must not attach a context value.
	if NewStickyContext(context.Background(), "") != context.Background() {
		t.Fatal("empty sticky key should return the original context")
	}
}

func TestWithStickyKey(t *testing.T) {
	var options SelectOptions
	WithStickyKey("tenant-a")(&options)
	if options.StickyKey != "tenant-a" {
		t.Fatalf("expect tenant-a, got %q", options.StickyKey)
	}
}

func TestStickyStoreBindLookup(t *testing.T) {
	store := NewStickyStore()
	nodes := []WeightedNode{
		newStickyWeightedNode("127.0.0.1:8080", "10"),
		newStickyWeightedNode("127.0.0.1:9090", "20"),
	}
	store.Bind("tenant-a", nodes[1])

	got, ok := store.Lookup("tenant-a", nodes)
	if !ok || got.Address() != "127.0.0.1:9090" {
		t.Fatalf("expect sticky hit on 127.0.0.1:9090, got %v (ok=%v)", got, ok)
	}
	if _, ok := store.Lookup("unknown", nodes); ok {
		t.Fatal("unknown key must miss")
	}
	if _, ok := store.Lookup("", nodes); ok {
		t.Fatal("empty key must miss")
	}
}

func TestStickyStoreSurvivesRebuild(t *testing.T) {
	store := NewStickyStore()
	first := []WeightedNode{
		newStickyWeightedNode("127.0.0.1:8080", "10"),
		newStickyWeightedNode("127.0.0.1:9090", "20"),
	}
	store.Bind("tenant-a", first[0])

	// Apply rebuilds every WeightedNode, but addresses stay stable.
	rebuilt := []WeightedNode{
		newStickyWeightedNode("127.0.0.1:8080", "10"),
		newStickyWeightedNode("127.0.0.1:9090", "20"),
	}
	store.Reconcile(rebuilt)
	got, ok := store.Lookup("tenant-a", rebuilt)
	if !ok || got.Address() != "127.0.0.1:8080" {
		t.Fatalf("sticky binding should survive an unchanged rebuild, got %v (ok=%v)", got, ok)
	}
}

func TestStickyStoreReconcileNodeSet(t *testing.T) {
	store := NewStickyStore()
	nodes := []WeightedNode{
		newStickyWeightedNode("127.0.0.1:8080", "10"),
		newStickyWeightedNode("127.0.0.1:9090", "20"),
	}
	store.Bind("tenant-a", nodes[0])

	// Bound node disappears from the applied node set.
	remaining := []WeightedNode{newStickyWeightedNode("127.0.0.1:9090", "20")}
	store.Reconcile(remaining)
	if _, ok := store.Lookup("tenant-a", remaining); ok {
		t.Fatal("binding must be invalidated when its node leaves the set")
	}
}

func TestStickyStoreReconcileWeight(t *testing.T) {
	store := NewStickyStore()
	nodes := []WeightedNode{
		newStickyWeightedNode("127.0.0.1:8080", "10"),
		newStickyWeightedNode("127.0.0.1:9090", "20"),
	}
	store.Bind("tenant-a", nodes[0])

	// Same set, unchanged weights: binding stays.
	unchanged := []WeightedNode{
		newStickyWeightedNode("127.0.0.1:8080", "10"),
		newStickyWeightedNode("127.0.0.1:9090", "20"),
	}
	store.Reconcile(unchanged)
	if _, ok := store.Lookup("tenant-a", unchanged); !ok {
		t.Fatal("binding must survive when the weight threshold is unchanged")
	}

	// Weight threshold changes: binding must be dropped.
	reweighted := []WeightedNode{
		newStickyWeightedNode("127.0.0.1:8080", "30"),
		newStickyWeightedNode("127.0.0.1:9090", "20"),
	}
	store.Reconcile(reweighted)
	if _, ok := store.Lookup("tenant-a", reweighted); ok {
		t.Fatal("binding must be invalidated when the node weight changes")
	}
}

func TestStickyStoreLookupFiltered(t *testing.T) {
	store := NewStickyStore()
	all := []WeightedNode{
		newStickyWeightedNode("127.0.0.1:8080", "10"),
		newStickyWeightedNode("127.0.0.1:9090", "20"),
	}
	store.Bind("tenant-a", all[0])

	// A node filter removed the bound node from the candidates.
	filtered := []WeightedNode{all[1]}
	if _, ok := store.Lookup("tenant-a", filtered); ok {
		t.Fatal("sticky lookup must miss when the bound node is filtered out")
	}
}

func TestStickyStoreNilSafe(t *testing.T) {
	var store *StickyStore
	nodes := []WeightedNode{newStickyWeightedNode("127.0.0.1:8080", "10")}
	if _, ok := store.Lookup("k", nodes); ok {
		t.Fatal("nil store lookup must miss")
	}
	store.Bind("k", nodes[0])
	store.Reconcile(nodes)
}
