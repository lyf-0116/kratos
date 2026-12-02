package selector

import "context"

type stickyKey struct{}

// NewStickyContext returns a copy of ctx carrying sticky key.
func NewStickyContext(ctx context.Context, key string) context.Context {
	if key == "" {
		return ctx
	}
	return context.WithValue(ctx, stickyKey{}, key)
}

// StickyKeyFromContext returns the sticky key carried by ctx, if any.
func StickyKeyFromContext(ctx context.Context) (string, bool) {
	key, ok := ctx.Value(stickyKey{}).(string)
	return key, ok
}

type stickyEntry struct {
	address string
	weight  *int64
}

// StickyRebalancer is implemented by balancers keeping sticky bindings. The
// selector calls Rebalance from Apply so the balancer can invalidate the
// bindings against the freshly applied node set.
type StickyRebalancer interface {
	Rebalance(nodes []WeightedNode)
}

// StickyStore maps request sticky keys to node addresses.
//
// Bindings are keyed by node Address instead of the WeightedNode pointer
// because Apply rebuilds every WeightedNode on each discovery update, which
// would invalidate pointer based mappings. Address based bindings survive a
// rebuild and are reconciled in Reconcile: an entry is dropped only when its
// node disappears from the node set or when the node weight threshold
// changes. Both wrr and p2c share this logic so they give up stickiness under
// exactly the same conditions.
type StickyStore struct {
	entries map[string]stickyEntry
}

// NewStickyStore creates an empty StickyStore.
func NewStickyStore() *StickyStore {
	return &StickyStore{entries: make(map[string]stickyEntry)}
}

// Lookup returns the node currently bound to key among nodes. It reports a
// miss when key is empty, no binding exists, the bound node is no longer
// present (removed or filtered out), or the binding was invalidated.
func (s *StickyStore) Lookup(key string, nodes []WeightedNode) (WeightedNode, bool) {
	if s == nil || key == "" {
		return nil, false
	}
	entry, ok := s.entries[key]
	if !ok {
		return nil, false
	}
	for _, node := range nodes {
		if node.Address() == entry.address {
			return node, true
		}
	}
	return nil, false
}

// Bind records that key is pinned to node.
func (s *StickyStore) Bind(key string, node WeightedNode) {
	if s == nil || key == "" || node == nil {
		return
	}
	s.entries[key] = stickyEntry{address: node.Address(), weight: cloneWeight(node.InitialWeight())}
}

// HasBinding reports whether key still has a stored binding. It does not check
// whether the bound node is currently available; use Lookup for that.
func (s *StickyStore) HasBinding(key string) bool {
	if s == nil {
		return false
	}
	_, ok := s.entries[key]
	return ok
}

// Reconcile drops every binding whose node is absent from nodes or whose
// node weight changed. It is driven by the selector Apply so that a full
// WeightedNode rebuild does not invalidate still-valid bindings.
func (s *StickyStore) Reconcile(nodes []WeightedNode) {
	if s == nil {
		return
	}
	current := make(map[string]*int64, len(nodes))
	for _, node := range nodes {
		current[node.Address()] = node.InitialWeight()
	}
	for key, entry := range s.entries {
		weight, ok := current[entry.address]
		if !ok || !equalWeight(weight, entry.weight) {
			delete(s.entries, key)
		}
	}
}

func cloneWeight(weight *int64) *int64 {
	if weight == nil {
		return nil
	}
	value := *weight
	return &value
}

func equalWeight(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
