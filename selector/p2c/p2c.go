package p2c

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-kratos/kratos/v3/selector"
	"github.com/go-kratos/kratos/v3/selector/node/ewma"
)

const (
	forcePick = time.Second * 3
	// Name is p2c(Pick of 2 choices) balancer name
	Name = "p2c"
)

var _ selector.Balancer = (*Balancer)(nil)

// weightedNode is a short local alias keeping internal signatures within the
// line length limit; the public API still uses selector.WeightedNode.
type weightedNode = selector.WeightedNode

// Option is p2c builder option.
type Option func(o *options)

// options is p2c builder options
type options struct{}

// New creates a p2c selector.
func New(opts ...Option) selector.Selector {
	return NewBuilder(opts...).Build()
}

// Balancer is p2c selector.
type Balancer struct {
	mu     sync.Mutex
	r      *rand.Rand
	picked atomic.Bool
	sticky *selector.StickyStore
}

// choose two distinct nodes.
func (s *Balancer) prePick(nodes []selector.WeightedNode) (nodeA selector.WeightedNode, nodeB selector.WeightedNode) {
	s.mu.Lock()
	a := s.r.IntN(len(nodes))
	b := s.r.IntN(len(nodes) - 1)
	s.mu.Unlock()
	if b >= a {
		b = b + 1
	}
	nodeA, nodeB = nodes[a], nodes[b]
	return
}

// Pick pick a node.
func (s *Balancer) Pick(ctx context.Context, nodes []selector.WeightedNode) (selector.WeightedNode, selector.DoneFunc, error) {
	if len(nodes) == 0 {
		return nil, nil, selector.ErrNoAvailable
	}
	if len(nodes) == 1 {
		return s.bindSticky(ctx, nodes, nodes[0])
	}

	var pc, upc selector.WeightedNode
	nodeA, nodeB := s.prePick(nodes)
	// meta.Weight is the weight set by the service publisher in discovery
	if nodeB.Weight() > nodeA.Weight() {
		pc, upc = nodeB, nodeA
	} else {
		pc, upc = nodeA, nodeB
	}

	// If the failed node has never been selected once during forceGap, it is forced to be selected once
	// Take advantage of forced opportunities to trigger updates of success rate and delay
	if upc.PickElapsed() > forcePick && s.picked.CompareAndSwap(false, true) {
		defer s.picked.Store(false)
		pc = upc
	}
	return s.bindSticky(ctx, nodes, pc)
}

// bindSticky returns the node already bound to the request key when it is
// still a candidate, otherwise it keeps the p2c choice and binds it to the key.
func (s *Balancer) bindSticky(ctx context.Context, nodes []weightedNode, picked weightedNode) (weightedNode, selector.DoneFunc, error) {
	key, ok := selector.StickyKeyFromContext(ctx)
	if !ok {
		done := picked.Pick()
		return picked, done, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if stuck, hit := s.sticky.Lookup(key, nodes); hit {
		done := stuck.Pick()
		return stuck, done, nil
	}
	s.sticky.Bind(key, picked)
	done := picked.Pick()
	return picked, done, nil
}

// Rebalance invalidates sticky bindings against the freshly applied nodes.
func (s *Balancer) Rebalance(nodes []weightedNode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sticky.Reconcile(nodes)
}

// NewBuilder returns a selector builder with p2c balancer
func NewBuilder(opts ...Option) selector.Builder {
	var option options
	for _, opt := range opts {
		opt(&option)
	}
	return &selector.DefaultBuilder{
		Balancer: &Builder{},
		Node:     &ewma.Builder{},
	}
}

// Builder is p2c builder
type Builder struct{}

// Build creates Balancer
func (b *Builder) Build() selector.Balancer {
	return &Balancer{
		r:      rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0)),
		sticky: selector.NewStickyStore(),
	}
}
