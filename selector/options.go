package selector

// SelectOptions is Select Options.
type SelectOptions struct {
	NodeFilters []NodeFilter
	// StickyKey keeps requests carrying the same key pinned to the same node
	// until the node set or a node weight changes.
	StickyKey string
}

// SelectOption is Selector option.
type SelectOption func(*SelectOptions)

// WithNodeFilter with filter options
func WithNodeFilter(fn ...NodeFilter) SelectOption {
	return func(opts *SelectOptions) {
		opts.NodeFilters = fn
	}
}

// WithStickyKey pins every request carrying key to the same node as long as
// the node remains available and its weight is unchanged. An empty key keeps
// the default non-sticky behavior.
func WithStickyKey(key string) SelectOption {
	return func(opts *SelectOptions) {
		opts.StickyKey = key
	}
}
