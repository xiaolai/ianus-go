package dialect

import "slices"

// Registry indexes Dialect implementations by DialectID and Provider.
// It is immutable after construction and safe for concurrent reads.
type Registry struct {
	byID       map[DialectID]Dialect
	byProvider map[Provider]Dialect
	ordered    []Dialect
}

// NewRegistry constructs an immutable Registry from dialects.
// When multiple dialects share the same DialectID (for example, agy and grok
// sharing DialectACP) or Provider (for example, claudestream-v1 and
// claude-acp-v1 for ProviderClaude), byID and byProvider retain the
// first-registered dialect. Use ForProviderDialect to select a specific
// non-default dialect for a provider.
func NewRegistry(dialects ...Dialect) *Registry {
	r := &Registry{
		byID:       make(map[DialectID]Dialect, len(dialects)),
		byProvider: make(map[Provider]Dialect, len(dialects)),
		ordered:    make([]Dialect, 0, len(dialects)),
	}
	for _, d := range dialects {
		if d == nil {
			continue
		}
		if _, exists := r.byID[d.ID()]; !exists {
			r.byID[d.ID()] = d
		}
		if _, exists := r.byProvider[d.Provider()]; !exists {
			r.byProvider[d.Provider()] = d
		}
		r.ordered = append(r.ordered, d)
	}
	return r
}

// Get returns the first dialect registered for id.
// When multiple providers share a dialect ID, prefer ForProvider or
// ForProviderDialect as the canonical lookup.
func (r *Registry) Get(id DialectID) (Dialect, bool) {
	if r == nil {
		return nil, false
	}
	d, ok := r.byID[id]
	return d, ok
}

// ForProvider is the canonical lookup returning the default dialect registered
// for provider p.
func (r *Registry) ForProvider(p Provider) (Dialect, bool) {
	if r == nil {
		return nil, false
	}
	d, ok := r.byProvider[p]
	return d, ok
}

// ForProviderDialect returns the registered dialect matching both provider p and
// dialect id.
func (r *Registry) ForProviderDialect(p Provider, id DialectID) (Dialect, bool) {
	if r == nil {
		return nil, false
	}
	for _, d := range r.ordered {
		if d.Provider() == p && d.ID() == id {
			return d, true
		}
	}
	return nil, false
}

// List returns all registered dialects in registration order.
func (r *Registry) List() []Dialect {
	if r == nil {
		return nil
	}
	return slices.Clone(r.ordered)
}
