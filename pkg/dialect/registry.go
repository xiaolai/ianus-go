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
		r.byID[d.ID()] = d
		r.byProvider[d.Provider()] = d
		r.ordered = append(r.ordered, d)
	}
	return r
}

// Get returns the dialect registered for id.
func (r *Registry) Get(id DialectID) (Dialect, bool) {
	if r == nil {
		return nil, false
	}
	d, ok := r.byID[id]
	return d, ok
}

// ForProvider returns the dialect registered for provider p.
func (r *Registry) ForProvider(p Provider) (Dialect, bool) {
	if r == nil {
		return nil, false
	}
	d, ok := r.byProvider[p]
	return d, ok
}

// List returns all registered dialects in registration order.
func (r *Registry) List() []Dialect {
	if r == nil {
		return nil
	}
	return slices.Clone(r.ordered)
}
