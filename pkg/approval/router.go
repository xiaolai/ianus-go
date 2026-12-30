package approval

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/xiaolai/ianus-go/pkg/state"
)

const maxResolvedTombstones = 8192

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

type entry struct {
	req      PendingRequest
	owner    CallerOwner
	ch       chan Result
	resolved bool
}

// Router manages concurrent, owner-bound, single-use pending approvals.
// Every method is safe for concurrent use and never spawns goroutines.
type Router struct {
	mu            sync.Mutex
	clock         state.Clock
	entries       map[string]*entry
	resolvedOrder []string
}

// NewRouter constructs a Router using clock for timestamps (defaulting to UTC wall clock).
func NewRouter(clock state.Clock) *Router {
	if clock == nil {
		clock = systemClock{}
	}
	return &Router{
		clock:   clock,
		entries: make(map[string]*entry),
	}
}

// Register adds an open approval and returns a 1-buffered result channel that
// receives exactly one Result and is closed upon resolution or failure.
func (r *Router) Register(req PendingRequest, owner CallerOwner) (<-chan Result, error) {
	if req.ApprovalID == "" {
		return nil, fmt.Errorf("%w: empty approval_id", ErrInvalidRequest)
	}
	normReq, normOwner, err := reconcileOwner(req, owner)
	if err != nil {
		return nil, err
	}
	normReq = cloneRequest(normReq)

	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, exists := r.entries[normReq.ApprovalID]; exists {
		if existing.resolved {
			return nil, fmt.Errorf("%w: approval_id %q", ErrApprovalAlreadyResolved, normReq.ApprovalID)
		}
		return nil, fmt.Errorf("%w: duplicate pending approval_id %q", ErrInvalidRequest, normReq.ApprovalID)
	}
	if normReq.CreatedAt.IsZero() {
		normReq.CreatedAt = r.clock.Now()
	}

	ch := make(chan Result, 1)
	r.entries[normReq.ApprovalID] = &entry{
		req:   normReq,
		owner: normOwner,
		ch:    ch,
	}
	return ch, nil
}

// Resolve atomically fulfills and closes the waiter once. Mismatched owners,
// invalid decisions, or duplicate resolutions fail closed without mutating open entries.
func (r *Router) Resolve(approvalID string, owner CallerOwner, dec Decision) error {
	if approvalID == "" {
		return fmt.Errorf("%w: empty approval_id", ErrInvalidRequest)
	}
	if !dec.Kind.Valid() {
		return fmt.Errorf("%w: invalid decision kind %d", ErrInvalidRequest, dec.Kind)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	e, ok := r.entries[approvalID]
	if !ok {
		return ErrApprovalNotFound
	}
	if !ownerMatches(e.owner, owner) {
		return ErrApprovalOwnerMismatch
	}
	if dec.Actor != "" && e.owner.Principal != "" && dec.Actor != e.owner.Principal {
		return ErrApprovalOwnerMismatch
	}
	if e.resolved {
		return ErrApprovalAlreadyResolved
	}

	r.finishEntryLocked(approvalID, e, Result{
		Decision: cloneDecision(dec),
	})
	return nil
}

// FailServer immediately resolves every pending waiter bound to serverID with ErrServerLost.
func (r *Router) FailServer(serverID string, cause error) int {
	if serverID == "" {
		return 0
	}
	err := wrapCause(ErrServerLost, cause)
	return r.failMatching(err, func(e *entry) bool {
		return e.req.ServerID == serverID
	})
}

// FailTurn immediately resolves every pending waiter bound to turnID with ErrTurnCancelled.
func (r *Router) FailTurn(turnID string, cause error) int {
	if turnID == "" {
		return 0
	}
	err := wrapCause(ErrTurnCancelled, cause)
	return r.failMatching(err, func(e *entry) bool {
		return e.req.TurnID == turnID
	})
}

// PendingCount returns the count of unresolved approvals matching turnID (or all if turnID == "").
func (r *Router) PendingCount(turnID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	count := 0
	for _, e := range r.entries {
		if e.resolved {
			continue
		}
		if turnID == "" || e.req.TurnID == turnID {
			count++
		}
	}
	return count
}

// ListPending returns cloned unresolved requests for turnID (or all if turnID == "").
func (r *Router) ListPending(turnID string) []PendingRequest {
	return r.Pending(Filter{TurnID: turnID})
}

// Pending returns cloned unresolved requests matching filter, ordered by CreatedAt then ApprovalID.
func (r *Router) Pending(filter Filter) []PendingRequest {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]PendingRequest, 0)
	for _, e := range r.entries {
		if e.resolved || !matchesFilter(e.req, filter) {
			continue
		}
		out = append(out, cloneRequest(e.req))
	}
	slices.SortFunc(out, func(a, b PendingRequest) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ApprovalID, b.ApprovalID)
	})
	return out
}

// Get returns a cloned snapshot of an unresolved approval by ID.
func (r *Router) Get(approvalID string) (PendingRequest, bool) {
	if approvalID == "" {
		return PendingRequest{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	e, ok := r.entries[approvalID]
	if !ok || e.resolved {
		return PendingRequest{}, false
	}
	return cloneRequest(e.req), true
}

func (r *Router) failMatching(err error, pred func(*entry) bool) int {
	res := Result{
		// Explicitly set DecisionCancel so no failure can ever resemble zero-value DecisionAllowOnce.
		Decision: Decision{
			Kind:   DecisionCancel,
			Reason: err.Error(),
		},
		Err: err,
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	count := 0
	for id, e := range r.entries {
		if e.resolved || !pred(e) {
			continue
		}
		r.finishEntryLocked(id, e, res)
		count++
	}
	return count
}

func (r *Router) finishEntryLocked(id string, e *entry, res Result) {
	e.resolved = true
	e.req.Options = nil
	e.req.RawPayload = nil
	e.req.Summary = ""

	e.ch <- res
	close(e.ch)
	e.ch = nil

	r.resolvedOrder = append(r.resolvedOrder, id)
	for len(r.resolvedOrder) > maxResolvedTombstones {
		evictID := r.resolvedOrder[0]
		r.resolvedOrder[0] = ""
		r.resolvedOrder = r.resolvedOrder[1:]
		if victim, ok := r.entries[evictID]; ok && victim.resolved {
			delete(r.entries, evictID)
		}
	}
}

func reconcileOwner(req PendingRequest, owner CallerOwner) (PendingRequest, CallerOwner, error) {
	if req.Generation < 0 || owner.Generation < 0 {
		return PendingRequest{}, CallerOwner{}, fmt.Errorf("%w: negative generation", ErrInvalidRequest)
	}
	var err error
	if req.SessionID, owner.SessionID, err = reconcileField(req.SessionID, owner.SessionID, "session_id"); err != nil {
		return PendingRequest{}, CallerOwner{}, err
	}
	if req.TurnID, owner.TurnID, err = reconcileField(req.TurnID, owner.TurnID, "turn_id"); err != nil {
		return PendingRequest{}, CallerOwner{}, err
	}
	if req.AccountID, owner.AccountID, err = reconcileField(req.AccountID, owner.AccountID, "account_id"); err != nil {
		return PendingRequest{}, CallerOwner{}, err
	}
	if req.Generation != 0 && owner.Generation != 0 && req.Generation != owner.Generation {
		return PendingRequest{}, CallerOwner{}, fmt.Errorf("%w: generation mismatch (%d != %d)", ErrApprovalOwnerMismatch, req.Generation, owner.Generation)
	}
	if req.Generation == 0 {
		req.Generation = owner.Generation
	}
	if owner.Generation == 0 {
		owner.Generation = req.Generation
	}
	return req, owner, nil
}

func reconcileField(reqVal, ownerVal, field string) (string, string, error) {
	if reqVal != "" && ownerVal != "" && reqVal != ownerVal {
		return "", "", fmt.Errorf("%w: %s mismatch", ErrApprovalOwnerMismatch, field)
	}
	if reqVal == "" {
		reqVal = ownerVal
	}
	if ownerVal == "" {
		ownerVal = reqVal
	}
	return reqVal, ownerVal, nil
}

func ownerMatches(expected, actual CallerOwner) bool {
	return expected.SessionID == actual.SessionID &&
		expected.TurnID == actual.TurnID &&
		expected.AccountID == actual.AccountID &&
		expected.Generation == actual.Generation &&
		expected.Principal == actual.Principal
}

func matchesFilter(req PendingRequest, f Filter) bool {
	if f.ServerID != "" && req.ServerID != f.ServerID {
		return false
	}
	if f.SessionID != "" && req.SessionID != f.SessionID {
		return false
	}
	if f.TurnID != "" && req.TurnID != f.TurnID {
		return false
	}
	if f.AccountID != "" && req.AccountID != f.AccountID {
		return false
	}
	if f.Kind != "" && req.Kind != f.Kind {
		return false
	}
	return true
}

func wrapCause(sentinel, cause error) error {
	if cause == nil {
		return sentinel
	}
	if errors.Is(cause, sentinel) {
		return cause
	}
	return fmt.Errorf("%w: %w", sentinel, cause)
}

func cloneRequest(req PendingRequest) PendingRequest {
	req.Options = slices.Clone(req.Options)
	req.RawPayload = slices.Clone(req.RawPayload)
	return req
}

func cloneDecision(dec Decision) Decision {
	if dec.Answers != nil {
		dec.Answers = cloneMap(dec.Answers)
	}
	return dec
}

func cloneMap(src map[string]any) map[string]any {
	dst := maps.Clone(src)
	for k, v := range dst {
		dst[k] = cloneValue(v)
	}
	return dst
}

func cloneValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		return cloneMap(tv)
	case []any:
		out := make([]any, len(tv))
		for i, item := range tv {
			out[i] = cloneValue(item)
		}
		return out
	case []string:
		return slices.Clone(tv)
	default:
		return v
	}
}
