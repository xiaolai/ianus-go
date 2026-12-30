package activity

import (
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"
)

const defaultBusBufferSize = 256

// BusConfig configures an in-memory Activity Bus.
type BusConfig struct {
	BufferSize int       // default 256 per subscriber
	Redactor   *Redactor // defaults to NewRedactor()
}

// Bus is a non-blocking, strictly monotonic in-memory fan-out broadcaster for
// redacted Activity Stream envelopes.
type Bus struct {
	bufSize  int
	redactor *Redactor

	mu      sync.Mutex
	closed  bool
	lastSeq int64
	subs    map[*Subscription]struct{}
}

// Subscription receives filtered envelopes from a Bus.
type Subscription struct {
	bus     *Bus
	filter  Filter
	ch      chan Envelope
	dropped atomic.Uint64

	mu         sync.Mutex
	closed     bool
	lagging    bool
	missedFrom int64
	lastMissed int64
}

// NewBus constructs a Bus with cfg defaults applied.
func NewBus(cfg BusConfig) *Bus {
	bufSize := cfg.BufferSize
	if bufSize <= 0 {
		bufSize = defaultBusBufferSize
	}
	redactor := cfg.Redactor
	if redactor == nil {
		redactor = NewRedactor()
	}
	return &Bus{
		bufSize:  bufSize,
		redactor: redactor,
		subs:     make(map[*Subscription]struct{}),
	}
}

// Subscribe registers a non-blocking subscriber with the given filter and
// channel buffer size (<=0 uses BusConfig.BufferSize). If the bus is already
// closed, the returned Subscription has a closed Events channel.
func (b *Bus) Subscribe(f Filter, bufSize int) *Subscription {
	if bufSize <= 0 {
		bufSize = b.bufSize
	}
	sub := &Subscription{
		bus:    b,
		filter: f,
		ch:     make(chan Envelope, bufSize),
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		sub.closed = true
		close(sub.ch)
		return sub
	}
	b.subs[sub] = struct{}{}
	return sub
}

// Publish redacts e if needed, enforces strictly monotonic Seq, and fans out
// non-blockingly to all matching subscribers. Slow subscribers drop incoming
// events (DropIfFull) and receive a KindSubscriberLagged marker on recovery.
func (b *Bus) Publish(e Envelope) {
	if !e.Redacted {
		e = b.redactor.RedactEnvelope(e)
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	if e.Seq <= b.lastSeq {
		e.Seq = b.lastSeq + 1
	}
	b.lastSeq = e.Seq

	for sub := range b.subs {
		if !sub.filter.Match(e) {
			continue
		}
		sub.deliver(e)
	}
}

// Close closes the Bus and all active subscriber channels exactly once.
func (b *Bus) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	for sub := range b.subs {
		sub.closeLocked()
	}
	b.subs = nil
}

// Events returns the subscriber's read-only envelope channel.
func (s *Subscription) Events() <-chan Envelope {
	return s.ch
}

// Dropped returns the total number of envelopes dropped for this subscriber.
func (s *Subscription) Dropped() uint64 {
	return s.dropped.Load()
}

// Close unsubscribes and closes the subscriber channel. Idempotent.
func (s *Subscription) Close() {
	if s.bus == nil {
		s.closeLocked()
		return
	}
	s.bus.mu.Lock()
	defer s.bus.mu.Unlock()
	if s.bus.subs != nil {
		delete(s.bus.subs, s)
	}
	s.closeLocked()
}

func (s *Subscription) closeLocked() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	close(s.ch)
}

func (s *Subscription) deliver(e Envelope) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}

	lagEmitted := false
	if s.lagging {
		lagEnv := newLaggedEnvelope(s.missedFrom, s.lastMissed, e.TS)
		select {
		case s.ch <- lagEnv:
			s.lagging = false
			s.missedFrom = 0
			s.lastMissed = 0
			lagEmitted = true
		default:
			s.dropped.Add(1)
			s.lastMissed = e.Seq
			return
		}
	}

	select {
	case s.ch <- e:
	default:
		s.dropped.Add(1)
		if !lagEmitted {
			s.lagging = true
			s.missedFrom = e.Seq
			s.lastMissed = e.Seq
		}
	}
}

func newLaggedEnvelope(missedFrom, currentSeq int64, ts time.Time) Envelope {
	payload, err := json.Marshal(Lagged{
		MissedFrom: missedFrom,
		CurrentSeq: currentSeq,
	})
	if err != nil {
		payload = nil
	}
	return Envelope{
		Seq:      currentSeq,
		TS:       ts,
		Level:    LevelL0,
		Kind:     KindSubscriberLagged,
		Redacted: true,
		Payload:  payload,
	}
}
