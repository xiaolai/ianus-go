package ipc

import "sync"

// subOutbox buffers subscriber events non-blockingly and coalesces overflows
// into a LagNotice without stalling the event producer.
type subOutbox struct {
	mu         sync.Mutex
	capacity   int
	queue      []Event
	dropped    uint64
	missedFrom int64
	lastMissed int64
	finished   bool
	closed     bool
	notify     chan struct{}
}

func newSubOutbox(capacity int) *subOutbox {
	if capacity <= 0 {
		capacity = DefaultSubscribeBuffer
	}
	return &subOutbox{
		capacity: capacity,
		queue:    make([]Event, 0, min(capacity, 64)),
		notify:   make(chan struct{}, 1),
	}
}

func (o *subOutbox) signal() {
	select {
	case o.notify <- struct{}{}:
	default:
	}
}

// push enqueues ev without blocking. If the queue is at capacity, ev is dropped
// and lag counters are updated so a LagNotice is emitted as soon as space frees.
func (o *subOutbox) push(ev Event) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || o.finished {
		return false
	}
	if len(o.queue) >= o.capacity {
		if o.dropped == 0 {
			o.missedFrom = ev.Seq
		}
		o.dropped++
		o.lastMissed = ev.Seq
		o.signal()
		return true
	}
	o.queue = append(o.queue, ev)
	o.signal()
	return true
}

func (o *subOutbox) markFinished() {
	o.mu.Lock()
	o.finished = true
	o.mu.Unlock()
	o.signal()
}

func (o *subOutbox) close() {
	o.mu.Lock()
	o.closed = true
	o.queue = nil
	o.mu.Unlock()
	o.signal()
}

// pop returns the next LagNotice (prioritized when dropped > 0) or queued Event.
// When ok is false, either closed is true or finished and fully drained (done == true).
func (o *subOutbox) pop() (ev *Event, lag *LagNotice, done bool, ok bool) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.closed {
		return nil, nil, false, false
	}
	if o.dropped > 0 {
		notice := &LagNotice{
			Dropped:       o.dropped,
			MissedFromSeq: o.missedFrom,
			LastMissedSeq: o.lastMissed,
		}
		o.dropped = 0
		o.missedFrom = 0
		o.lastMissed = 0
		return nil, notice, false, true
	}
	if len(o.queue) > 0 {
		item := o.queue[0]
		copy(o.queue, o.queue[1:])
		o.queue[len(o.queue)-1] = Event{}
		o.queue = o.queue[:len(o.queue)-1]
		return &item, nil, false, true
	}
	if o.finished {
		return nil, nil, true, false
	}
	return nil, nil, false, false
}
