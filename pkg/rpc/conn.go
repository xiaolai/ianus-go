package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
)

const (
	defaultQueueSize      = 64
	defaultInboundWorkers = 8
)

type callResult struct {
	result json.RawMessage
	err    error
}

type pendingCall struct {
	ch chan callResult
}

type writeItem struct {
	data []byte
	done chan error
}

type inboundTask struct {
	key CorrelationKey
	req IncomingRequest
}

type notifItem struct {
	notif   IncomingNotification
	barrier chan struct{}
}

// Conn is a bounded, full-duplex JSON-RPC 2.0 connection over an NDJSON stream.
type Conn struct {
	rw     io.ReadWriteCloser
	opts   ConnOptions
	framer *Framer

	ctx       context.Context
	cancel    context.CancelFunc
	closedCh  chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	writeCh        chan writeItem
	reqQueue       chan inboundTask
	notifQueue     chan notifItem
	notifWorkerGID atomic.Uint64

	mu         sync.Mutex
	closing    bool
	nextID     int64
	inFlight   map[CorrelationKey]*pendingCall
	workerGIDs map[uint64]struct{}
	termErr    error
	rwCloseErr error
}

// NewConn constructs a full-duplex Conn and starts its read, write, and inbound
// request worker goroutines.
func NewConn(rw io.ReadWriteCloser, opts ConnOptions) *Conn {
	if opts.InboundQueueSize <= 0 {
		opts.InboundQueueSize = defaultQueueSize
	}
	if opts.InboundWorkers <= 0 {
		opts.InboundWorkers = defaultInboundWorkers
	}
	if opts.WriteQueueSize <= 0 {
		opts.WriteQueueSize = defaultQueueSize
	}
	if opts.MaxFrameBytes <= 0 {
		opts.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if opts.MaxJSONDepth <= 0 {
		opts.MaxJSONDepth = DefaultMaxJSONDepth
	}

	ctx, cancel := context.WithCancel(context.Background())
	c := &Conn{
		rw:         rw,
		opts:       opts,
		ctx:        ctx,
		cancel:     cancel,
		closedCh:   make(chan struct{}),
		writeCh:    make(chan writeItem, opts.WriteQueueSize),
		reqQueue:   make(chan inboundTask, opts.InboundQueueSize),
		inFlight:   make(map[CorrelationKey]*pendingCall),
		workerGIDs: make(map[uint64]struct{}),
	}
	if opts.OnNotification != nil {
		c.notifQueue = make(chan notifItem, opts.InboundQueueSize)
	}

	if rw == nil {
		c.shutdown(errors.New("rpc: nil ReadWriteCloser"), false)
		return c
	}

	c.framer = NewFramer(rw, opts.MaxFrameBytes, opts.MaxJSONDepth)
	workers := 2 + opts.InboundWorkers
	if opts.OnNotification != nil {
		workers++
	}
	c.wg.Add(workers)
	go c.writeLoop()
	for range opts.InboundWorkers {
		go c.inboundWorker()
	}
	if opts.OnNotification != nil {
		go c.notifWorker()
	}
	go c.readLoop()
	return c
}

// Call sends a JSON-RPC request and waits for the matching response, context
// cancellation, or connection close.
func (c *Conn) Call(ctx context.Context, method string, params any, out any) error {
	rawParams, err := c.validateOutbound(ctx, method, params)
	if err != nil {
		return err
	}

	entry := &pendingCall{ch: make(chan callResult, 1)}
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return ErrConnClosed
	}
	c.nextID++
	key := CorrelationKey{Direction: ClientToServer, ID: IntID(c.nextID)}
	if _, exists := c.inFlight[key]; exists {
		c.mu.Unlock()
		return ErrDuplicateID
	}
	c.inFlight[key] = entry
	c.mu.Unlock()

	payload, err := json.Marshal(outboundRequest{
		JSONRPC: "2.0",
		ID:      key.ID,
		Method:  method,
		Params:  rawParams,
	})
	if err != nil {
		c.deleteInFlight(key)
		return err
	}

	if err := c.sendWriteSync(ctx, payload); err != nil {
		c.deleteInFlight(key)
		return err
	}

	select {
	case res := <-entry.ch:
		return decodeCallResult(res, out)
	case <-ctx.Done():
		c.deleteInFlight(key)
		return ctx.Err()
	case <-c.closedCh:
		c.deleteInFlight(key)
		select {
		case res := <-entry.ch:
			return decodeCallResult(res, out)
		default:
			return ErrConnClosed
		}
	}
}

// Notify sends a JSON-RPC notification (no ID, no response expected).
func (c *Conn) Notify(ctx context.Context, method string, params any) error {
	rawParams, err := c.validateOutbound(ctx, method, params)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(outboundNotification{
		JSONRPC: "2.0",
		Method:  method,
		Params:  rawParams,
	})
	if err != nil {
		return err
	}
	return c.sendWriteSync(ctx, payload)
}

func (c *Conn) validateOutbound(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if method == "" {
		return nil, fmt.Errorf("%w: empty method", ErrInvalidJSON)
	}
	select {
	case <-c.closedCh:
		return nil, ErrConnClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return marshalParams(params)
}

func (c *Conn) sendWriteSync(ctx context.Context, payload []byte) error {
	item := writeItem{data: payload, done: make(chan error, 1)}
	if err := c.enqueueWrite(item); err != nil {
		return err
	}
	select {
	case werr := <-item.done:
		return werr
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closedCh:
		return ErrConnClosed
	}
}

func decodeCallResult(res callResult, out any) error {
	if res.err != nil {
		return res.err
	}
	if out != nil {
		if err := json.Unmarshal(res.result, out); err != nil {
			return err
		}
	}
	return nil
}

// Done returns a channel closed once the connection begins shutting down.
func (c *Conn) Done() <-chan struct{} {
	return c.closedCh
}

// Err returns the terminal error after Done is closed, or nil while open.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.termErr
}

// Close shuts down the connection idempotently, unblocks all pending calls with
// ErrConnClosed, closes the underlying stream, and waits for internal workers
// when called from outside a Conn worker/callback goroutine.
func (c *Conn) Close() error {
	c.shutdown(ErrConnClosed, true)
	if !c.isWorkerGoroutine() {
		c.wg.Wait()
	}
	c.mu.Lock()
	err := c.rwCloseErr
	c.mu.Unlock()
	return err
}

func (c *Conn) registerWorker() uint64 {
	gid, ok := currentGoroutineID()
	if ok {
		c.mu.Lock()
		c.workerGIDs[gid] = struct{}{}
		c.mu.Unlock()
	}
	return gid
}

func (c *Conn) unregisterWorker(gid uint64) {
	if gid != 0 {
		c.mu.Lock()
		delete(c.workerGIDs, gid)
		c.mu.Unlock()
	}
	c.wg.Done()
}

func (c *Conn) isWorkerGoroutine() bool {
	gid, ok := currentGoroutineID()
	if !ok {
		return false
	}
	c.mu.Lock()
	_, exists := c.workerGIDs[gid]
	c.mu.Unlock()
	return exists
}

func currentGoroutineID() (uint64, bool) {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	const prefix = "goroutine "
	line := buf[:n]
	if !bytes.HasPrefix(line, []byte(prefix)) {
		return 0, false
	}
	rest := line[len(prefix):]
	sp := bytes.IndexByte(rest, ' ')
	if sp <= 0 {
		return 0, false
	}
	id, err := strconv.ParseUint(string(rest[:sp]), 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

func (c *Conn) shutdown(termErr error, closeRW bool) {
	c.closeOnce.Do(func() {
		var rwErr error
		c.mu.Lock()
		c.closing = true
		c.termErr = termErr
		drainErr := ErrConnClosed
		if termErr != nil && !errors.Is(termErr, ErrConnClosed) {
			drainErr = fmt.Errorf("%w: %v", ErrConnClosed, termErr)
		}
		for key, entry := range c.inFlight {
			if key.Direction == ClientToServer && entry != nil {
				select {
				case entry.ch <- callResult{err: drainErr}:
				default:
				}
				close(entry.ch)
			}
		}
		clear(c.inFlight)
		c.mu.Unlock()

		c.cancel()
		close(c.closedCh)

		if c.rw != nil && (closeRW || termErr != nil) {
			rwErr = c.rw.Close()
		}
		c.mu.Lock()
		c.rwCloseErr = rwErr
		c.mu.Unlock()
	})
}

func (c *Conn) enqueueWrite(item writeItem) error {
	select {
	case <-c.closedCh:
		return ErrConnClosed
	case c.writeCh <- item:
		return nil
	default:
		select {
		case <-c.closedCh:
			return ErrConnClosed
		default:
			return ErrWriteQueueFull
		}
	}
}

func (c *Conn) deleteInFlight(key CorrelationKey) {
	c.mu.Lock()
	delete(c.inFlight, key)
	c.mu.Unlock()
}
