//go:build unix

package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Client is an owner-verified AF_UNIX NDJSON IPC client.
type Client struct {
	absPath string
	cfg     clientConfig

	callMu sync.Mutex
	mu     sync.Mutex
	conn   *net.UnixConn
	framer *Framer
	closed bool
	subs   map[*Subscription]struct{}
	nextID atomic.Uint64
}

// Subscription streams Event and LagNotice items from events.subscribe.
type Subscription struct {
	client *Client
	conn   *net.UnixConn
	ch     chan StreamMessage
	stopCh chan struct{}

	mu     sync.Mutex
	closed bool
	err    error
	done   chan struct{}
}

// Dial connects to an owner-only AF_UNIX IPC server at sockPath.
func Dial(ctx context.Context, sockPath string, opts ...ClientOption) (*Client, error) {
	absPath, err := validateSocketPath(sockPath)
	if err != nil {
		return nil, err
	}
	cfg := clientConfig{
		maxFrameBytes: DefaultMaxFrameBytes,
		maxJSONDepth:  DefaultMaxJSONDepth,
		dialTimeout:   DefaultDialTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	conn, err := dialUnixOwner(ctx, absPath, cfg)
	if err != nil {
		return nil, err
	}
	return &Client{
		absPath: absPath,
		cfg:     cfg,
		conn:    conn,
		framer:  NewFramer(conn, cfg.maxFrameBytes, cfg.maxJSONDepth),
		subs:    make(map[*Subscription]struct{}),
	}, nil
}

func dialUnixOwner(ctx context.Context, absPath string, cfg clientConfig) (*net.UnixConn, error) {
	dir := filepath.Dir(absPath)
	if dirInfo, err := os.Lstat(dir); err == nil {
		if dirInfo.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%w: symlink parent directory %s (use a non-symlink path such as under $HOME/.codices/run/ or /private/tmp/...)", ErrSymlinkSocket, dir)
		}
	}
	info, err := os.Lstat(absPath)
	if err != nil {
		return nil, fmt.Errorf("ipc: stat socket %s: %w", absPath, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %s (use a non-symlink path such as under $HOME/.codices/run/ or /private/tmp/...)", ErrSymlinkSocket, absPath)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNotSocket, absPath)
	}

	rawConn, err := (&net.Dialer{Timeout: cfg.dialTimeout}).DialContext(ctx, "unix", absPath)
	if err != nil {
		return nil, fmt.Errorf("ipc: dial unix %s: %w", absPath, err)
	}
	unixConn, ok := rawConn.(*net.UnixConn)
	if !ok {
		_ = rawConn.Close()
		return nil, fmt.Errorf("ipc: unexpected connection type %T", rawConn)
	}
	if err := verifyPeerConn(unixConn); err != nil {
		_ = unixConn.Close()
		return nil, err
	}
	return unixConn, nil
}

// Ping executes runtime.ping.
func (c *Client) Ping(ctx context.Context) (PingResult, error) {
	var out PingResult
	err := c.call(ctx, MethodPing, nil, &out)
	return out, err
}

// PS executes runtime.ps.
func (c *Client) PS(ctx context.Context) (PSResult, error) {
	var out PSResult
	err := c.call(ctx, MethodPS, nil, &out)
	return out, err
}

// Probe executes runtime.probe.
func (c *Client) Probe(ctx context.Context, req ProbeRequest) (ProbeResult, error) {
	var out ProbeResult
	err := c.call(ctx, MethodProbe, req, &out)
	return out, err
}

// CancelTurn executes turn.cancel.
func (c *Client) CancelTurn(ctx context.Context, turnID string) (CancelTurnResult, error) {
	var out CancelTurnResult
	err := c.call(ctx, MethodTurnCancel, CancelTurnRequest{TurnID: turnID}, &out)
	return out, err
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *Client) invalidateConn(conn *net.UnixConn) {
	c.mu.Lock()
	if c.conn == conn {
		c.conn, c.framer = nil, nil
	}
	c.mu.Unlock()
	_ = conn.Close()
}

func (c *Client) failCall(ctx context.Context, conn *net.UnixConn, method, op string, err error) error {
	c.invalidateConn(conn)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if _, ok := ctx.Deadline(); ok && errors.Is(err, os.ErrDeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if c.isClosed() {
		return ErrClientClosed
	}
	return fmt.Errorf("ipc: %s %s: %w", op, method, err)
}

func (c *Client) call(ctx context.Context, method string, params any, dst any) error {
	c.callMu.Lock()
	defer c.callMu.Unlock()

	c.mu.Lock()
	closed, conn, framer := c.closed, c.conn, c.framer
	c.mu.Unlock()

	if closed || conn == nil || framer == nil {
		return ErrClientClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var rawParams json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return fmt.Errorf("ipc: marshal %s params: %w", method, err)
		}
		rawParams = b
	}
	id := strconv.FormatUint(c.nextID.Add(1), 10)
	req := Request{ID: id, Method: method, Params: rawParams}

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
		defer func() { _ = conn.SetDeadline(time.Time{}) }()
	}
	stopAfter := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopAfter()

	if err := writeNDJSONFrame(conn, req); err != nil {
		return c.failCall(ctx, conn, method, "write", err)
	}
	rawResp, err := framer.ReadFrame()
	if err != nil {
		return c.failCall(ctx, conn, method, "read", err)
	}
	var resp Response
	if err := json.Unmarshal(rawResp, &resp); err != nil {
		c.invalidateConn(conn)
		return fmt.Errorf("%w: %w", ErrInvalidJSON, err)
	}
	if resp.ID != id {
		c.invalidateConn(conn)
		return fmt.Errorf("%w: got %q want %q", ErrResponseIDMismatch, resp.ID, id)
	}
	if resp.Error != nil {
		return resp.Error
	}
	if dst != nil && len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, dst); err != nil {
			return fmt.Errorf("ipc: decode %s result: %w", method, err)
		}
	}
	return nil
}

// Subscribe opens a dedicated AF_UNIX streaming subscription for events.subscribe.
func (c *Client) Subscribe(ctx context.Context, req SubscribeRequest) (*Subscription, error) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, ErrClientClosed
	}

	conn, err := dialUnixOwner(ctx, c.absPath, c.cfg)
	if err != nil {
		return nil, err
	}
	rawParams, err := json.Marshal(req)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("ipc: marshal subscribe params: %w", err)
	}
	id := strconv.FormatUint(c.nextID.Add(1), 10)
	if err := writeNDJSONFrame(conn, Request{
		ID:     id,
		Method: MethodEventsSubscribe,
		Params: rawParams,
	}); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("ipc: write subscribe request: %w", err)
	}

	sub := &Subscription{
		client: c,
		conn:   conn,
		ch:     make(chan StreamMessage, DefaultSubscribeBuffer),
		stopCh: make(chan struct{}),
		done:   make(chan struct{}),
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = conn.Close()
		return nil, ErrClientClosed
	}
	c.subs[sub] = struct{}{}
	c.mu.Unlock()

	go sub.readLoop(ctx, NewFramer(conn, c.cfg.maxFrameBytes, c.cfg.maxJSONDepth))
	return sub, nil
}

// Close closes the client connection and all active subscriptions.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	conn := c.conn
	subs := make([]*Subscription, 0, len(c.subs))
	for s := range c.subs {
		subs = append(subs, s)
	}
	c.mu.Unlock()

	var closeErr error
	if conn != nil {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			closeErr = err
		}
	}
	for _, s := range subs {
		_ = s.Close()
	}
	return closeErr
}

func (s *Subscription) readLoop(ctx context.Context, framer *Framer) {
	defer close(s.done)
	defer close(s.ch)
	defer s.removeFromClient()
	defer func() { _ = s.conn.Close() }()

	stopAfter := context.AfterFunc(ctx, func() {
		_ = s.conn.Close()
	})
	defer stopAfter()

	for {
		raw, err := framer.ReadFrame()
		if err != nil {
			s.mu.Lock()
			manuallyClosed := s.closed
			if !manuallyClosed && !errors.Is(err, io.EOF) {
				if ctx.Err() != nil {
					s.err = ctx.Err()
				} else {
					s.err = err
				}
			}
			s.mu.Unlock()
			return
		}
		var resp Response
		if err := json.Unmarshal(raw, &resp); err != nil {
			s.setErr(fmt.Errorf("%w: %w", ErrInvalidJSON, err))
			return
		}
		if resp.Error != nil {
			s.setErr(resp.Error)
			return
		}
		if resp.Done {
			return
		}
		msg := StreamMessage{Event: resp.Event, Lagged: resp.Lagged}
		if msg.Event == nil && msg.Lagged == nil {
			continue
		}
		select {
		case s.ch <- msg:
		case <-s.stopCh:
			return
		case <-ctx.Done():
			s.setErr(ctx.Err())
			return
		}
	}
}

func (s *Subscription) setErr(err error) {
	s.mu.Lock()
	if s.err == nil && !s.closed {
		s.err = err
	}
	s.mu.Unlock()
}

func (s *Subscription) removeFromClient() {
	if s.client == nil {
		return
	}
	s.client.mu.Lock()
	delete(s.client.subs, s)
	s.client.mu.Unlock()
}

// Messages returns the channel delivering Event and LagNotice frames until the
// subscription ends or closes.
func (s *Subscription) Messages() <-chan StreamMessage { return s.ch }

// Err returns the terminal stream error, if any, after Messages() closes.
func (s *Subscription) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close terminates the subscription and waits for its reader goroutine to exit.
func (s *Subscription) Close() error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.stopCh)
		_ = s.conn.Close()
	}
	s.mu.Unlock()
	<-s.done
	return nil
}
