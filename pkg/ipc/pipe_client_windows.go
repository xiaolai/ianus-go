//go:build windows

package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/windows"
)

// Client is an owner-SID-verified Windows Named Pipe NDJSON IPC client.
type Client struct {
	pipeName string
	cfg      clientConfig

	callMu sync.Mutex
	mu     sync.Mutex
	conn   *pipeConn
	framer *Framer
	closed bool
	subs   map[*Subscription]struct{}
	nextID atomic.Uint64
}

// Dial connects to an owner-SID Windows Named Pipe IPC server at sockPath.
func Dial(ctx context.Context, sockPath string, opts ...ClientOption) (*Client, error) {
	pipeName, err := normalizePipeName(sockPath)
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
	conn, err := dialNamedPipeOwner(ctx, pipeName, cfg)
	if err != nil {
		return nil, err
	}
	return &Client{
		pipeName: pipeName,
		cfg:      cfg,
		conn:     conn,
		framer:   NewFramer(conn, cfg.maxFrameBytes, cfg.maxJSONDepth),
		subs:     make(map[*Subscription]struct{}),
	}, nil
}

func dialNamedPipeOwner(ctx context.Context, pipeName string, cfg clientConfig) (*pipeConn, error) {
	ptr, err := windows.UTF16PtrFromString(pipeName)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSocketPath, err)
	}
	deadline := time.Now().Add(cfg.dialTimeout)
	if ctxDL, ok := ctx.Deadline(); ok && ctxDL.Before(deadline) {
		deadline = ctxDL
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		h, err := windows.CreateFile(
			ptr,
			windows.GENERIC_READ|windows.GENERIC_WRITE,
			0,
			nil,
			windows.OPEN_EXISTING,
			windows.FILE_FLAG_OVERLAPPED,
			0,
		)
		if err == nil {
			if vErr := verifyPipeOwnerDACL(h); vErr != nil {
				closeWinHandle(h)
				return nil, vErr
			}
			conn, cErr := newPipeConn(h, false)
			if cErr != nil {
				closeWinHandle(h)
				return nil, cErr
			}
			return conn, nil
		}
		if !errors.Is(err, windows.ERROR_PIPE_BUSY) {
			return nil, fmt.Errorf("ipc: dial pipe %s: %w", pipeName, err)
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("ipc: dial pipe %s timed out: %w", pipeName, err)
		}
		ms := max(int64(1), rem.Milliseconds())
		if ms >= math.MaxUint32 {
			ms = math.MaxUint32 - 1
		}
		waitMs := uint32(ms)
		if wErr := waitNamedPipe(ptr, waitMs); wErr != nil {
			if errors.Is(wErr, windows.ERROR_SEM_TIMEOUT) && time.Now().Before(deadline) {
				continue
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errors.Is(wErr, windows.ERROR_SEM_TIMEOUT) {
				return nil, fmt.Errorf("ipc: dial pipe %s timed out: %w", pipeName, wErr)
			}
			return nil, fmt.Errorf("ipc: WaitNamedPipeW %s: %w", pipeName, wErr)
		}
	}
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

// RunTurn executes turn.run.
func (c *Client) RunTurn(ctx context.Context, req RunTurnRequest) (RunTurnResult, error) {
	var out RunTurnResult
	err := c.call(ctx, MethodTurnRun, req, &out)
	return out, err
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *Client) invalidateConn(conn *pipeConn) {
	c.mu.Lock()
	if c.conn == conn {
		c.conn, c.framer = nil, nil
	}
	c.mu.Unlock()
	_ = conn.Close()
}

func (c *Client) failCall(ctx context.Context, conn *pipeConn, method, op string, err error) error {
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
