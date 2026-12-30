//go:build windows

package ipc

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/windows"
)

// pipeConn wraps an overlapped Win32 Named Pipe handle with thread-safe,
// cancellable Read, Write, SetReadDeadline, SetWriteDeadline, SetDeadline, and
// Close operations.
type pipeConn struct {
	isServer bool

	mu              sync.Mutex
	handle          windows.Handle
	readEvent       windows.Handle
	writeEvent      windows.Handle
	closeEvent      windows.Handle
	readCancelEvent windows.Handle
	closed          bool
	handleClosed    bool
	refs            int

	readMu        sync.Mutex
	writeMu       sync.Mutex
	readDeadline  atomic.Int64
	writeDeadline atomic.Int64
}

func newPipeConn(h windows.Handle, isServer bool) (*pipeConn, error) {
	evs := make([]windows.Handle, 0, 4)
	for len(evs) < 4 {
		ev, err := windows.CreateEvent(nil, 1, 0, nil)
		if err != nil {
			for _, old := range evs {
				closeWinHandle(old)
			}
			return nil, fmt.Errorf("ipc: CreateEvent: %w", err)
		}
		evs = append(evs, ev)
	}
	return &pipeConn{
		isServer:        isServer,
		handle:          h,
		readEvent:       evs[0],
		writeEvent:      evs[1],
		closeEvent:      evs[2],
		readCancelEvent: evs[3],
		refs:            1,
	}, nil
}

func (c *pipeConn) acquireHandle() (windows.Handle, bool) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return windows.InvalidHandle, false
	}
	c.refs++
	h := c.handle
	c.mu.Unlock()
	return h, true
}

func (c *pipeConn) releaseHandle() {
	c.mu.Lock()
	c.refs--
	shouldClose := c.closed && c.refs == 0 && !c.handleClosed
	var h, re, we, ce, rce windows.Handle
	if shouldClose {
		c.handleClosed = true
		h = c.handle
		re = c.readEvent
		we = c.writeEvent
		ce = c.closeEvent
		rce = c.readCancelEvent
		c.handle = windows.InvalidHandle
	}
	c.mu.Unlock()
	if shouldClose {
		if c.isServer && h != windows.InvalidHandle {
			_ = windows.DisconnectNamedPipe(h)
		}
		closeWinHandle(h)
		closeWinHandle(re)
		closeWinHandle(we)
		closeWinHandle(ce)
		closeWinHandle(rce)
	}
}

func (c *pipeConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *pipeConn) SetReadDeadline(t time.Time) error {
	var ns int64
	if !t.IsZero() {
		ns = t.UnixNano()
	}
	c.readDeadline.Store(ns)
	if _, ok := c.acquireHandle(); !ok {
		return net.ErrClosed
	}
	_ = windows.SetEvent(c.readCancelEvent)
	c.releaseHandle()
	return nil
}

func (c *pipeConn) SetWriteDeadline(t time.Time) error {
	var ns int64
	if !t.IsZero() {
		ns = t.UnixNano()
	}
	c.writeDeadline.Store(ns)
	return nil
}

func (c *pipeConn) SetDeadline(t time.Time) error {
	if err := c.SetWriteDeadline(t); err != nil {
		return err
	}
	return c.SetReadDeadline(t)
}

func (c *pipeConn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	h := c.handle
	ce := c.closeEvent
	c.mu.Unlock()

	if ce != 0 && ce != windows.InvalidHandle {
		_ = windows.SetEvent(ce)
	}
	if h != 0 && h != windows.InvalidHandle {
		_ = windows.CancelIoEx(h, nil)
	}
	c.releaseHandle()
	return nil
}

func (c *pipeConn) peekDisconnect() error {
	h, ok := c.acquireHandle()
	if !ok {
		return net.ErrClosed
	}
	defer c.releaseHandle()
	return peekNamedPipe(h)
}

func (c *pipeConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	if len(p) == 0 {
		return 0, nil
	}
	h, ok := c.acquireHandle()
	if !ok {
		return 0, net.ErrClosed
	}
	defer c.releaseHandle()

	if deadlineExpired(c.readDeadline.Load()) {
		return 0, os.ErrDeadlineExceeded
	}
	_ = windows.ResetEvent(c.readEvent)
	var (
		done uint32
		ov   = windows.Overlapped{HEvent: c.readEvent}
	)
	err := windows.ReadFile(h, p, &done, &ov)
	if err == nil {
		if done == 0 {
			return 0, io.EOF
		}
		return int(done), nil
	}
	if !errors.Is(err, windows.ERROR_IO_PENDING) {
		return 0, mapPipeReadErr(err, c.isClosed())
	}

	waitHandles := []windows.Handle{c.readEvent, c.closeEvent, c.readCancelEvent}
	for {
		_ = windows.ResetEvent(c.readCancelEvent)
		dl := c.readDeadline.Load()
		if deadlineExpired(dl) {
			return c.abortOverlappedRead(h, &ov, os.ErrDeadlineExceeded)
		}
		ev, wErr := windows.WaitForMultipleObjects(waitHandles, false, deadlineTimeoutMs(dl))
		switch ev {
		case windows.WAIT_OBJECT_0:
			gErr := windows.GetOverlappedResult(h, &ov, &done, true)
			if gErr != nil {
				return 0, mapPipeReadErr(gErr, c.isClosed())
			}
			if done == 0 {
				return 0, io.EOF
			}
			return int(done), nil
		case windows.WAIT_OBJECT_0 + 1:
			return c.abortOverlappedRead(h, &ov, net.ErrClosed)
		case windows.WAIT_OBJECT_0 + 2:
			continue
		case uint32(windows.WAIT_TIMEOUT):
			return c.abortOverlappedRead(h, &ov, os.ErrDeadlineExceeded)
		default:
			if wErr == nil {
				wErr = fmt.Errorf("ipc: WaitForMultipleObjects returned %d", ev)
			}
			return c.abortOverlappedRead(h, &ov, wErr)
		}
	}
}

func (c *pipeConn) abortOverlappedRead(h windows.Handle, ov *windows.Overlapped, fallback error) (int, error) {
	_ = windows.CancelIoEx(h, ov)
	var done uint32
	gErr := windows.GetOverlappedResult(h, ov, &done, true)
	if gErr == nil {
		if done == 0 {
			return 0, io.EOF
		}
		return int(done), nil
	}
	if errors.Is(gErr, windows.ERROR_OPERATION_ABORTED) {
		if c.isClosed() {
			return 0, net.ErrClosed
		}
		return 0, fallback
	}
	return 0, mapPipeReadErr(gErr, c.isClosed())
}

func (c *pipeConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	h, ok := c.acquireHandle()
	if !ok {
		return 0, net.ErrClosed
	}
	defer c.releaseHandle()

	total := 0
	waitHandles := []windows.Handle{c.writeEvent, c.closeEvent}
	for len(p) > 0 {
		dl := c.writeDeadline.Load()
		if deadlineExpired(dl) {
			return total, os.ErrDeadlineExceeded
		}
		_ = windows.ResetEvent(c.writeEvent)
		var (
			done uint32
			ov   = windows.Overlapped{HEvent: c.writeEvent}
		)
		err := windows.WriteFile(h, p, &done, &ov)
		if err == nil {
			if done == 0 {
				return total, io.ErrShortWrite
			}
			total += int(done)
			p = p[done:]
			continue
		}
		if !errors.Is(err, windows.ERROR_IO_PENDING) {
			return total, mapPipeWriteErr(err, c.isClosed())
		}

		ev, wErr := windows.WaitForMultipleObjects(waitHandles, false, deadlineTimeoutMs(dl))
		switch ev {
		case windows.WAIT_OBJECT_0:
			gErr := windows.GetOverlappedResult(h, &ov, &done, true)
			if gErr != nil {
				return total, mapPipeWriteErr(gErr, c.isClosed())
			}
			if done == 0 {
				return total, io.ErrShortWrite
			}
			total += int(done)
			p = p[done:]
		case windows.WAIT_OBJECT_0 + 1:
			n, aErr := c.abortOverlappedWrite(h, &ov, net.ErrClosed)
			return total + n, aErr
		case uint32(windows.WAIT_TIMEOUT):
			n, aErr := c.abortOverlappedWrite(h, &ov, os.ErrDeadlineExceeded)
			return total + n, aErr
		default:
			if wErr == nil {
				wErr = fmt.Errorf("ipc: WaitForMultipleObjects returned %d", ev)
			}
			n, aErr := c.abortOverlappedWrite(h, &ov, wErr)
			return total + n, aErr
		}
	}
	return total, nil
}

func (c *pipeConn) abortOverlappedWrite(h windows.Handle, ov *windows.Overlapped, fallback error) (int, error) {
	_ = windows.CancelIoEx(h, ov)
	var done uint32
	gErr := windows.GetOverlappedResult(h, ov, &done, true)
	if gErr == nil {
		return int(done), fallback
	}
	if errors.Is(gErr, windows.ERROR_OPERATION_ABORTED) {
		if c.isClosed() {
			return 0, net.ErrClosed
		}
		return 0, fallback
	}
	return 0, mapPipeWriteErr(gErr, c.isClosed())
}

func deadlineExpired(dlNano int64) bool {
	return dlNano != 0 && !time.Now().Before(time.Unix(0, dlNano))
}

func deadlineTimeoutMs(dlNano int64) uint32 {
	if dlNano == 0 {
		return windows.INFINITE
	}
	rem := time.Until(time.Unix(0, dlNano))
	if rem <= 0 {
		return 0
	}
	ms := rem.Milliseconds()
	if rem%time.Millisecond != 0 {
		ms++
	}
	if ms >= math.MaxUint32 {
		return math.MaxUint32 - 1
	}
	return uint32(ms) //nolint:gosec // G115: ms is bounded to [0, math.MaxUint32-1] above.
}

func mapPipeReadErr(err error, closed bool) error {
	if closed || errors.Is(err, windows.ERROR_OPERATION_ABORTED) || errors.Is(err, windows.ERROR_INVALID_HANDLE) {
		if closed {
			return net.ErrClosed
		}
		return os.ErrDeadlineExceeded
	}
	if errors.Is(err, windows.ERROR_BROKEN_PIPE) ||
		errors.Is(err, windows.ERROR_PIPE_NOT_CONNECTED) ||
		errors.Is(err, windows.ERROR_NO_DATA) {
		return io.EOF
	}
	return err
}

func mapPipeWriteErr(err error, closed bool) error {
	if closed || errors.Is(err, windows.ERROR_INVALID_HANDLE) {
		return net.ErrClosed
	}
	if errors.Is(err, windows.ERROR_OPERATION_ABORTED) {
		return os.ErrDeadlineExceeded
	}
	if errors.Is(err, windows.ERROR_BROKEN_PIPE) ||
		errors.Is(err, windows.ERROR_PIPE_NOT_CONNECTED) ||
		errors.Is(err, windows.ERROR_NO_DATA) {
		return io.ErrClosedPipe
	}
	return err
}
