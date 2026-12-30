//go:build unix

package ipc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"
	"time"
)

// RunTurn executes turn.run against the connected IPC server.
func (c *Client) RunTurn(ctx context.Context, req RunTurnRequest) (RunTurnResult, error) {
	var out RunTurnResult
	err := c.call(ctx, MethodTurnRun, req, &out)
	return out, err
}

func (s *Server) dispatchTurnRun(ctx context.Context, conn *net.UnixConn, req Request) Response {
	runner, ok := s.handler.(TurnRunner)
	if !ok {
		return Response{
			ID:    req.ID,
			Error: toRPCError("method_not_found", fmt.Errorf("%w: %s", ErrMethodNotFound, req.Method)),
		}
	}
	var rReq RunTurnRequest
	if err := unmarshalOptionalParams(req.Params, &rReq); err != nil {
		return Response{ID: req.ID, Error: toRPCError("invalid_params", err)}
	}
	if strings.TrimSpace(rReq.Prompt) == "" {
		return Response{
			ID:    req.ID,
			Error: toRPCError("invalid_params", fmt.Errorf("%w: prompt is required", ErrInvalidParams)),
		}
	}

	turnCtx, turnCancel := context.WithCancel(ctx)
	defer turnCancel()

	stopCh := make(chan struct{})
	done := make(chan struct{})
	go watchConnDisconnect(conn, stopCh, done, turnCancel)
	defer func() {
		close(stopCh)
		_ = conn.SetReadDeadline(time.Now())
		<-done
		_ = conn.SetReadDeadline(time.Time{})
	}()

	res, err := runner.RunTurn(turnCtx, rReq)
	return marshalResult(req.ID, res, err)
}

func watchConnDisconnect(conn *net.UnixConn, stopCh <-chan struct{}, done chan<- struct{}, cancel context.CancelFunc) {
	defer close(done)
	select {
	case <-stopCh:
		return
	default:
	}
	rc, err := conn.SyscallConn()
	if err != nil {
		select {
		case <-stopCh:
		default:
			cancel()
		}
		return
	}
	var disconnected bool
	rcErr := rc.Read(func(fd uintptr) bool {
		select {
		case <-stopCh:
			return true
		default:
		}
		var b [1]byte
		n, _, rErr := syscall.Recvfrom(int(fd), b[:], syscall.MSG_PEEK) //nolint:gosec // G115: fd from SyscallConn fits in int on Unix.
		if errors.Is(rErr, syscall.EAGAIN) || errors.Is(rErr, syscall.EWOULDBLOCK) || errors.Is(rErr, syscall.EINTR) {
			return false
		}
		if rErr == nil && n > 0 {
			// Client pipelined bytes; leave them unread and do not treat as disconnect.
			return true
		}
		disconnected = true
		return true
	})
	select {
	case <-stopCh:
		return
	default:
	}
	if disconnected || (rcErr != nil && !errors.Is(rcErr, os.ErrDeadlineExceeded)) {
		cancel()
	}
}
