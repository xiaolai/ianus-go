//go:build windows

package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"
)

const (
	winTurnDisconnectPoll = 25 * time.Millisecond
	winSubDrainTimeout    = 2 * time.Second
)

func (s *Server) serveConn(ctx context.Context, conn *pipeConn) {
	defer s.wg.Done()
	defer s.untrackConn(conn)

	framer := NewFramer(conn, s.cfg.MaxFrameBytes, s.cfg.MaxJSONDepth)
	var writeMu sync.Mutex
	send := func(resp Response) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return writeNDJSONFrame(conn, resp)
	}

	for {
		raw, err := framer.ReadFrame()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return
			}
			_ = send(Response{Error: toRPCError("invalid_frame", err)})
			return
		}
		var req Request
		if err := json.Unmarshal(raw, &req); err != nil {
			_ = send(Response{Error: toRPCError("invalid_json", ErrInvalidJSON)})
			return
		}
		if req.Method == MethodEventsSubscribe {
			s.handleSubscribe(ctx, conn, &writeMu, req)
			return
		}
		resp := s.dispatchUnary(ctx, conn, req)
		if err := send(resp); err != nil {
			return
		}
	}
}

func (s *Server) dispatchUnary(ctx context.Context, conn *pipeConn, req Request) Response {
	switch req.Method {
	case MethodPing:
		res, err := s.handler.Ping(ctx)
		return marshalResult(req.ID, res, err)
	case MethodPS:
		res, err := s.handler.ListServers(ctx)
		return marshalResult(req.ID, res, err)
	case MethodProbe:
		var pReq ProbeRequest
		if err := unmarshalOptionalParams(req.Params, &pReq); err != nil {
			return Response{ID: req.ID, Error: toRPCError("invalid_params", err)}
		}
		res, err := s.handler.ProbeAccount(ctx, pReq)
		return marshalResult(req.ID, res, err)
	case MethodTurnRun:
		return s.dispatchTurnRun(ctx, conn, req)
	case MethodTurnCancel:
		var cReq CancelTurnRequest
		if err := unmarshalOptionalParams(req.Params, &cReq); err != nil {
			return Response{ID: req.ID, Error: toRPCError("invalid_params", err)}
		}
		if strings.TrimSpace(cReq.TurnID) == "" {
			return Response{ID: req.ID, Error: toRPCError("invalid_params", fmt.Errorf("%w: turn_id is required", ErrInvalidParams))}
		}
		res, err := s.handler.CancelTurn(ctx, cReq)
		return marshalResult(req.ID, res, err)
	default:
		return Response{ID: req.ID, Error: toRPCError("method_not_found", fmt.Errorf("%w: %s", ErrMethodNotFound, req.Method))}
	}
}

func (s *Server) dispatchTurnRun(ctx context.Context, conn *pipeConn, req Request) Response {
	runner, ok := s.handler.(TurnRunner)
	if !ok {
		return Response{ID: req.ID, Error: toRPCError("method_not_found", fmt.Errorf("%w: %s", ErrMethodNotFound, req.Method))}
	}
	var rReq RunTurnRequest
	if err := unmarshalOptionalParams(req.Params, &rReq); err != nil {
		return Response{ID: req.ID, Error: toRPCError("invalid_params", err)}
	}
	if strings.TrimSpace(rReq.Prompt) == "" {
		return Response{ID: req.ID, Error: toRPCError("invalid_params", fmt.Errorf("%w: prompt is required", ErrInvalidParams))}
	}

	turnCtx, turnCancel := context.WithCancel(ctx)
	defer turnCancel()

	stopCh := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(winTurnDisconnectPoll)
		defer ticker.Stop()
		for {
			if err := conn.peekDisconnect(); err != nil {
				turnCancel()
				return
			}
			select {
			case <-stopCh:
				return
			case <-ticker.C:
			}
		}
	}()
	defer func() {
		close(stopCh)
		<-done
	}()

	res, err := runner.RunTurn(turnCtx, rReq)
	return marshalResult(req.ID, res, err)
}

func (s *Server) handleSubscribe(ctx context.Context, conn *pipeConn, writeMu *sync.Mutex, req Request) {
	var sReq SubscribeRequest
	if err := unmarshalOptionalParams(req.Params, &sReq); err != nil {
		writeMu.Lock()
		_ = writeNDJSONFrame(conn, Response{ID: req.ID, Error: toRPCError("invalid_params", err)})
		writeMu.Unlock()
		return
	}

	subCtx, subCancel := context.WithCancel(ctx)
	defer subCancel()

	eventsCh, err := s.handler.Subscribe(subCtx, sReq)
	if err != nil {
		writeMu.Lock()
		_ = writeNDJSONFrame(conn, Response{ID: req.ID, Error: toRPCError("subscribe_failed", err)})
		writeMu.Unlock()
		return
	}

	outbox := newSubOutbox(s.cfg.SubscribeBuffer)
	var subWG sync.WaitGroup

	subWG.Add(1)
	go func() {
		defer subWG.Done()
		defer outbox.markFinished()
		for {
			select {
			case <-subCtx.Done():
				return
			case ev, ok := <-eventsCh:
				if !ok {
					return
				}
				if !outbox.push(ev) {
					return
				}
			}
		}
	}()

	subWG.Add(1)
	readDone := make(chan struct{})
	go func() {
		defer subWG.Done()
		defer close(readDone)
		var buf [1]byte
		for {
			if _, rErr := conn.Read(buf[:]); rErr != nil {
				subCancel()
				outbox.close()
				return
			}
		}
	}()

	finishedCleanly := false
	for {
		ev, lag, done, ok := outbox.pop()
		if ok {
			var frame Response
			if lag != nil {
				frame = Response{ID: req.ID, Lagged: lag}
			} else {
				frame = Response{ID: req.ID, Event: ev}
			}
			writeMu.Lock()
			wErr := writeNDJSONFrame(conn, frame)
			writeMu.Unlock()
			if wErr != nil {
				subCancel()
				outbox.close()
				break
			}
			continue
		}
		if done {
			writeMu.Lock()
			wErr := writeNDJSONFrame(conn, Response{ID: req.ID, Done: true})
			writeMu.Unlock()
			finishedCleanly = wErr == nil
			break
		}
		select {
		case <-subCtx.Done():
			outbox.close()
			_ = conn.Close()
			subWG.Wait()
			return
		case <-outbox.notify:
		}
	}

	subCancel()
	outbox.close()
	if finishedCleanly {
		conn.drainBeforeClose(ctx, readDone, winSubDrainTimeout)
	}
	_ = conn.Close()
	subWG.Wait()
}

// drainBeforeClose waits up to timeout (or until ctx cancels) for the peer to
// finish reading buffered bytes and close the pipe before DisconnectNamedPipe
// discards unread kernel buffer contents.
func (c *pipeConn) drainBeforeClose(ctx context.Context, readDone <-chan struct{}, timeout time.Duration) {
	if timeout <= 0 || ctx.Err() != nil || c.isClosed() {
		return
	}
	stopAfter := context.AfterFunc(ctx, func() {
		_ = c.Close()
	})
	defer stopAfter()
	if err := c.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return
	}
	select {
	case <-readDone:
	case <-ctx.Done():
	}
}
