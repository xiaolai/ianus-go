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
	"strings"
	"sync"
)

// Server is an owner-only AF_UNIX NDJSON IPC server.
type Server struct {
	cfg        ServerConfig
	absPath    string
	handler    Handler
	verifyPeer func(*net.UnixConn) error
	acceptConn func(*net.UnixListener) (*net.UnixConn, error)

	mu        sync.Mutex
	listener  *net.UnixListener
	closed    bool
	closeDone chan struct{}
	conns     map[*net.UnixConn]struct{}
	wg        sync.WaitGroup
}

// NewServer constructs an owner-only AF_UNIX IPC Server without binding yet.
func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.Handler == nil {
		return nil, fmt.Errorf("%w: handler is required", ErrInvalidParams)
	}
	absPath, err := validateSocketPath(cfg.SocketPath)
	if err != nil {
		return nil, err
	}
	if cfg.MaxFrameBytes <= 0 {
		cfg.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if cfg.MaxJSONDepth <= 0 {
		cfg.MaxJSONDepth = DefaultMaxJSONDepth
	}
	if cfg.SubscribeBuffer <= 0 {
		cfg.SubscribeBuffer = DefaultSubscribeBuffer
	}
	return &Server{
		cfg:        cfg,
		absPath:    absPath,
		handler:    cfg.Handler,
		verifyPeer: verifyPeerConn,
		closeDone:  make(chan struct{}),
		conns:      make(map[*net.UnixConn]struct{}),
	}, nil
}

// Addr returns the canonical AF_UNIX socket path.
func (s *Server) Addr() string { return s.absPath }

// Listen prepares the 0o700 socket directory, rejects symlinks/non-sockets/live
// sockets, removes stale dead sockets, binds AF_UNIX, and chmods the socket 0o600.
func (s *Server) Listen(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listenLocked(ctx)
}

func (s *Server) listenLocked(ctx context.Context) error {
	if s.closed {
		return ErrServerClosed
	}
	if s.listener != nil {
		return nil
	}
	if err := prepareSocketEndpoint(ctx, s.absPath); err != nil {
		return err
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: s.absPath, Net: "unix"})
	if err != nil {
		return fmt.Errorf("ipc: listen unix %s: %w", s.absPath, err)
	}
	ln.SetUnlinkOnClose(true)
	if err := os.Chmod(s.absPath, 0o600); err != nil {
		_ = ln.Close()
		return fmt.Errorf("ipc: chmod socket %s: %w", s.absPath, err)
	}
	s.listener = ln
	return nil
}

// ListenAndServe binds the socket (if not already bound) and serves requests
// until ctx is canceled or Close is called.
func (s *Server) ListenAndServe(ctx context.Context) error {
	if err := s.Listen(ctx); err != nil {
		return err
	}
	return s.Serve(ctx)
}

// Serve accepts connections on the bound AF_UNIX listener until ctx cancels or
// Close is called.
func (s *Server) Serve(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if s.listener == nil {
		if err := s.listenLocked(ctx); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	ln := s.listener
	s.mu.Unlock()

	serveCtx, serveCancel := context.WithCancel(ctx)
	defer func() {
		serveCancel()
		s.closeActiveConns()
		s.wg.Wait()
	}()

	stopAfter := context.AfterFunc(ctx, func() {
		_ = s.Close()
	})
	defer stopAfter()

	for {
		var (
			conn *net.UnixConn
			err  error
		)
		if s.acceptConn != nil {
			conn, err = s.acceptConn(ln)
		} else {
			conn, err = ln.AcceptUnix()
		}
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("ipc: accept unix: %w", err)
		}

		// Verify peer UID immediately before reading any payload.
		if err := s.verifyPeer(conn); err != nil {
			_ = conn.Close()
			continue
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()

		go s.serveConn(serveCtx, conn)
	}
}

func (s *Server) closeActiveConns() {
	s.mu.Lock()
	conns := make([]*net.UnixConn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// Close stops accepting connections, closes active connections, removes the
// owned socket file, and waits for connection goroutines to exit.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		<-s.closeDone
		return nil
	}
	s.closed = true
	ln := s.listener
	s.listener = nil
	conns := make([]*net.UnixConn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	defer close(s.closeDone)

	var closeErr error
	if ln != nil {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			closeErr = err
		}
	}
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
	return closeErr
}

func (s *Server) untrackConn(conn *net.UnixConn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
	_ = conn.Close()
}

func (s *Server) serveConn(ctx context.Context, conn *net.UnixConn) {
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

func (s *Server) dispatchUnary(ctx context.Context, conn *net.UnixConn, req Request) Response {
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

func (s *Server) handleSubscribe(ctx context.Context, conn *net.UnixConn, writeMu *sync.Mutex, req Request) {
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

	// Producer pump: drains eventsCh non-blockingly so slow clients never stall producers.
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

	// Client disconnect watcher: cancels subscription promptly if client closes socket.
	subWG.Add(1)
	go func() {
		defer subWG.Done()
		var buf [1]byte
		for {
			_, rErr := conn.Read(buf[:])
			if rErr != nil {
				subCancel()
				outbox.close()
				return
			}
		}
	}()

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
			_ = writeNDJSONFrame(conn, Response{ID: req.ID, Done: true})
			writeMu.Unlock()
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
	_ = conn.Close()
	subWG.Wait()
}
