//go:build windows

package ipc

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"golang.org/x/sys/windows"
)

// Server is an owner-SID Windows Named Pipe NDJSON IPC server.
type Server struct {
	cfg      ServerConfig
	pipeName string
	handler  Handler
	acceptFn func(windows.Handle, windows.Handle, windows.Handle) (bool, error)

	mu         sync.Mutex
	listening  bool
	serving    bool
	closed     bool
	firstPipe  windows.Handle
	stopEvent  windows.Handle
	acceptDone chan struct{}
	closeDone  chan struct{}
	conns      map[*pipeConn]struct{}
	wg         sync.WaitGroup
}

// NewServer constructs an owner-SID Windows Named Pipe IPC Server without binding yet.
func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.Handler == nil {
		return nil, fmt.Errorf("%w: handler is required", ErrInvalidParams)
	}
	pipeName, err := normalizePipeName(cfg.SocketPath)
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
		cfg:       cfg,
		pipeName:  pipeName,
		handler:   cfg.Handler,
		firstPipe: windows.InvalidHandle,
		closeDone: make(chan struct{}),
		conns:     make(map[*pipeConn]struct{}),
	}, nil
}

// Addr returns the canonical Windows Named Pipe path.
func (s *Server) Addr() string { return s.pipeName }

// Listen creates the first-instance owner-SID Named Pipe and stop event.
func (s *Server) Listen(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listenLocked()
}

func (s *Server) listenLocked() error {
	if s.closed {
		return ErrServerClosed
	}
	if s.listening {
		return nil
	}
	stopEv, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		return fmt.Errorf("ipc: CreateEvent stop: %w", err)
	}
	first, err := createOwnerNamedPipe(s.pipeName, true)
	if err != nil {
		closeWinHandle(stopEv)
		return err
	}
	s.stopEvent = stopEv
	s.firstPipe = first
	s.listening = true
	return nil
}

// ListenAndServe binds the Named Pipe and serves requests until ctx cancels or Close is called.
func (s *Server) ListenAndServe(ctx context.Context) error {
	if err := s.Listen(ctx); err != nil {
		return err
	}
	return s.Serve(ctx)
}

// Serve accepts connections on the owner-SID Named Pipe until ctx cancels or Close is called.
func (s *Server) Serve(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if !s.listening {
		if err := s.listenLocked(); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	s.serving = true
	acceptDone := make(chan struct{})
	s.acceptDone = acceptDone
	stopEv := s.stopEvent
	pipe := s.firstPipe
	s.firstPipe = windows.InvalidHandle
	s.mu.Unlock()

	serveCtx, serveCancel := context.WithCancel(ctx)
	defer func() {
		serveCancel()
		s.closeActiveConns()
		s.wg.Wait()
		s.mu.Lock()
		s.serving = false
		if s.closed && s.stopEvent != 0 {
			closeWinHandle(s.stopEvent)
			s.stopEvent = 0
		}
		s.mu.Unlock()
		close(acceptDone)
	}()

	stopAfter := context.AfterFunc(ctx, func() {
		_ = s.Close()
	})
	defer stopAfter()

	connEv, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		closeWinHandle(pipe)
		return fmt.Errorf("ipc: CreateEvent connect: %w", err)
	}
	defer closeWinHandle(connEv)

	for {
		var (
			connected bool
			err       error
		)
		if s.acceptFn != nil {
			connected, err = s.acceptFn(pipe, connEv, stopEv)
		} else {
			connected, err = s.acceptOne(pipe, connEv, stopEv)
		}
		if !connected {
			if isTransientAcceptErr(err) && !s.isClosed() && ctx.Err() == nil {
				// Create the replacement instance before closing the dead one so
				// the pipe name stays continuously owned without a gap.
				nextPipe, nextErr := createOwnerNamedPipe(s.pipeName, false)
				closeWinHandle(pipe)
				if nextErr != nil {
					if s.isClosed() || ctx.Err() != nil {
						return nil
					}
					return nextErr
				}
				pipe = nextPipe
				continue
			}
			closeWinHandle(pipe)
			if err != nil && !s.isClosed() && ctx.Err() == nil {
				return err
			}
			return nil
		}
		if s.isClosed() || ctx.Err() != nil {
			_ = windows.DisconnectNamedPipe(pipe)
			closeWinHandle(pipe)
			return nil
		}

		// Create the next listening instance before spawning serveConn so rapid
		// sibling connects (such as Subscribe) never hit ERROR_FILE_NOT_FOUND.
		nextPipe, nextErr := createOwnerNamedPipe(s.pipeName, false)
		conn, cErr := newPipeConn(pipe, true)
		if cErr != nil {
			_ = windows.DisconnectNamedPipe(pipe)
			closeWinHandle(pipe)
			closeWinHandle(nextPipe)
			return cErr
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			closeWinHandle(nextPipe)
			return nil
		}
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()

		go s.serveConn(serveCtx, conn)

		if nextErr != nil {
			if s.isClosed() || ctx.Err() != nil {
				return nil
			}
			return nextErr
		}
		pipe = nextPipe
	}
}

func (s *Server) closeActiveConns() {
	s.mu.Lock()
	conns := make([]*pipeConn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (s *Server) acceptOne(pipe, connEv, stopEv windows.Handle) (bool, error) {
	_ = windows.ResetEvent(connEv)
	ov := windows.Overlapped{HEvent: connEv}
	err := windows.ConnectNamedPipe(pipe, &ov)
	if err == nil || errors.Is(err, windows.ERROR_PIPE_CONNECTED) {
		return true, nil
	}
	if !errors.Is(err, windows.ERROR_IO_PENDING) {
		if isTransientAcceptErr(err) {
			return false, err
		}
		return false, fmt.Errorf("ipc: ConnectNamedPipe: %w", err)
	}

	ev, wErr := windows.WaitForMultipleObjects([]windows.Handle{connEv, stopEv}, false, windows.INFINITE)
	switch ev {
	case windows.WAIT_OBJECT_0:
		var dummy uint32
		gErr := windows.GetOverlappedResult(pipe, &ov, &dummy, true)
		if gErr == nil || errors.Is(gErr, windows.ERROR_PIPE_CONNECTED) {
			return true, nil
		}
		if errors.Is(gErr, windows.ERROR_OPERATION_ABORTED) {
			return false, nil
		}
		if isTransientAcceptErr(gErr) {
			return false, gErr
		}
		return false, fmt.Errorf("ipc: ConnectNamedPipe result: %w", gErr)
	case windows.WAIT_OBJECT_0 + 1:
		_ = windows.CancelIoEx(pipe, &ov)
		var dummy uint32
		_ = windows.GetOverlappedResult(pipe, &ov, &dummy, true)
		return false, nil
	default:
		_ = windows.CancelIoEx(pipe, &ov)
		var dummy uint32
		_ = windows.GetOverlappedResult(pipe, &ov, &dummy, true)
		if wErr == nil {
			wErr = fmt.Errorf("ipc: WaitForMultipleObjects accept returned %d", ev)
		}
		return false, wErr
	}
}

func isTransientAcceptErr(err error) bool {
	return errors.Is(err, windows.ERROR_NO_DATA) || errors.Is(err, windows.ERROR_PIPE_NOT_CONNECTED)
}

func (s *Server) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// Close unblocks Serve, closes all active pipe connections, waits for active
// handlers to finish, and releases all Win32 handles.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		<-s.closeDone
		return nil
	}
	s.closed = true
	if s.stopEvent != 0 {
		_ = windows.SetEvent(s.stopEvent)
		if !s.serving {
			closeWinHandle(s.stopEvent)
			s.stopEvent = 0
		}
	}
	pending := s.firstPipe
	s.firstPipe = windows.InvalidHandle
	acceptDone := s.acceptDone
	conns := make([]*pipeConn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	defer close(s.closeDone)

	closeWinHandle(pending)
	for _, c := range conns {
		_ = c.Close()
	}
	if acceptDone != nil {
		<-acceptDone
	}
	s.wg.Wait()
	return nil
}

func (s *Server) untrackConn(conn *pipeConn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
	_ = conn.Close()
}
