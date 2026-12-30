package proc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const (
	postSigKillWait   = 500 * time.Millisecond
	groupPollInterval = 5 * time.Millisecond
	stderrDrainGrace  = 2 * time.Second
)

type serverOptions struct {
	serverID      string
	key           ServerKey
	spec          LaunchSpec
	killGrace     time.Duration
	stderrCap     int
	clock         state.Clock
	redactor      *activity.Redactor
	redactFn      RedactFunc
	onStderr      func(serverID, redactedLine string)
	onExit        func(s *Server, info ExitInfo)
	reapKillGroup func(pgid int, deadline time.Time, alreadySignaled bool, ctx context.Context)
}

// Server wraps a single warm long-lived subprocess and its process group.
type Server struct {
	id            string
	key           ServerKey
	ident         ProcessIdentity
	startedAt     time.Time
	killGrace     time.Duration
	clock         state.Clock
	onExit        func(s *Server, info ExitInfo)
	reapKillGroup func(pgid int, deadline time.Time, alreadySignaled bool, ctx context.Context)

	cmd     *exec.Cmd
	stdinW  *os.File
	stdoutR *os.File
	stderrR *os.File
	ring    *RingBuffer

	stdinOnce        sync.Once
	stdoutOnce       sync.Once
	stderrOnce       sync.Once
	closeOnce        sync.Once
	groupCleanupOnce sync.Once

	leaderExited   chan struct{}
	stderrDone     chan struct{}
	exitReconciled chan struct{}
	done           chan ExitInfo
	closeFinished  chan struct{}

	closing atomic.Bool

	mu       sync.RWMutex
	st       state.ServerState
	leaseID  string
	exited   bool
	exitInfo ExitInfo
}

func startServer(ctx context.Context, opts serverOptions) (*Server, error) {
	if err := opts.spec.validate(); err != nil {
		return nil, err
	}
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("proc: stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		closeFiles(stdinR, stdinW)
		return nil, fmt.Errorf("proc: stdout pipe: %w", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		closeFiles(stdinR, stdinW, stdoutR, stdoutW)
		return nil, fmt.Errorf("proc: stderr pipe: %w", err)
	}

	// #nosec G204 -- LaunchSpec.Binary is caller-resolved; no shell interpolation.
	cmd := exec.Command(opts.spec.Binary, opts.spec.Args...)
	// Never inherit parent env when spec.Env is nil.
	if opts.spec.Env == nil {
		cmd.Env = []string{}
	} else {
		cmd.Env = slices.Clone(opts.spec.Env)
	}
	cmd.Dir = opts.spec.Dir
	cmd.Stdin = stdinR
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	configureProcGroup(cmd)

	if err := cmd.Start(); err != nil {
		closeFiles(stdinR, stdinW, stdoutR, stdoutW, stderrR, stderrW)
		return nil, fmt.Errorf("proc: start %q: %w", opts.spec.Binary, err)
	}
	// Close child-side pipe ends in parent immediately so EOF propagates cleanly.
	closeFiles(stdinR, stdoutW, stderrW)

	pid := cmd.Process.Pid
	// Fast-exiting processes may exit before start-time inspection completes;
	// keep 0 (fail-closed in IsSameProcessAlive) so waitLoop reports the exit code.
	// Detach from caller cancellation so an already-canceled ctx never records 0.
	stCtx, stCancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stCancel()
	startTime, err := processStartTime(stCtx, pid)
	if err != nil {
		startTime = 0
	}

	grace := opts.killGrace
	if grace <= 0 {
		grace = DefaultKillGrace
	}
	reapKill := opts.reapKillGroup
	if reapKill == nil {
		reapKill = reapAndKillGroup
	}
	now := nowFromClock(opts.clock)

	s := &Server{
		id:             opts.serverID,
		key:            opts.key,
		ident:          ProcessIdentity{PID: pid, PGID: pid, OSStartTime: startTime},
		startedAt:      now,
		killGrace:      grace,
		clock:          opts.clock,
		onExit:         opts.onExit,
		reapKillGroup:  reapKill,
		cmd:            cmd,
		stdinW:         stdinW,
		stdoutR:        stdoutR,
		stderrR:        stderrR,
		ring:           NewRingBuffer(opts.stderrCap),
		leaderExited:   make(chan struct{}),
		stderrDone:     make(chan struct{}),
		exitReconciled: make(chan struct{}),
		done:           make(chan ExitInfo, 1),
		closeFinished:  make(chan struct{}),
		st:             state.ServerStarting,
	}

	go func() {
		defer close(s.stderrDone)
		drainStderr(s.stderrR, s.ring, s.id, opts.redactor, opts.redactFn, opts.onStderr)
	}()
	// #nosec G118 -- waitLoop outlives Acquire's ctx; crash cleanup uses its own bounded grace.
	go s.waitLoop() //nolint:contextcheck // lifetime goroutine must not inherit Acquire's request ctx

	return s, nil
}

func (s *Server) waitLoop() {
	waitErr := s.cmd.Wait()
	info := ExitInfo{
		Err: waitErr,
		At:  nowFromClock(s.clock),
	}
	if s.cmd.ProcessState != nil {
		info.Code = s.cmd.ProcessState.ExitCode()
		info.Signal = exitSignalName(s.cmd.ProcessState)
	}

	s.mu.Lock()
	s.exited = true
	s.exitInfo = info
	s.mu.Unlock()
	close(s.leaderExited)

	// If leader crashed unexpectedly, clean up any orphaned grandchildren in -pgid
	// so they neither linger nor keep stderr/stdout pipes open, then close stdinW.
	// Leave stdoutR open until Close so callers can drain trailing stdout frames.
	if !s.closing.Load() {
		s.cleanupGroup(time.Now().Add(crashCleanupGrace), false, context.Background())
		s.closeStdinW()
	}

	s.waitStderrDrain()
	if s.onExit != nil {
		s.onExit(s, info)
	}
	close(s.exitReconciled)
	s.done <- info
	close(s.done)
}

func (s *Server) waitStderrDrain() {
	timer := time.NewTimer(stderrDrainGrace)
	defer timer.Stop()
	select {
	case <-s.stderrDone:
		return
	case <-timer.C:
		s.closeStderrR()
		<-s.stderrDone
	}
}

// ID returns the server's pool-assigned identifier.
func (s *Server) ID() string { return s.id }

// Key returns the immutable ServerKey for this server.
func (s *Server) Key() ServerKey { return s.key }

// Identity returns the OS (pid, pgid, os_start_time) captured at spawn.
func (s *Server) Identity() ProcessIdentity { return s.ident }

// Stdin returns the server's stdin pipe writer.
func (s *Server) Stdin() io.WriteCloser { return s.stdinW }

// Stdout returns the server's stdout pipe reader.
func (s *Server) Stdout() io.ReadCloser { return s.stdoutR }

// StderrBytes returns a chronological copy of the redacted stderr ring buffer.
func (s *Server) StderrBytes() []byte { return s.ring.Bytes() }

// Done returns a channel that receives ExitInfo and closes once the server,
// its process group cleanup, and stderr drain have completed.
func (s *Server) Done() <-chan ExitInfo { return s.done }

// State returns the current lifecycle state of this server handle.
func (s *Server) State() state.ServerState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.st
}

// Close terminates the entire process group via -pgid SIGTERM -> KillGrace ->
// SIGKILL, reaps zombies, drains stderr, and closes stdio pipes. Safe to call
// concurrently or multiple times.
func (s *Server) Close(ctx context.Context) error {
	s.closing.Store(true)

	s.closeOnce.Do(func() {
		defer close(s.closeFinished)
		s.closeStdinW()

		deadline := time.Now().Add(s.killGrace)
		alreadySignaled := false

		if !isChanClosed(s.leaderExited) {
			alreadySignaled = true
			if err := signalGroup(s.ident.PGID, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) && !errors.Is(err, ErrPlatformUnsupported) {
				// Fall through to wait/SIGKILL below.
				_ = err
			}
			wait := time.Until(deadline)
			if wait < 0 {
				wait = 0
			}
			timer := time.NewTimer(wait)
			select {
			case <-s.leaderExited:
			case <-timer.C:
				_ = signalGroup(s.ident.PGID, syscall.SIGKILL)
				<-s.leaderExited
			case <-ctx.Done():
				_ = signalGroup(s.ident.PGID, syscall.SIGKILL)
				<-s.leaderExited
			}
			timer.Stop()
		}

		// Reap and terminate any surviving grandchildren in -pgid (e.g., leader
		// exited on SIGTERM while a grandchild trapped/ignored SIGTERM).
		// Shared sync.Once ensures Close never signals a group already cleaned
		// up by waitLoop after a crash (guarding against OS PGID reuse).
		s.cleanupGroup(deadline, alreadySignaled, ctx)
		<-s.done
		s.closeStdoutR()
	})

	<-s.closeFinished
	return nil
}

func (s *Server) cleanupGroup(deadline time.Time, alreadySignaled bool, ctx context.Context) {
	s.groupCleanupOnce.Do(func() {
		s.reapKillGroup(s.ident.PGID, deadline, alreadySignaled, ctx)
	})
}

func reapAndKillGroup(pgid int, deadline time.Time, alreadySignaled bool, ctx context.Context) {
	if pgid <= 0 {
		return
	}
	reapGroup(pgid)
	if !isGroupAlive(pgid) {
		return
	}
	if !alreadySignaled {
		_ = signalGroup(pgid, syscall.SIGTERM)
	}
	for isGroupAlive(pgid) {
		reapGroup(pgid)
		if !isGroupAlive(pgid) {
			return
		}
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(groupPollInterval)
	}
	if isGroupAlive(pgid) {
		_ = signalGroup(pgid, syscall.SIGKILL)
		killDeadline := time.Now().Add(postSigKillWait)
		for isGroupAlive(pgid) && time.Now().Before(killDeadline) {
			reapGroup(pgid)
			if !isGroupAlive(pgid) {
				return
			}
			time.Sleep(groupPollInterval)
		}
		reapGroup(pgid)
	}
}

func (s *Server) setState(st state.ServerState) {
	s.mu.Lock()
	s.st = st
	s.mu.Unlock()
}

func (s *Server) setLeaseID(id string) {
	s.mu.Lock()
	s.leaseID = id
	s.mu.Unlock()
}

func (s *Server) getLeaseID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.leaseID
}

func (s *Server) getExitInfo() (ExitInfo, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.exitInfo, s.exited
}

func (s *Server) closeStdinW() {
	s.stdinOnce.Do(func() { _ = s.stdinW.Close() })
}

func (s *Server) closeStdoutR() {
	s.stdoutOnce.Do(func() { _ = s.stdoutR.Close() })
}

func (s *Server) closeStderrR() {
	s.stderrOnce.Do(func() { _ = s.stderrR.Close() })
}

func closeFiles(files ...*os.File) {
	for _, f := range files {
		if f != nil {
			_ = f.Close()
		}
	}
}

func isChanClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func nowFromClock(clk state.Clock) time.Time {
	if clk != nil {
		return clk.Now().UTC()
	}
	return time.Now().UTC()
}
