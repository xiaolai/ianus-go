//go:build unix

package proc

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/internal/testutil"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type blockingLeaseStore struct {
	mu           sync.Mutex
	nextID       int
	released     map[string]string
	releaseStart chan struct{}
	releaseGate  chan struct{}
	once         sync.Once
}

func newBlockingLeaseStore() *blockingLeaseStore {
	return &blockingLeaseStore{
		released:     make(map[string]string),
		releaseStart: make(chan struct{}),
		releaseGate:  make(chan struct{}),
	}
}

func (b *blockingLeaseStore) AcquireLease(_ context.Context, _, _ string, _ ProcessIdentity, _ string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nextID++
	return fmt.Sprintf("lease-%d", b.nextID), nil
}

func (b *blockingLeaseStore) ReleaseLease(_ context.Context, leaseID string, status string) error {
	b.once.Do(func() { close(b.releaseStart) })
	<-b.releaseGate
	b.mu.Lock()
	b.released[leaseID] = status
	b.mu.Unlock()
	return nil
}

func (b *blockingLeaseStore) UpdateServerPID(_ context.Context, _ string, _ ProcessIdentity, _ state.ServerState, _ uint64, _ string) error {
	return nil
}

func TestPoolAcquireDoesNotBypassBackoffWhenOnExitDelayed(t *testing.T) {
	env := testutil.HermeticEnv(t)
	clk := state.NewFakeClock(time.Unix(1700000600, 0))
	leases := newBlockingLeaseStore()
	var crashDecisions atomic.Int32

	onExitEntered := make(chan struct{})
	onExitRelease := make(chan struct{})

	pool := NewPool(PoolConfig{
		Clock:      clk,
		KillGrace:  150 * time.Millisecond,
		LeaseStore: leases,
		Backoff: state.BackoffPolicy{
			Base:        2 * time.Second,
			Max:         8 * time.Second,
			MaxAttempts: 3,
		},
		OnState: func(_ string, _ ServerKey, dec state.ServerDecision, _ error) {
			if dec.Valid && dec.NextState == state.ServerRestarting {
				crashDecisions.Add(1)
			}
		},
	})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	key := ServerKey{
		Dialect:        "acp-v1",
		Provider:       "agy",
		AccountID:      "acct-delay",
		IsolationScope: "isolated:delay",
	}
	spec := LaunchSpec{
		Binary: "/bin/sh",
		Args:   []string{"-c", "sleep 0.05; exit 7"},
		Env:    env.ChildEnv(),
	}

	srv, err := startServer(context.Background(), serverOptions{
		serverID:  "srv-delay-1",
		key:       key,
		spec:      spec,
		killGrace: 150 * time.Millisecond,
		stderrCap: DefaultStderrRingBytes,
		clock:     clk,
		onExit: func(s *Server, info ExitInfo) {
			close(onExitEntered)
			<-onExitRelease
			pool.onServerExit(s, info)
		},
	})
	if err != nil {
		t.Fatalf("startServer: %v", err)
	}
	lid, err := leases.AcquireLease(context.Background(), srv.ID(), "", srv.Identity(), "server:"+key.String())
	if err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}
	srv.setLeaseID(lid)
	srv.setState(state.ServerReady)

	pool.mu.Lock()
	pool.entries[key] = &poolEntry{
		key:      key,
		serverID: srv.ID(),
		st:       state.ServerReady,
		server:   srv,
	}
	pool.mu.Unlock()

	<-onExitEntered
	// exited is already true, onServerExit has NOT run yet!
	if _, exited := srv.getExitInfo(); !exited {
		t.Fatal("expected exited=true when onExit entered")
	}

	acqErr := make(chan error, 1)
	go func() {
		_, _, aerr := pool.Acquire(context.Background(), key, spec)
		acqErr <- aerr
	}()

	select {
	case err := <-acqErr:
		close(onExitRelease)
		close(leases.releaseGate)
		t.Fatalf("Acquire bypassed exit reconciliation and returned early: %v", err)
	case <-time.After(80 * time.Millisecond):
	}

	// Let onServerExit run up to the blocked ReleaseLease call; Acquire must STILL wait.
	close(onExitRelease)
	select {
	case <-leases.releaseStart:
	case <-time.After(3 * time.Second):
		close(leases.releaseGate)
		t.Fatal("timed out waiting for ReleaseLease")
	}
	select {
	case err := <-acqErr:
		close(leases.releaseGate)
		t.Fatalf("Acquire returned before ReleaseLease completed: %v", err)
	case <-time.After(60 * time.Millisecond):
	}

	close(leases.releaseGate)
	err = <-acqErr
	if !errors.Is(err, ErrServerRestarting) {
		t.Fatalf("expected ErrServerRestarting after onServerExit reconciled, got %v", err)
	}

	if got := crashDecisions.Load(); got != 1 {
		t.Fatalf("expected 1 crash decision, got %d", got)
	}
	leases.mu.Lock()
	status := leases.released[lid]
	leases.mu.Unlock()
	if status != LeaseStatusLost {
		t.Fatalf("lease %s status = %q, want %q", lid, status, LeaseStatusLost)
	}
	if snaps := pool.List(); len(snaps) != 1 || snaps[0].RestartAttempts != 1 || snaps[0].State != state.ServerRestarting {
		t.Fatalf("unexpected pool state after crash reconciliation: %+v", snaps)
	}
}

func TestServerCrashThenCloseRunsGroupCleanupOnce(t *testing.T) {
	env := testutil.HermeticEnv(t)
	var cleanupCalls atomic.Int64

	srv, err := startServer(context.Background(), serverOptions{
		serverID:  "srv-once-1",
		key:       ServerKey{Dialect: "acp-v1", Provider: "agy", AccountID: "a", IsolationScope: "isolated:once"},
		spec:      LaunchSpec{Binary: "/bin/sh", Args: []string{"-c", "exit 0"}, Env: env.ChildEnv()},
		killGrace: 100 * time.Millisecond,
		stderrCap: DefaultStderrRingBytes,
		reapKillGroup: func(pgid int, deadline time.Time, alreadySignaled bool, ctx context.Context) {
			cleanupCalls.Add(1)
			reapAndKillGroup(pgid, deadline, alreadySignaled, ctx)
		},
	})
	if err != nil {
		t.Fatalf("startServer: %v", err)
	}
	<-srv.Done()

	if got := cleanupCalls.Load(); got != 1 {
		t.Fatalf("cleanup calls after crash = %d, want 1", got)
	}

	// Simulate delayed Close calls after the OS could have reused the PGID.
	if err := srv.Close(context.Background()); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := srv.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if got := cleanupCalls.Load(); got != 1 {
		t.Fatalf("cleanup calls after crash + Close = %d, want 1 (must not re-signal reused PGID)", got)
	}
}

func TestServerConcurrentCrashAndCloseRunsGroupCleanupOnce(t *testing.T) {
	env := testutil.HermeticEnv(t)
	for range 10 {
		var cleanupCalls atomic.Int64
		srv, err := startServer(context.Background(), serverOptions{
			serverID:  "srv-race",
			key:       ServerKey{Dialect: "acp-v1", Provider: "agy", AccountID: "a", IsolationScope: "isolated:race"},
			spec:      LaunchSpec{Binary: "/bin/sh", Args: []string{"-c", "sleep 0.01; exit 1"}, Env: env.ChildEnv()},
			killGrace: 100 * time.Millisecond,
			stderrCap: DefaultStderrRingBytes,
			reapKillGroup: func(pgid int, deadline time.Time, alreadySignaled bool, ctx context.Context) {
				cleanupCalls.Add(1)
				reapAndKillGroup(pgid, deadline, alreadySignaled, ctx)
			},
		})
		if err != nil {
			t.Fatalf("startServer: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = srv.Close(context.Background())
			}()
		}
		wg.Wait()
		<-srv.Done()
		if got := cleanupCalls.Load(); got != 1 {
			t.Fatalf("cleanup calls under concurrent crash+Close = %d, want 1", got)
		}
	}
}

type ctxStrictLeaseStore struct {
	mu        sync.Mutex
	nextID    int
	statuses  map[string]string
	onAcquire func(ctx context.Context, ident ProcessIdentity, leaseID string) error
}

func newCtxStrictLeaseStore() *ctxStrictLeaseStore {
	return &ctxStrictLeaseStore{statuses: make(map[string]string)}
}

func (s *ctxStrictLeaseStore) AcquireLease(ctx context.Context, _, _ string, ident ProcessIdentity, _ string) (string, error) {
	s.mu.Lock()
	s.nextID++
	id := fmt.Sprintf("strict-%d", s.nextID)
	s.statuses[id] = LeaseStatusActive
	hook := s.onAcquire
	s.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, ident, id); err != nil {
			s.mu.Lock()
			delete(s.statuses, id)
			s.mu.Unlock()
			return "", err
		}
	}
	return id, nil
}

func (s *ctxStrictLeaseStore) ReleaseLease(ctx context.Context, leaseID string, status string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	s.statuses[leaseID] = status
	s.mu.Unlock()
	return nil
}

func (s *ctxStrictLeaseStore) UpdateServerPID(ctx context.Context, _ string, _ ProcessIdentity, _ state.ServerState, _ uint64, _ string) error {
	return ctx.Err()
}

func (s *ctxStrictLeaseStore) status(leaseID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.statuses[leaseID]
}

func TestStartServerCanceledCtxRecordsStartTimeAndClosesStdinOnCrash(t *testing.T) {
	env := testutil.HermeticEnv(t)
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	liveSrv, err := startServer(canceledCtx, serverOptions{
		serverID:  "srv-canceled-start",
		key:       ServerKey{Dialect: "acp-v1", Provider: "agy", AccountID: "a", IsolationScope: "isolated:cancel-st"},
		spec:      LaunchSpec{Binary: "/bin/sh", Args: []string{"-c", "sleep 5"}, Env: env.ChildEnv()},
		killGrace: 100 * time.Millisecond,
		stderrCap: DefaultStderrRingBytes,
	})
	if err != nil {
		t.Fatalf("startServer: %v", err)
	}
	if got := liveSrv.Identity().OSStartTime; got == 0 {
		_ = liveSrv.Close(context.Background())
		t.Fatal("expected non-zero OSStartTime even when caller ctx was already canceled")
	}
	if err := liveSrv.Close(context.Background()); err != nil {
		t.Fatalf("Close liveSrv: %v", err)
	}

	crashSrv, err := startServer(context.Background(), serverOptions{
		serverID:  "srv-crash-stdin",
		key:       ServerKey{Dialect: "acp-v1", Provider: "agy", AccountID: "a", IsolationScope: "isolated:crash-stdin"},
		spec:      LaunchSpec{Binary: "/bin/sh", Args: []string{"-c", "printf 'tail\\n'; exit 0"}, Env: env.ChildEnv()},
		killGrace: 100 * time.Millisecond,
		stderrCap: DefaultStderrRingBytes,
	})
	if err != nil {
		t.Fatalf("startServer crash: %v", err)
	}
	<-crashSrv.Done()

	if _, err := crashSrv.Stdin().Write([]byte("x")); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("expected stdin closed after crash, got %v", err)
	}
	buf := make([]byte, 16)
	n, err := crashSrv.Stdout().Read(buf)
	if err != nil || string(buf[:n]) != "tail\n" {
		t.Fatalf("expected buffered stdout intact after crash, got %q err=%v", string(buf[:n]), err)
	}
	if err := crashSrv.Close(context.Background()); err != nil {
		t.Fatalf("Close crashSrv: %v", err)
	}
}

func countOpenFDs(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Fatalf("read /dev/fd: %v", err)
	}
	return len(entries)
}

func TestPoolCanceledCtxReleasesLeasesAndClosesStartupExit(t *testing.T) {
	t.Run("startup_exit_releases_lease_and_closes_fds", func(t *testing.T) {
		env := testutil.HermeticEnv(t)
		leases := newCtxStrictLeaseStore()
		var (
			capturedID string
			cancelFn   context.CancelFunc
		)
		leases.onAcquire = func(_ context.Context, ident ProcessIdentity, leaseID string) error {
			capturedID = leaseID
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if err := syscall.Kill(ident.PID, 0); errors.Is(err, syscall.ESRCH) {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			time.Sleep(25 * time.Millisecond)
			if cancelFn != nil {
				cancelFn()
			}
			return nil
		}

		pool := NewPool(PoolConfig{
			KillGrace:  120 * time.Millisecond,
			LeaseStore: leases,
			Backoff:    state.BackoffPolicy{Base: time.Millisecond, Max: time.Millisecond, MaxAttempts: 20},
		})
		t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

		key := ServerKey{Dialect: "acp-v1", Provider: "agy", AccountID: "acct-exit", IsolationScope: "isolated:exit"}
		spec := LaunchSpec{Binary: "/bin/sh", Args: []string{"-c", "exit 3"}, Env: env.ChildEnv()}

		ctx, cancel := context.WithCancel(context.Background())
		cancelFn = cancel
		_, _, err := pool.Acquire(ctx, key, spec)
		if err == nil {
			t.Fatal("expected startup exit error")
		}
		if got := leases.status(capturedID); got != LeaseStatusLost {
			t.Fatalf("lease %s status = %q, want %q", capturedID, got, LeaseStatusLost)
		}

		// Repeat startup exits without canceling and verify pipe FDs do not leak
		// (each unclosed Server leaks stdinW + stdoutR = 2 FDs).
		cancelFn = nil
		// Warm up once before taking baseline FD count.
		time.Sleep(5 * time.Millisecond)
		baseFDs := countOpenFDs(t)
		for i := range 8 {
			loopKey := ServerKey{
				Dialect:        "acp-v1",
				Provider:       "agy",
				AccountID:      "acct-fd",
				IsolationScope: fmt.Sprintf("isolated:fd-%d", i),
			}
			_, _, aerr := pool.Acquire(context.Background(), loopKey, spec)
			if aerr == nil {
				t.Fatalf("iteration %d: expected startup exit error", i)
			}
		}
		// Allow waitLoop goroutines to exit fully before comparing open FDs.
		time.Sleep(50 * time.Millisecond)
		afterFDs := countOpenFDs(t)
		if afterFDs-baseFDs >= 8 {
			t.Fatalf("startup-exit leaked FDs: base=%d after=%d (expected srv.Close to close stdinW/stdoutR)", baseFDs, afterFDs)
		}
	})

	t.Run("lease_error_canceled_ctx_honors_grace", func(t *testing.T) {
		env := testutil.HermeticEnv(t)
		readyFile := filepath.Join(env.TmpDir, "lease-err-trap.ready")
		leases := newCtxStrictLeaseStore()
		var (
			capturedIdent ProcessIdentity
			canceledAt    time.Time
		)
		ctx, cancel := context.WithCancel(context.Background())
		leases.onAcquire = func(_ context.Context, ident ProcessIdentity, _ string) error {
			capturedIdent = ident
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if _, err := os.Stat(readyFile); err == nil {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			canceledAt = time.Now()
			cancel()
			return context.Canceled
		}

		pool := NewPool(PoolConfig{
			KillGrace:  120 * time.Millisecond,
			LeaseStore: leases,
		})
		t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

		key := ServerKey{Dialect: "acp-v1", Provider: "agy", AccountID: "acct-lerr", IsolationScope: "isolated:lerr"}
		_, _, err := pool.Acquire(ctx, key, LaunchSpec{
			Binary: "/bin/sh",
			Args:   []string{"-c", `trap '' TERM; : > "$1"; while :; do sleep 0.2; done`, "sh", readyFile},
			Env:    env.ChildEnv(),
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if elapsed := time.Since(canceledAt); elapsed < 90*time.Millisecond {
			t.Fatalf("srv.Close skipped SIGTERM grace on lease error + canceled ctx: elapsed=%v", elapsed)
		}
		if IsSameProcessAlive(capturedIdent.PID, capturedIdent.OSStartTime) {
			t.Fatalf("pid %d still alive after lease-error cleanup", capturedIdent.PID)
		}
	})

	t.Run("pool_closed_canceled_ctx_releases_lease_and_honors_grace", func(t *testing.T) {
		env := testutil.HermeticEnv(t)
		readyFile := filepath.Join(env.TmpDir, "trap.ready")
		leases := newCtxStrictLeaseStore()
		var (
			capturedID    string
			capturedIdent ProcessIdentity
			canceledAt    time.Time
			pool          *Pool
		)
		ctx, cancel := context.WithCancel(context.Background())
		leases.onAcquire = func(_ context.Context, ident ProcessIdentity, leaseID string) error {
			capturedID = leaseID
			capturedIdent = ident
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if _, err := os.Stat(readyFile); err == nil {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			pool.mu.Lock()
			pool.closed = true
			pool.mu.Unlock()
			canceledAt = time.Now()
			cancel()
			return nil
		}

		pool = NewPool(PoolConfig{
			KillGrace:  120 * time.Millisecond,
			LeaseStore: leases,
		})
		key := ServerKey{Dialect: "acp-v1", Provider: "agy", AccountID: "acct-closed", IsolationScope: "isolated:closed"}
		_, _, err := pool.Acquire(ctx, key, LaunchSpec{
			Binary: "/bin/sh",
			Args:   []string{"-c", `trap '' TERM; : > "$1"; while :; do sleep 0.2; done`, "sh", readyFile},
			Env:    env.ChildEnv(),
		})
		if !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("expected ErrPoolClosed, got %v", err)
		}
		if elapsed := time.Since(canceledAt); elapsed < 90*time.Millisecond {
			t.Fatalf("srv.Close skipped SIGTERM grace on canceled ctx: elapsed=%v", elapsed)
		}
		if got := leases.status(capturedID); got != LeaseStatusReleased {
			t.Fatalf("lease %s status = %q, want %q", capturedID, got, LeaseStatusReleased)
		}
		if IsSameProcessAlive(capturedIdent.PID, capturedIdent.OSStartTime) {
			t.Fatalf("pid %d still alive after pool-closed cleanup", capturedIdent.PID)
		}
	})

	t.Run("stop_canceled_ctx_releases_lease", func(t *testing.T) {
		env := testutil.HermeticEnv(t)
		leases := newCtxStrictLeaseStore()
		var leaseID string
		leases.onAcquire = func(_ context.Context, _ ProcessIdentity, id string) error {
			leaseID = id
			return nil
		}
		pool := NewPool(PoolConfig{KillGrace: 100 * time.Millisecond, LeaseStore: leases})
		t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

		key := ServerKey{Dialect: "acp-v1", Provider: "agy", AccountID: "acct-stop", IsolationScope: "isolated:stop-cancel"}
		if _, _, err := pool.Acquire(context.Background(), key, LaunchSpec{
			Binary: "/bin/sh",
			Args:   []string{"-c", "sleep 5"},
			Env:    env.ChildEnv(),
		}); err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		_ = pool.Stop(canceledCtx, key)
		if got := leases.status(leaseID); got != LeaseStatusReleased {
			t.Fatalf("lease %s status after Stop(canceledCtx) = %q, want %q", leaseID, got, LeaseStatusReleased)
		}
	})
}

func TestPoolStopClearsExhaustedServerStoppedEntry(t *testing.T) {
	env := testutil.HermeticEnv(t)
	pool := NewPool(PoolConfig{
		KillGrace: 100 * time.Millisecond,
		Backoff:   state.BackoffPolicy{Base: time.Second, Max: time.Second, MaxAttempts: 1},
	})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	key := ServerKey{Dialect: "acp-v1", Provider: "agy", AccountID: "acct-reset", IsolationScope: "isolated:reset"}
	pool.mu.Lock()
	pool.entries[key] = &poolEntry{
		key:      key,
		serverID: "srv-exhausted",
		st:       state.ServerStopped,
		attempts: 1,
		lastErr:  "exhausted",
	}
	pool.mu.Unlock()

	if _, _, err := pool.Acquire(context.Background(), key, LaunchSpec{Binary: "/bin/sh", Args: []string{"-c", "sleep 5"}, Env: env.ChildEnv()}); !errors.Is(err, ErrServerStopped) {
		t.Fatalf("expected ErrServerStopped before Stop, got %v", err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := pool.Stop(canceledCtx, key); err != nil {
		t.Fatalf("Stop exhausted entry: %v", err)
	}
	srv, reused, err := pool.Acquire(context.Background(), key, LaunchSpec{
		Binary: "/bin/sh",
		Args:   []string{"-c", "sleep 5"},
		Env:    env.ChildEnv(),
	})
	if err != nil || reused || srv.State() != state.ServerReady {
		t.Fatalf("expected fresh Acquire after Stop, got srv=%v reused=%v err=%v", srv, reused, err)
	}
}
