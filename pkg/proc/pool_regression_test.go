package proc

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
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
