//go:build unix

package proc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/state"
)

type keyBlockingLeaseStore struct {
	blockKey string
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once

	mu       sync.Mutex
	acquired map[string]string // leaseID -> lockKey
	released map[string]string // leaseID -> status
	seq      atomic.Int64
}

func newKeyBlockingLeaseStore(blockKey string) *keyBlockingLeaseStore {
	return &keyBlockingLeaseStore{
		blockKey: blockKey,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		acquired: make(map[string]string),
		released: make(map[string]string),
	}
}

func (s *keyBlockingLeaseStore) AcquireLease(_ context.Context, serverID, _ string, _ ProcessIdentity, lockKey string) (string, error) {
	if lockKey == s.blockKey {
		s.once.Do(func() { close(s.entered) })
		<-s.release
	}
	leaseID := serverID + "-lease"
	s.mu.Lock()
	s.acquired[leaseID] = lockKey
	s.mu.Unlock()
	s.seq.Add(1)
	return leaseID, nil
}

func (s *keyBlockingLeaseStore) ReleaseLease(_ context.Context, leaseID, status string) error {
	s.mu.Lock()
	s.released[leaseID] = status
	s.mu.Unlock()
	return nil
}

func (s *keyBlockingLeaseStore) UpdateServerPID(context.Context, string, ProcessIdentity, state.ServerState, uint64, string) error {
	return nil
}

func TestPoolStopAllStopsCommittedIndependentlyOfPendingStart(t *testing.T) {
	keyA := ServerKey{Dialect: "test", Provider: "codex", AccountID: "acct-a", IsolationScope: "isolated:acct-a"}
	keyB := ServerKey{Dialect: "test", Provider: "codex", AccountID: "acct-b", IsolationScope: "isolated:acct-b"}
	spec := LaunchSpec{Binary: "/bin/sh", Args: []string{"-c", "sleep 30"}}

	store := newKeyBlockingLeaseStore("server:" + keyB.String())
	pool := NewPool(PoolConfig{
		IDPrefix:   "stopall",
		KillGrace:  200 * time.Millisecond,
		LeaseStore: store,
	})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	ctx := context.Background()
	srvA, _, err := pool.Acquire(ctx, keyA, spec)
	if err != nil {
		t.Fatalf("Acquire A: %v", err)
	}
	identA := srvA.Identity()

	acqBErrCh := make(chan error, 1)
	go func() {
		_, _, err := pool.Acquire(ctx, keyB, spec)
		acqBErrCh <- err
	}()
	select {
	case <-store.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("Acquire B did not enter AcquireLease")
	}

	stopCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	stopErr := pool.StopAll(stopCtx)
	if !errors.Is(stopErr, context.DeadlineExceeded) {
		t.Fatalf("StopAll err = %v, want DeadlineExceeded while B start is blocked", stopErr)
	}

	// Server A must already be stopped even though B has not finished starting.
	select {
	case <-srvA.Done():
	case <-time.After(2 * time.Second):
		t.Fatalf("server A pid=%d was not stopped before pending start B finished", identA.PID)
	}
	if _, ok := pool.Get(keyA); ok {
		t.Fatal("expected keyA removed from pool immediately by StopAll")
	}

	// Release B's blocked start; spawnAndCommit must close B, release its lease, and remove its entry.
	close(store.release)
	select {
	case bErr := <-acqBErrCh:
		if !errors.Is(bErr, ErrPoolClosed) {
			t.Fatalf("Acquire B after StopAll err = %v, want ErrPoolClosed", bErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Acquire B did not unwind after release")
	}

	if got := pool.List(); len(got) != 0 {
		t.Fatalf("expected empty pool after B unwinds, got %+v", got)
	}
	store.mu.Lock()
	for leaseID, lockKey := range store.acquired {
		if _, ok := store.released[leaseID]; !ok {
			store.mu.Unlock()
			t.Fatalf("lease %s (%s) was not released after shutdown", leaseID, lockKey)
		}
	}
	store.mu.Unlock()
}
