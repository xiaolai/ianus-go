package proc_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/internal/testserver"
	"github.com/xiaolai/ianus-go/internal/testutil"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestPoolStderrRingCapAndRedaction(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell test requires unix")
	}
	env := testutil.HermeticEnv(t)
	redactor := activity.NewRedactor("dyn-backend-exact-998877")
	// #nosec G101 -- synthetic test canary verifying redaction.
	customSecret := "custom-env-token-XYZ123"
	// #nosec G101 -- synthetic test canary verifying redaction.
	staticSecret := "sk-1234567890abcdef1234567890"

	var (
		mu    sync.Mutex
		lines []string
	)
	pool := proc.NewPool(proc.PoolConfig{
		KillGrace: 200 * time.Millisecond,
		Redactor:  redactor,
		RedactFunc: func(s string) string {
			return strings.ReplaceAll(s, customSecret, activity.RedactedPlaceholder)
		},
		OnStderr: func(_ string, line string) {
			mu.Lock()
			lines = append(lines, line)
			mu.Unlock()
		},
	})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	// Emit > 300 KiB to stderr plus static, Redactor, and RedactFunc secrets near the end.
	script := `
i=0
chunk="0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
while [ "$i" -lt 4800 ]; do
  printf '%04d %s\n' "$i" "$chunk" >&2
  i=$((i+1))
done
printf 'TAIL api_key=%s backend=%s custom=%s\n' "$1" "$2" "$3" >&2
printf 'END_MARKER\n' >&2
`
	key := testKey("isolated:stderr")
	srv, _, err := pool.Acquire(context.Background(), key, proc.LaunchSpec{
		Binary: "/bin/sh",
		Args:   []string{"-c", script, "sh", staticSecret, "dyn-backend-exact-998877", customSecret},
		Env:    env.ChildEnv(),
	})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	<-srv.Done()

	got := srv.StderrBytes()
	if len(got) != proc.DefaultStderrRingBytes {
		t.Fatalf("expected stderr ring capped at %d bytes, got %d", proc.DefaultStderrRingBytes, len(got))
	}
	text := string(got)
	if !strings.Contains(text, "END_MARKER") || !strings.Contains(text, "TAIL ") {
		t.Fatalf("expected trailing stderr lines retained in ring")
	}
	for _, secret := range []string{staticSecret, "dyn-backend-exact-998877", customSecret} {
		if strings.Contains(text, secret) {
			t.Fatalf("secret %q leaked into stderr ring", secret)
		}
	}
	if !strings.Contains(text, activity.RedactedPlaceholder) {
		t.Fatalf("expected [REDACTED] placeholder in stderr ring")
	}

	mu.Lock()
	joined := strings.Join(lines, "\n")
	mu.Unlock()
	for _, secret := range []string{staticSecret, "dyn-backend-exact-998877", customSecret} {
		if strings.Contains(joined, secret) {
			t.Fatalf("secret %q leaked to OnStderr callback", secret)
		}
	}
}

func TestRingBufferWrapAround(t *testing.T) {
	rb := proc.NewRingBuffer(8)
	if rb.Cap() != 8 || rb.Len() != 0 || rb.Bytes() != nil {
		t.Fatalf("unexpected initial state: cap=%d len=%d bytes=%v", rb.Cap(), rb.Len(), rb.Bytes())
	}
	if n, err := rb.Write([]byte("abcd")); err != nil || n != 4 {
		t.Fatalf("write 1: n=%d err=%v", n, err)
	}
	if n, err := rb.Write([]byte("efghij")); err != nil || n != 6 {
		t.Fatalf("write 2: n=%d err=%v", n, err)
	}
	if got := string(rb.Bytes()); got != "cdefghij" {
		t.Fatalf("wrap got %q, want %q", got, "cdefghij")
	}
	if _, err := rb.Write([]byte("0123456789ABCDEF")); err != nil {
		t.Fatalf("write 3: %v", err)
	}
	if got := string(rb.Bytes()); got != "89ABCDEF" {
		t.Fatalf("overwrite got %q, want %q", got, "89ABCDEF")
	}
}

type fakeLeaseStore struct {
	mu       sync.Mutex
	nextID   int
	acquired []string
	released map[string]string
	failNext error
}

func (f *fakeLeaseStore) AcquireLease(_ context.Context, _ string, _ string, _ proc.ProcessIdentity, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNext != nil {
		err := f.failNext
		f.failNext = nil
		return "", err
	}
	f.nextID++
	id := fmt.Sprintf("lease-%d", f.nextID)
	f.acquired = append(f.acquired, id)
	return id, nil
}

func (f *fakeLeaseStore) ReleaseLease(_ context.Context, leaseID string, status string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.released == nil {
		f.released = make(map[string]string)
	}
	f.released[leaseID] = status
	return nil
}

func (f *fakeLeaseStore) UpdateServerPID(_ context.Context, _ string, _ proc.ProcessIdentity, _ state.ServerState, _ uint64, _ string) error {
	return nil
}

func TestPoolCrashBackoffWithoutTurnReplay(t *testing.T) {
	env := testutil.HermeticEnv(t)
	clk := state.NewFakeClock(time.Unix(1700000100, 0))
	leases := &fakeLeaseStore{}

	var (
		mu        sync.Mutex
		decisions []state.ServerDecision
	)
	pool := proc.NewPool(proc.PoolConfig{
		Clock:      clk,
		KillGrace:  150 * time.Millisecond,
		LeaseStore: leases,
		Backoff: state.BackoffPolicy{
			Base:        500 * time.Millisecond,
			Max:         4 * time.Second,
			MaxAttempts: 2,
		},
		OnState: func(_ string, _ proc.ServerKey, dec state.ServerDecision, _ error) {
			mu.Lock()
			decisions = append(decisions, dec)
			mu.Unlock()
		},
	})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	key := testKey("isolated:crash")
	spec := testServerSpec(t, env, testserver.ScenarioCrashMidTurn)

	// Attempt 1 (initial): crashes with exit code 7 -> Restarting (attempts=1, delay=500ms).
	srv1, _, err := pool.Acquire(context.Background(), key, spec)
	if err != nil {
		if !strings.Contains(err.Error(), "exited during startup") {
			t.Fatalf("unexpected first Acquire error: %v", err)
		}
	} else {
		info := <-srv1.Done()
		if info.Code != 7 {
			t.Fatalf("expected crash exit code 7, got %+v", info)
		}
	}

	// Must fail fast during backoff window without spawning a new process.
	if _, _, err := pool.Acquire(context.Background(), key, spec); !errors.Is(err, proc.ErrServerRestarting) {
		t.Fatalf("expected ErrServerRestarting during backoff, got %v", err)
	}

	// Advance clock by Base (500ms): retry #1 runs and crashes -> attempts=2, delay=1s.
	clk.Advance(500 * time.Millisecond)
	srv2, _, err := pool.Acquire(context.Background(), key, spec)
	if err == nil {
		<-srv2.Done()
	}

	// Still backing off before 1s elapses.
	clk.Advance(999 * time.Millisecond)
	if _, _, err := pool.Acquire(context.Background(), key, spec); !errors.Is(err, proc.ErrServerRestarting) {
		t.Fatalf("expected ErrServerRestarting before 1s delay, got %v", err)
	}

	// Advance final 1ms: retry #2 runs and crashes -> budget exhausted -> ServerStopped.
	clk.Advance(1 * time.Millisecond)
	srv3, _, err := pool.Acquire(context.Background(), key, spec)
	if err == nil {
		<-srv3.Done()
	}

	if _, _, err := pool.Acquire(context.Background(), key, spec); !errors.Is(err, proc.ErrServerStopped) {
		t.Fatalf("expected ErrServerStopped after exhausting MaxAttempts, got %v", err)
	}

	mu.Lock()
	sawReplay := false
	sawDetach := false
	for _, d := range decisions {
		if d.ReplayTurns {
			sawReplay = true
		}
		if d.DetachSessions {
			sawDetach = true
		}
	}
	mu.Unlock()
	if sawReplay {
		t.Fatalf("Pool must never request ReplayTurns")
	}
	if !sawDetach {
		t.Fatalf("expected DetachSessions decision on crash")
	}

	leases.mu.Lock()
	if len(leases.acquired) == 0 {
		leases.mu.Unlock()
		t.Fatalf("expected at least one acquired lease")
	}
	for _, id := range leases.acquired {
		if leases.released[id] != proc.LeaseStatusLost {
			leases.mu.Unlock()
			t.Fatalf("lease %s status = %q, want %q", id, leases.released[id], proc.LeaseStatusLost)
		}
	}
	leases.mu.Unlock()

	// Explicit Stop clears the exhausted entry so a healthy server can start again.
	if err := pool.Stop(context.Background(), key); err != nil {
		t.Fatalf("Stop exhausted entry: %v", err)
	}
	healthy, reused, err := pool.Acquire(context.Background(), key, testServerSpec(t, env, testserver.ScenarioEchoACP))
	if err != nil || reused || healthy.State() != state.ServerReady {
		t.Fatalf("expected clean Acquire after Stop: err=%v reused=%v", err, reused)
	}
}

func TestPoolAcquireLeaseFailureClosesSubprocess(t *testing.T) {
	env := testutil.HermeticEnv(t)
	leases := &fakeLeaseStore{failNext: errors.New("db lock conflict")}
	pool := proc.NewPool(proc.PoolConfig{KillGrace: 150 * time.Millisecond, LeaseStore: leases})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	key := testKey("isolated:lease-fail")
	_, _, err := pool.Acquire(context.Background(), key, testServerSpec(t, env, testserver.ScenarioEchoACP))
	if err == nil || !strings.Contains(err.Error(), "acquire lease") {
		t.Fatalf("expected acquire lease error, got %v", err)
	}
	if _, ok := pool.Get(key); ok {
		t.Fatalf("failed lease must not leave server in Get")
	}
}

func TestPoolStopAllConcurrentWithAcquire(t *testing.T) {
	env := testutil.HermeticEnv(t)
	pool := proc.NewPool(proc.PoolConfig{KillGrace: 150 * time.Millisecond})
	spec := testServerSpec(t, env, testserver.ScenarioEchoACP)

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, _, _ = pool.Acquire(context.Background(), testKey(fmt.Sprintf("isolated:stopall-%d", idx)), spec)
		}(i)
	}
	time.Sleep(10 * time.Millisecond)
	if err := pool.StopAll(context.Background()); err != nil {
		t.Fatalf("StopAll: %v", err)
	}
	wg.Wait()
	if got := pool.List(); len(got) != 0 {
		t.Fatalf("expected empty pool after StopAll, got %d entries", len(got))
	}
}

func TestPoolMarkStateDegradeAndRecover(t *testing.T) {
	env := testutil.HermeticEnv(t)
	pool := proc.NewPool(proc.PoolConfig{KillGrace: 150 * time.Millisecond})
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	key := testKey("isolated:degrade")
	srv, _, err := pool.Acquire(context.Background(), key, testServerSpec(t, env, testserver.ScenarioEchoACP))
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if dec := pool.MarkState(key, state.EvServerDegrade, errors.New("slow")); !dec.Valid || dec.NextState != state.ServerDegraded {
		t.Fatalf("unexpected degrade decision: %+v", dec)
	}
	if srv.State() != state.ServerDegraded {
		t.Fatalf("expected ServerDegraded, got %v", srv.State())
	}
	if dec := pool.MarkState(key, state.EvServerRecover, nil); !dec.Valid || dec.NextState != state.ServerReady {
		t.Fatalf("unexpected recover decision: %+v", dec)
	}
	if srv.State() != state.ServerReady {
		t.Fatalf("expected ServerReady, got %v", srv.State())
	}
}
