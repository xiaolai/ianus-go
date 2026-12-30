package proc

import (
	"context"
	"errors"
	"os"
	"runtime"
	"testing"
)

func TestIsSameProcessAliveAndReconcileLeases(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("platform liveness unsupported on " + runtime.GOOS)
	}

	selfPID := os.Getpid()
	selfStart, err := ProcessStartTime(selfPID)
	if err != nil || selfStart == 0 {
		t.Fatalf("ProcessStartTime(self=%d) = (%d, %v)", selfPID, selfStart, err)
	}
	if !IsSameProcessAlive(selfPID, selfStart) {
		t.Fatalf("expected current process pid=%d start=%d to be alive", selfPID, selfStart)
	}
	if !IsProcessAlive(selfPID, selfStart) {
		t.Fatalf("IsProcessAlive alias disagreed with IsSameProcessAlive")
	}

	// PID reuse / start-time mismatch must be rejected.
	if IsSameProcessAlive(selfPID, selfStart+1) {
		t.Fatalf("mismatched os_start_time must report NOT alive")
	}
	// Invalid or zero start time must fail closed.
	if IsSameProcessAlive(selfPID, 0) || IsSameProcessAlive(0, selfStart) || IsSameProcessAlive(-1, selfStart) {
		t.Fatalf("invalid pid/start_time must report NOT alive")
	}
	// Non-existent high PID must be rejected.
	const fakePID = 9999999
	if IsSameProcessAlive(fakePID, selfStart) {
		t.Fatalf("fake pid %d must report NOT alive", fakePID)
	}

	leases := []Lease{
		{LeaseID: "live", ServerID: "s1", PID: selfPID, PGID: selfPID, OSStartTime: selfStart, LockKey: "k1"},
		{LeaseID: "reused", ServerID: "s2", TurnID: "t2", PID: selfPID, PGID: selfPID, OSStartTime: selfStart + 7, LockKey: "k2"},
		{LeaseID: "dead", ServerID: "s3", TurnID: "t3", PID: fakePID, PGID: fakePID, OSStartTime: 42, LockKey: "k3"},
		{LeaseID: "zero-start", ServerID: "s4", PID: selfPID, PGID: selfPID, OSStartTime: 0, LockKey: "k4"},
		{LeaseID: "neg-pid", ServerID: "s5", PID: -5, PGID: -5, OSStartTime: 100, LockKey: "k5"},
	}
	dead := ReconcileLeases(leases)
	if len(dead) != 4 {
		t.Fatalf("expected 4 dead/reused leases, got %d: %+v", len(dead), dead)
	}
	wantIDs := []string{"reused", "dead", "zero-start", "neg-pid"}
	for i, want := range wantIDs {
		if dead[i].LeaseID != want {
			t.Fatalf("dead[%d].LeaseID = %q, want %q", i, dead[i].LeaseID, want)
		}
	}
}

func TestParseLinuxProcStat(t *testing.T) {
	// Normal sleeping process with spaces and nested ')' in comm (field 2).
	// Fields after ") ": 3=S 4=1 5=100 6=100 7=0 8=-1 9=4194304 10=1 11=0 12=0 13=0 14=5 15=2 16=0 17=0 18=20 19=0 20=1 21=0 22=987654
	raw := []byte("1234 (my (weird) proc) S 1 100 100 0 -1 4194304 1 0 0 0 5 2 0 0 20 0 1 0 987654 1000 100\n")
	st, start, err := parseLinuxProcStat(raw)
	if err != nil {
		t.Fatalf("parseLinuxProcStat: %v", err)
	}
	if st != 'S' || start != 987654 {
		t.Fatalf("got state=%q start=%d, want S/987654", st, start)
	}
	if !isLinuxStateAlive(st) {
		t.Fatalf("state S should be alive")
	}

	// EV-019: zombie ('Z') and dead ('X', 'x') states MUST be treated as NOT alive.
	for _, nonAlive := range []byte{'Z', 'X', 'x'} {
		if isLinuxStateAlive(nonAlive) {
			t.Fatalf("state %q must be treated as NOT alive", nonAlive)
		}
	}
	if !isLinuxStateAlive('R') {
		t.Fatalf("state R should be alive")
	}

	// Truncated / malformed inputs must fail closed.
	for _, bad := range [][]byte{
		[]byte(""),
		[]byte("1234 (incomplete"),
		[]byte("1234 (short) Z 1 2 3"),
		[]byte("1234 (badstart) S 1 100 100 0 -1 0 0 0 0 0 0 0 0 0 0 0 0 0 notanumber"),
	} {
		if _, _, err := parseLinuxProcStat(bad); err == nil {
			t.Fatalf("expected error for malformed stat %q", bad)
		}
	}
}

func TestReapChildValidation(t *testing.T) {
	if err := ReapChild(0); !errors.Is(err, ErrInvalidPID) {
		t.Fatalf("ReapChild(0) = %v, want ErrInvalidPID", err)
	}
	if err := ReapChild(-10); !errors.Is(err, ErrInvalidPID) {
		t.Fatalf("ReapChild(-10) = %v, want ErrInvalidPID", err)
	}
}

func TestKeyAndSpecValidation(t *testing.T) {
	pool := NewPool(PoolConfig{})
	if _, _, err := pool.Acquire(context.Background(), ServerKey{}, LaunchSpec{Binary: "/bin/true"}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey, got %v", err)
	}
	validKey := ServerKey{Dialect: "acp-v1", Provider: "agy", AccountID: "a", IsolationScope: "isolated:a"}
	if _, _, err := pool.Acquire(context.Background(), validKey, LaunchSpec{}); !errors.Is(err, ErrInvalidSpec) {
		t.Fatalf("expected ErrInvalidSpec, got %v", err)
	}
}
