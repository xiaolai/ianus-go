// Package proc supervises warm, long-lived agent subprocesses with POSIX
// process-group teardown, (pid, os_start_time) liveness verification, a
// bounded redacted stderr ring buffer, and startup crash reconciliation.
package proc

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const (
	// DefaultStderrRingBytes bounds each server's circular stderr ring buffer.
	DefaultStderrRingBytes = 256 << 10 // 256 KiB
	// DefaultKillGrace is the SIGTERM-to-SIGKILL grace window on teardown.
	DefaultKillGrace = 3 * time.Second
	// DefaultMaxAttempts is the default crash restart budget when Backoff.MaxAttempts is zero.
	DefaultMaxAttempts uint64 = 3
	// crashCleanupGrace bounds orphan cleanup when a leader crashes unexpectedly.
	crashCleanupGrace = 250 * time.Millisecond

	// Lease status values persisted via LeaseStore.
	LeaseStatusActive   = "active"
	LeaseStatusReleased = "released"
	LeaseStatusLost     = "lost"
)

// Error sentinels returned by pkg/proc operations.
var (
	ErrInvalidKey          = errors.New("proc: invalid server key")
	ErrInvalidSpec         = errors.New("proc: invalid launch spec")
	ErrInvalidPID          = errors.New("proc: invalid process id")
	ErrPoolClosed          = errors.New("proc: pool closed")
	ErrServerStopped       = errors.New("proc: server stopped")
	ErrServerRestarting    = errors.New("proc: server backing off before restart")
	ErrPlatformUnsupported = errors.New("proc: platform liveness unsupported")
)

// ServerKey uniquely identifies a warm long-lived server in Pool.
// Provider is a plain string so pkg/proc stays decoupled from pkg/account.
type ServerKey struct {
	Dialect        string
	Provider       string
	AccountID      string
	IsolationScope string // "isolated:<id>" or "native:<provider>"
}

// PoolKey aliases ServerKey to match ARCHITECTURE_V01.md naming.
type PoolKey = ServerKey

// String returns a readable identifier for k.
func (k ServerKey) String() string {
	return fmt.Sprintf("%s/%s/%s/%s", k.Dialect, k.Provider, k.AccountID, k.IsolationScope)
}

func (k ServerKey) validate() error {
	if k.Dialect == "" || k.Provider == "" || k.AccountID == "" || k.IsolationScope == "" {
		return fmt.Errorf("%w: dialect, provider, account_id, and isolation_scope are required", ErrInvalidKey)
	}
	return nil
}

// LaunchSpec specifies the subprocess command and explicit scrubbed environment.
// Env is never inherited from the parent process: a nil Env launches with an
// empty environment slice.
type LaunchSpec struct {
	Binary string
	Args   []string
	Env    []string
	Dir    string
}

func (s LaunchSpec) validate() error {
	if s.Binary == "" {
		return fmt.Errorf("%w: binary path is required", ErrInvalidSpec)
	}
	return nil
}

// ProcessIdentity records OS identity sufficient to detect PID reuse.
type ProcessIdentity struct {
	PID         int
	PGID        int
	OSStartTime uint64
}

// Lease represents a persisted process lease passed to ReconcileLeases.
type Lease struct {
	LeaseID     string
	ServerID    string
	TurnID      string
	PID         int
	PGID        int
	OSStartTime uint64
	LockKey     string
}

// Identity returns the ProcessIdentity recorded on l.
func (l Lease) Identity() ProcessIdentity {
	return ProcessIdentity{
		PID:         l.PID,
		PGID:        l.PGID,
		OSStartTime: l.OSStartTime,
	}
}

// ExitInfo captures subprocess termination metadata.
type ExitInfo struct {
	Code   int
	Signal string
	Err    error
	At     time.Time
}

// LeaseStore persists server PIDs and active OS process leases.
// Implemented by *pkg/journal.Store via a thin adapter in pkg/runtime.
type LeaseStore interface {
	AcquireLease(ctx context.Context, serverID, turnID string, id ProcessIdentity, lockKey string) (string, error)
	ReleaseLease(ctx context.Context, leaseID string, status string) error
	UpdateServerPID(ctx context.Context, serverID string, id ProcessIdentity, st state.ServerState, attempts uint64, lastErr string) error
}

// RedactFunc scrubs dynamic operator-supplied secrets (e.g., BackendEnv tokens)
// before pkg/activity.RedactText / Redactor runs.
type RedactFunc func(string) string

// PoolConfig configures Pool lifecycle, teardown, redaction, and persistence hooks.
type PoolConfig struct {
	IDPrefix   string // optional server ID prefix (defaults to "srv")
	Backoff    state.BackoffPolicy
	KillGrace  time.Duration
	StderrCap  int // defaults to DefaultStderrRingBytes (256 KiB)
	Clock      state.Clock
	Redactor   *activity.Redactor
	RedactFunc RedactFunc
	LeaseStore LeaseStore
	OnState    func(serverID string, key ServerKey, dec state.ServerDecision, err error)
	OnStderr   func(serverID string, redactedLine string)
}

// ServerSnapshot is an immutable point-in-time view of a pooled server entry.
type ServerSnapshot struct {
	ServerID        string
	Key             ServerKey
	Identity        ProcessIdentity
	State           state.ServerState
	RestartAttempts uint64
	StartedAt       time.Time
	LastError       string
}

// ReconcileLeases checks recorded leases against live OS process identities
// and returns all dead, zombied, invalid, or PID-reused leases in input order.
// Callers (runtime/journal) seal in-flight turns as Lost and clear stale locks
// for the returned leases.
func ReconcileLeases(leases []Lease) []Lease {
	return reconcileLeasesWith(leases, IsSameProcessAlive)
}

func reconcileLeasesWith(leases []Lease, alive func(pid int, expectedStartTime uint64) bool) []Lease {
	var dead []Lease
	for _, l := range leases {
		if l.PID <= 0 || l.OSStartTime == 0 || alive == nil || !alive(l.PID, l.OSStartTime) {
			dead = append(dead, l)
		}
	}
	return dead
}

// IsProcessAlive reports whether pid is alive and matches expectedStartTime.
// It aliases IsSameProcessAlive to match ARCHITECTURE_V01.md naming.
func IsProcessAlive(pid int, expectedStartTime uint64) bool {
	return IsSameProcessAlive(pid, expectedStartTime)
}
