package account

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	switchLockFilePerm = 0o600
	switchLockPollStep = 10 * time.Millisecond
)

// Error sentinels returned by SharedSwitchLock and SwitchTx operations.
var (
	ErrSwitchLockUnsupported = errors.New("account: advisory switch lock unsupported on this platform")
	ErrSwitchDesynced        = errors.New("account: shared auth slot is desynced and requires recovery")
	ErrSwitchOrder           = errors.New("account: invalid transactional switch phase order")
	ErrSwitchReadbackFailed  = errors.New("account: switch readback verification failed")
	ErrSwitchRollbackFailed  = errors.New("account: switch rollback failed")
	ErrSwitchClosed          = errors.New("account: switch transaction already closed")
)

// SwitchPhase tracks the current stage of a transactional shared-slot switch.
type SwitchPhase string

const (
	SwitchPhaseBegun       SwitchPhase = "begun"
	SwitchPhaseSnapshotted SwitchPhase = "snapshotted"
	SwitchPhaseDrained     SwitchPhase = "drained"
	SwitchPhaseApplied     SwitchPhase = "applied"
	SwitchPhaseVerified    SwitchPhase = "verified"
	SwitchPhaseCommitted   SwitchPhase = "committed"
	SwitchPhaseRolledBack  SwitchPhase = "rolled_back"
	SwitchPhaseDesynced    SwitchPhase = "desynced"
	SwitchPhaseAborted     SwitchPhase = "aborted"
)

// SwitchSnapshot holds pre-switch state captured prior to mutating the shared slot.
type SwitchSnapshot struct {
	AccountID string
	Digest    string
	Data      []byte
}

// SwitchPlan supplies callbacks for ExecuteSwitch.
type SwitchPlan struct {
	TargetAccountID string
	ExpectedDigest  string
	Snapshot        func(ctx context.Context) (SwitchSnapshot, error)
	DrainCheck      func(ctx context.Context) error
	Apply           func(ctx context.Context) error
	ReadbackVerify  func(ctx context.Context) (gotDigest string, err error)
	Commit          func(ctx context.Context) error
	Rollback        func(ctx context.Context, snap SwitchSnapshot) error
}

// SwitchReceipt records the outcome of ExecuteSwitch.
type SwitchReceipt struct {
	TargetAccountID string      `json:"target_account_id"`
	Phase           SwitchPhase `json:"phase"`
	PreviousAccount string      `json:"previous_account,omitempty"`
	VerifiedDigest  string      `json:"verified_digest,omitempty"`
	Desynced        bool        `json:"desynced"`
}

type desyncedMarker struct {
	Reason          string `json:"reason"`
	TargetAccountID string `json:"target_account_id,omitempty"`
	RecordedAt      string `json:"recorded_at"`
}

// SharedSwitchLock serializes mutations to a single shared host auth slot via
// an advisory OS file lock (0o600 file inside a 0o700 directory) and enforces a
// sticky persisted Desynced state on readback mismatch or rollback failure.
type SharedSwitchLock struct {
	lockPath     string
	desyncedPath string

	mu       sync.Mutex
	desynced bool
	reason   string
}

// NewSharedSwitchLock constructs a SharedSwitchLock backed by lockPath.
// It performs no filesystem mutations until BeginSwitch or ResetDesynced runs.
func NewSharedSwitchLock(lockPath string) (*SharedSwitchLock, error) {
	if lockPath == "" {
		return nil, fmt.Errorf("%w: lockPath must not be empty", ErrInvalidInput)
	}
	if hasUnsafeChars(lockPath) {
		return nil, fmt.Errorf("%w: unsafe characters in lockPath", ErrInvalidInput)
	}
	clean := filepath.Clean(lockPath)
	return &SharedSwitchLock{
		lockPath:     clean,
		desyncedPath: clean + ".desynced",
	}, nil
}

// LockPath returns the advisory lock file path.
func (l *SharedSwitchLock) LockPath() string { return l.lockPath }

// IsDesynced reports whether the lock is in sticky Desynced state (in-memory
// or persisted on disk by any process sharing this lockPath).
func (l *SharedSwitchLock) IsDesynced() (bool, string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.checkDesyncedLocked()
}

// BeginSwitch acquires the advisory file lock (respecting ctx cancellation)
// and rejects switches whenever sticky Desynced state is active.
func (l *SharedSwitchLock) BeginSwitch(ctx context.Context, targetAccountID string) (*SwitchTx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateAccountID(targetAccountID); err != nil {
		return nil, err
	}
	l.mu.Lock()
	if desynced, reason, err := l.checkDesyncedLocked(); err != nil {
		l.mu.Unlock()
		return nil, err
	} else if desynced {
		l.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrSwitchDesynced, reason)
	}
	l.mu.Unlock()

	handle, err := acquireAdvisoryFileLock(ctx, l.lockPath)
	if err != nil {
		return nil, err
	}

	// Re-check persisted marker after acquiring the cross-process lock to close TOCTOU.
	l.mu.Lock()
	if desynced, reason, err := l.checkDesyncedLocked(); err != nil {
		l.mu.Unlock()
		_ = handle.Release()
		return nil, err
	} else if desynced {
		l.mu.Unlock()
		_ = handle.Release()
		return nil, fmt.Errorf("%w: %s", ErrSwitchDesynced, reason)
	}
	l.mu.Unlock()

	return &SwitchTx{
		lock:            l,
		handle:          handle,
		targetAccountID: targetAccountID,
		phase:           SwitchPhaseBegun,
	}, nil
}

// ResetDesynced explicitly clears sticky Desynced state after acquiring the
// advisory lock and running verifyFn (when non-nil). If verifyFn fails,
// Desynced remains set.
func (l *SharedSwitchLock) ResetDesynced(ctx context.Context, reason string, verifyFn func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	handle, err := acquireAdvisoryFileLock(ctx, l.lockPath)
	if err != nil {
		return err
	}
	defer func() { _ = handle.Release() }()

	if verifyFn != nil {
		if err := verifyFn(ctx); err != nil {
			return fmt.Errorf("%w: recovery verification failed: %w", ErrSwitchDesynced, err)
		}
	}
	if err := rejectLeafSymlink(l.desyncedPath); err != nil {
		return err
	}
	if err := os.Remove(l.desyncedPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("account: remove desynced marker %q: %w", l.desyncedPath, err)
	}
	l.mu.Lock()
	l.desynced = false
	l.reason = ""
	l.mu.Unlock()
	_ = reason
	return nil
}

// ExecuteSwitch runs the full transactional protocol:
// BeginSwitch -> Snapshot -> DrainCheck -> Apply -> ReadbackVerify -> Commit / Rollback.
func (l *SharedSwitchLock) ExecuteSwitch(ctx context.Context, plan SwitchPlan) (SwitchReceipt, error) {
	rcpt := SwitchReceipt{TargetAccountID: plan.TargetAccountID}
	if plan.Snapshot == nil || plan.DrainCheck == nil || plan.Apply == nil ||
		plan.ReadbackVerify == nil || plan.Rollback == nil {
		return rcpt, fmt.Errorf("%w: snapshot, drain, apply, readback, and rollback callbacks are required", ErrInvalidInput)
	}
	tx, err := l.BeginSwitch(ctx, plan.TargetAccountID)
	if err != nil {
		if errors.Is(err, ErrSwitchDesynced) {
			rcpt.Phase = SwitchPhaseDesynced
			rcpt.Desynced = true
		}
		return rcpt, err
	}
	defer func() { _ = tx.Release() }()

	snap, err := tx.Snapshot(ctx, plan.Snapshot)
	if err != nil {
		relErr := tx.Release()
		rcpt.Phase = tx.Phase()
		if relErr != nil {
			return rcpt, errors.Join(err, relErr)
		}
		return rcpt, err
	}
	rcpt.PreviousAccount = snap.AccountID

	if err := tx.DrainCheck(ctx, plan.DrainCheck); err != nil {
		relErr := tx.Release()
		rcpt.Phase = tx.Phase()
		if relErr != nil {
			return rcpt, errors.Join(err, relErr)
		}
		return rcpt, err
	}

	if err := tx.Apply(ctx, plan.Apply); err != nil {
		rbErr := tx.Rollback(ctx, plan.Rollback)
		rcpt.Phase = tx.Phase()
		rcpt.Desynced = rcpt.Phase == SwitchPhaseDesynced
		if rbErr != nil {
			return rcpt, errors.Join(err, rbErr)
		}
		return rcpt, err
	}

	gotDigest, err := tx.ReadbackVerify(ctx, plan.ExpectedDigest, plan.ReadbackVerify)
	if err != nil {
		rbErr := tx.Rollback(ctx, plan.Rollback)
		rcpt.Phase = tx.Phase()
		rcpt.Desynced = true
		if rbErr != nil {
			return rcpt, errors.Join(err, rbErr)
		}
		return rcpt, err
	}
	rcpt.VerifiedDigest = gotDigest

	if err := tx.Commit(ctx, plan.Commit); err != nil {
		relErr := tx.Release()
		rcpt.Phase = tx.Phase()
		rcpt.Desynced = rcpt.Phase == SwitchPhaseDesynced
		if relErr != nil {
			return rcpt, errors.Join(err, relErr)
		}
		return rcpt, err
	}
	rcpt.Phase = SwitchPhaseCommitted
	return rcpt, nil
}

func (l *SharedSwitchLock) checkDesyncedLocked() (bool, string, error) {
	if l.desynced {
		return true, l.reason, nil
	}
	if err := rejectLeafSymlink(l.desyncedPath); err != nil {
		return true, "desynced marker symlink refused", err
	}
	raw, err := os.ReadFile(l.desyncedPath) //nolint:gosec // G703: configured lock marker path; leaf symlink rejected above.
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, "", nil
		}
		return true, fmt.Sprintf("unreadable desynced marker: %v", err), err
	}
	var m desyncedMarker
	if json.Unmarshal(raw, &m) != nil || m.Reason == "" {
		l.desynced = true
		l.reason = "corrupt desynced marker"
		return true, l.reason, nil //nolint:nilerr // Corrupt marker intentionally fails closed as Desynced.
	}
	l.desynced = true
	l.reason = m.Reason
	return true, m.Reason, nil
}

func (l *SharedSwitchLock) markDesynced(targetAccountID, reason string) error {
	l.mu.Lock()
	l.desynced = true
	l.reason = reason
	l.mu.Unlock()

	if err := ensureLockDir(filepath.Dir(l.desyncedPath)); err != nil {
		return err
	}
	if err := rejectLeafSymlink(l.desyncedPath); err != nil {
		return err
	}
	payload, err := json.Marshal(desyncedMarker{
		Reason:          reason,
		TargetAccountID: targetAccountID,
		RecordedAt:      time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return fmt.Errorf("account: marshal desynced marker: %w", err)
	}
	return writeFileAtomicPrivate(l.desyncedPath, payload)
}
