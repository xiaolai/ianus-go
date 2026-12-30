package account

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// SwitchTx guards one active transactional switch under SharedSwitchLock.
type SwitchTx struct {
	mu              sync.Mutex
	lock            *SharedSwitchLock
	handle          fileLockHandle
	targetAccountID string
	phase           SwitchPhase
	snap            SwitchSnapshot
	applyAttempted  bool
	readbackFailed  bool
	closed          bool
}

// Phase returns the current transactional phase.
func (tx *SwitchTx) Phase() SwitchPhase {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.phase
}

// Snapshot captures pre-switch state before any mutation occurs.
func (tx *SwitchTx) Snapshot(ctx context.Context, fn func(context.Context) (SwitchSnapshot, error)) (SwitchSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return SwitchSnapshot{}, err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return SwitchSnapshot{}, ErrSwitchClosed
	}
	if tx.phase != SwitchPhaseBegun {
		return SwitchSnapshot{}, fmt.Errorf("%w: Snapshot requires phase=%s, got=%s", ErrSwitchOrder, SwitchPhaseBegun, tx.phase)
	}
	if fn == nil {
		return SwitchSnapshot{}, fmt.Errorf("%w: snapshot callback is nil", ErrInvalidInput)
	}
	snap, err := fn(ctx)
	if err != nil {
		return SwitchSnapshot{}, err
	}
	tx.snap = snap
	tx.phase = SwitchPhaseSnapshotted
	return snap, nil
}

// DrainCheck confirms no active turns/sessions remain on the shared slot.
func (tx *SwitchTx) DrainCheck(ctx context.Context, fn func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrSwitchClosed
	}
	if tx.phase != SwitchPhaseSnapshotted {
		return fmt.Errorf("%w: DrainCheck requires phase=%s, got=%s", ErrSwitchOrder, SwitchPhaseSnapshotted, tx.phase)
	}
	if fn == nil {
		return fmt.Errorf("%w: drain check callback is nil", ErrInvalidInput)
	}
	if err := fn(ctx); err != nil {
		return err
	}
	tx.phase = SwitchPhaseDrained
	return nil
}

// Apply mutates the shared slot after Snapshot and DrainCheck succeed.
func (tx *SwitchTx) Apply(ctx context.Context, fn func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrSwitchClosed
	}
	if tx.phase != SwitchPhaseDrained {
		return fmt.Errorf("%w: Apply requires phase=%s, got=%s", ErrSwitchOrder, SwitchPhaseDrained, tx.phase)
	}
	if fn == nil {
		return fmt.Errorf("%w: apply callback is nil", ErrInvalidInput)
	}
	tx.applyAttempted = true
	if err := fn(ctx); err != nil {
		return err
	}
	tx.phase = SwitchPhaseApplied
	return nil
}

// ReadbackVerify reads back the active slot digest and verifies it matches
// expectedDigest. Any error or mismatch marks the lock sticky Desynced.
func (tx *SwitchTx) ReadbackVerify(
	ctx context.Context,
	expectedDigest string,
	fn func(context.Context) (string, error),
) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return "", ErrSwitchClosed
	}
	if tx.phase != SwitchPhaseApplied {
		return "", fmt.Errorf("%w: ReadbackVerify requires phase=%s, got=%s", ErrSwitchOrder, SwitchPhaseApplied, tx.phase)
	}
	if fn == nil {
		return "", fmt.Errorf("%w: readback verify callback is nil", ErrInvalidInput)
	}
	got, err := fn(ctx)
	if err != nil {
		tx.readbackFailed = true
		tx.phase = SwitchPhaseDesynced
		reason := fmt.Sprintf("readback verify error for %s: %v", tx.targetAccountID, err)
		if mErr := tx.lock.markDesynced(tx.targetAccountID, reason); mErr != nil {
			return "", errors.Join(fmt.Errorf("%w: %w", ErrSwitchReadbackFailed, err), ErrSwitchDesynced, mErr)
		}
		return "", errors.Join(fmt.Errorf("%w: %w", ErrSwitchReadbackFailed, err), ErrSwitchDesynced)
	}
	if expectedDigest != "" && got != expectedDigest {
		tx.readbackFailed = true
		tx.phase = SwitchPhaseDesynced
		reason := fmt.Sprintf("readback digest mismatch for %s: got=%s want=%s", tx.targetAccountID, got, expectedDigest)
		if mErr := tx.lock.markDesynced(tx.targetAccountID, reason); mErr != nil {
			return got, errors.Join(fmt.Errorf("%w: %s", ErrSwitchReadbackFailed, reason), ErrSwitchDesynced, mErr)
		}
		return got, errors.Join(fmt.Errorf("%w: %s", ErrSwitchReadbackFailed, reason), ErrSwitchDesynced)
	}
	tx.phase = SwitchPhaseVerified
	return got, nil
}

// Commit finalizes a verified switch and releases the advisory file lock.
func (tx *SwitchTx) Commit(ctx context.Context, fn func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrSwitchClosed
	}
	if tx.readbackFailed || tx.phase != SwitchPhaseVerified {
		return fmt.Errorf("%w: Commit requires verified phase, got=%s", ErrSwitchOrder, tx.phase)
	}
	if fn != nil {
		if err := fn(ctx); err != nil {
			reason := fmt.Sprintf("commit failed after apply for %s: %v", tx.targetAccountID, err)
			mErr := tx.lock.markDesynced(tx.targetAccountID, reason)
			tx.phase = SwitchPhaseDesynced
			_ = tx.releaseLocked()
			return errors.Join(err, ErrSwitchDesynced, mErr)
		}
	}
	tx.phase = SwitchPhaseCommitted
	return tx.releaseLocked()
}

// Rollback restores the captured pre-switch snapshot and releases the lock.
// If rollback fails, sticky Desynced is persisted. If ReadbackVerify already
// failed, sticky Desynced remains active even when rollback succeeds.
func (tx *SwitchTx) Rollback(ctx context.Context, fn func(context.Context, SwitchSnapshot) error) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrSwitchClosed
	}
	if !tx.applyAttempted {
		tx.phase = SwitchPhaseAborted
		return tx.releaseLocked()
	}
	if fn == nil {
		reason := fmt.Sprintf("missing rollback callback for %s", tx.targetAccountID)
		mErr := tx.lock.markDesynced(tx.targetAccountID, reason)
		tx.phase = SwitchPhaseDesynced
		_ = tx.releaseLocked()
		return errors.Join(ErrSwitchRollbackFailed, ErrSwitchDesynced, mErr)
	}
	if err := fn(ctx, tx.snap); err != nil {
		reason := fmt.Sprintf("rollback failed for %s: %v", tx.targetAccountID, err)
		mErr := tx.lock.markDesynced(tx.targetAccountID, reason)
		tx.phase = SwitchPhaseDesynced
		_ = tx.releaseLocked()
		return errors.Join(fmt.Errorf("%w: %w", ErrSwitchRollbackFailed, err), ErrSwitchDesynced, mErr)
	}
	if tx.readbackFailed {
		tx.phase = SwitchPhaseDesynced
		return tx.releaseLocked()
	}
	tx.phase = SwitchPhaseRolledBack
	return tx.releaseLocked()
}

// Release releases the advisory file lock if still held. If Apply was called
// without Commit or Rollback, it fails closed by marking sticky Desynced.
func (tx *SwitchTx) Release() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return nil
	}
	var mErr error
	if tx.applyAttempted && tx.phase != SwitchPhaseCommitted && tx.phase != SwitchPhaseRolledBack {
		reason := fmt.Sprintf("switch transaction abandoned after apply for %s (phase=%s)", tx.targetAccountID, tx.phase)
		mErr = tx.lock.markDesynced(tx.targetAccountID, reason)
		tx.phase = SwitchPhaseDesynced
	} else if !tx.applyAttempted {
		tx.phase = SwitchPhaseAborted
	}
	return errors.Join(mErr, tx.releaseLocked())
}

func (tx *SwitchTx) releaseLocked() error {
	if tx.closed {
		return nil
	}
	tx.closed = true
	if tx.handle == nil {
		return nil
	}
	err := tx.handle.Release()
	tx.handle = nil
	return err
}
