package account

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSwitchLockHelperProcess(t *testing.T) {
	lockPath := os.Getenv("IANUS_TEST_LOCK_PATH")
	holdMS := os.Getenv("IANUS_TEST_HOLD_MS")
	if lockPath == "" || os.Getenv("IANUS_TEST_LOCK_HELPER") != "1" {
		return
	}
	dur := 120 * time.Millisecond
	if holdMS != "" {
		if d, err := time.ParseDuration(holdMS); err == nil {
			dur = d
		}
	}
	lock, err := NewSharedSwitchLock(lockPath)
	if err != nil {
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	tx, err := lock.BeginSwitch(ctx, "proc-acct")
	if err != nil {
		os.Exit(3)
	}
	defer func() { _ = tx.Release() }()
	// Signal parent that lock is held by creating ready file if requested.
	if ready := os.Getenv("IANUS_TEST_READY_FILE"); ready != "" {
		_ = os.WriteFile(ready, []byte("locked"), 0o600) //nolint:gosec // G703: test-only helper IPC file inside t.TempDir().
	}
	time.Sleep(dur)
	os.Exit(0)
}

func TestSharedSwitchLockPermissionsAndHappyPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix permission test")
	}
	ctx := context.Background()
	lockDir := filepath.Join(t.TempDir(), "locks", "nested")
	lockPath := filepath.Join(lockDir, "codex.switch.lock")

	lock, err := NewSharedSwitchLock(lockPath)
	if err != nil {
		t.Fatalf("NewSharedSwitchLock: %v", err)
	}
	active := "acct-a"
	var events []string

	rcpt, err := lock.ExecuteSwitch(ctx, SwitchPlan{
		TargetAccountID: "acct-b",
		ExpectedDigest:  "digest:acct-b",
		Snapshot: func(context.Context) (SwitchSnapshot, error) {
			events = append(events, "snapshot")
			return SwitchSnapshot{AccountID: active, Digest: "digest:" + active, Data: []byte(active)}, nil
		},
		DrainCheck: func(context.Context) error {
			events = append(events, "drain")
			return nil
		},
		Apply: func(context.Context) error {
			events = append(events, "apply")
			active = "acct-b"
			return nil
		},
		ReadbackVerify: func(context.Context) (string, error) {
			events = append(events, "readback")
			return "digest:" + active, nil
		},
		Commit: func(context.Context) error {
			events = append(events, "commit")
			return nil
		},
		Rollback: func(_ context.Context, snap SwitchSnapshot) error {
			events = append(events, "rollback")
			active = string(snap.Data)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("ExecuteSwitch: %v", err)
	}
	if rcpt.Phase != SwitchPhaseCommitted || rcpt.Desynced || rcpt.PreviousAccount != "acct-a" || rcpt.VerifiedDigest != "digest:acct-b" {
		t.Fatalf("unexpected receipt: %+v", rcpt)
	}
	wantEvents := "snapshot,drain,apply,readback,commit"
	gotEvents := ""
	for i, e := range events {
		if i > 0 {
			gotEvents += ","
		}
		gotEvents += e
	}
	if gotEvents != wantEvents {
		t.Fatalf("events = %s, want %s", gotEvents, wantEvents)
	}

	if runtime.GOOS != "windows" {
		if fi, err := os.Stat(lockDir); err != nil || fi.Mode().Perm() != 0o700 {
			t.Fatalf("lockDir perm = %v (err=%v), want 0700", fi.Mode().Perm(), err)
		}
		if fi, err := os.Stat(lockPath); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("lockPath perm = %v (err=%v), want 0600", fi.Mode().Perm(), err)
		}
	}
}

func TestSharedSwitchLockDrainApplyRollbackAndStickyDesynced(t *testing.T) {
	ctx := context.Background()
	lockPath := filepath.Join(t.TempDir(), "codex.lock")
	lock, err := NewSharedSwitchLock(lockPath)
	if err != nil {
		t.Fatalf("NewSharedSwitchLock: %v", err)
	}

	// 1. DrainCheck failure aborts cleanly without calling Apply.
	active := "acct-a"
	applied := false
	rcpt, err := lock.ExecuteSwitch(ctx, SwitchPlan{
		TargetAccountID: "acct-b",
		ExpectedDigest:  "d:b",
		Snapshot: func(context.Context) (SwitchSnapshot, error) {
			return SwitchSnapshot{AccountID: active, Data: []byte(active)}, nil
		},
		DrainCheck: func(context.Context) error {
			return errors.New("turn in flight")
		},
		Apply: func(context.Context) error {
			applied = true
			return nil
		},
		ReadbackVerify: func(context.Context) (string, error) { return "d:b", nil },
		Rollback:       func(context.Context, SwitchSnapshot) error { return nil },
	})
	if err == nil || applied || rcpt.Desynced || rcpt.Phase != SwitchPhaseAborted {
		t.Fatalf("drain failure = (%+v, %v, applied=%v)", rcpt, err, applied)
	}

	// 2. Apply failure + successful rollback leaves lock healthy (NOT desynced).
	rcpt, err = lock.ExecuteSwitch(ctx, SwitchPlan{
		TargetAccountID: "acct-b",
		ExpectedDigest:  "d:b",
		Snapshot: func(context.Context) (SwitchSnapshot, error) {
			return SwitchSnapshot{AccountID: active, Data: []byte(active)}, nil
		},
		DrainCheck: func(context.Context) error { return nil },
		Apply: func(context.Context) error {
			active = "partial"
			return errors.New("write interrupted")
		},
		ReadbackVerify: func(context.Context) (string, error) { return "d:b", nil },
		Rollback: func(_ context.Context, snap SwitchSnapshot) error {
			active = string(snap.Data)
			return nil
		},
	})
	if err == nil || active != "acct-a" || rcpt.Desynced || rcpt.Phase != SwitchPhaseRolledBack {
		t.Fatalf("apply rollback = (%+v, active=%q, err=%v)", rcpt, active, err)
	}

	// 3. Readback mismatch triggers rollback AND sticky Desynced persisted across instances.
	rcpt, err = lock.ExecuteSwitch(ctx, SwitchPlan{
		TargetAccountID: "acct-b",
		ExpectedDigest:  "d:b",
		Snapshot: func(context.Context) (SwitchSnapshot, error) {
			return SwitchSnapshot{AccountID: active, Data: []byte(active)}, nil
		},
		DrainCheck: func(context.Context) error { return nil },
		Apply: func(context.Context) error {
			active = "acct-wrong"
			return nil
		},
		ReadbackVerify: func(context.Context) (string, error) {
			return "d:" + active, nil
		},
		Rollback: func(_ context.Context, snap SwitchSnapshot) error {
			active = string(snap.Data)
			return nil
		},
	})
	if !errors.Is(err, ErrSwitchReadbackFailed) || !errors.Is(err, ErrSwitchDesynced) || !rcpt.Desynced || active != "acct-a" {
		t.Fatalf("readback mismatch = (%+v, active=%q, err=%v)", rcpt, active, err)
	}

	// Brand-new lock instance pointing at the same path must refuse switches.
	reopened, err := NewSharedSwitchLock(lockPath)
	if err != nil {
		t.Fatalf("reopen lock: %v", err)
	}
	if _, err := reopened.BeginSwitch(ctx, "acct-c"); !errors.Is(err, ErrSwitchDesynced) {
		t.Fatalf("reopened BeginSwitch err = %v, want ErrSwitchDesynced", err)
	}
	if err := reopened.ResetDesynced(ctx, "bad", func(context.Context) error {
		return errors.New("still corrupted")
	}); !errors.Is(err, ErrSwitchDesynced) {
		t.Fatalf("failed recovery err = %v, want ErrSwitchDesynced", err)
	}
	if err := reopened.ResetDesynced(ctx, "operator verified", func(context.Context) error {
		return nil
	}); err != nil {
		t.Fatalf("ResetDesynced: %v", err)
	}
	if desynced, _, err := reopened.IsDesynced(); err != nil || desynced {
		t.Fatalf("IsDesynced after reset = (%v, %v)", desynced, err)
	}

	// 4. Rollback failure marks sticky Desynced.
	rcpt, err = reopened.ExecuteSwitch(ctx, SwitchPlan{
		TargetAccountID: "acct-c",
		ExpectedDigest:  "d:c",
		Snapshot: func(context.Context) (SwitchSnapshot, error) {
			return SwitchSnapshot{AccountID: active, Data: []byte(active)}, nil
		},
		DrainCheck: func(context.Context) error { return nil },
		Apply:      func(context.Context) error { return errors.New("apply boom") },
		ReadbackVerify: func(context.Context) (string, error) {
			return "d:c", nil
		},
		Rollback: func(context.Context, SwitchSnapshot) error {
			return errors.New("restore boom")
		},
	})
	if !errors.Is(err, ErrSwitchRollbackFailed) || !errors.Is(err, ErrSwitchDesynced) || !rcpt.Desynced {
		t.Fatalf("rollback failure = (%+v, %v)", rcpt, err)
	}
	if _, err := reopened.BeginSwitch(ctx, "acct-d"); !errors.Is(err, ErrSwitchDesynced) {
		t.Fatalf("BeginSwitch after rollback fail err = %v, want ErrSwitchDesynced", err)
	}
}

func TestSharedSwitchLockGoroutineAndProcessContention(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "shared.lock")
	lock, err := NewSharedSwitchLock(lockPath)
	if err != nil {
		t.Fatalf("NewSharedSwitchLock: %v", err)
	}

	// Phase ordering guard and abandoned post-apply Release marks Desynced.
	tx, err := lock.BeginSwitch(ctx, "acct-order")
	if err != nil {
		t.Fatalf("BeginSwitch: %v", err)
	}
	if err := tx.Apply(ctx, func(context.Context) error { return nil }); !errors.Is(err, ErrSwitchOrder) {
		t.Fatalf("out-of-order Apply err = %v, want ErrSwitchOrder", err)
	}
	if err := tx.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// Concurrent goroutines must serialize exclusively.
	var (
		inCS  atomic.Int32
		maxCS atomic.Int32
		wg    sync.WaitGroup
	)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			gCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			gtx, err := lock.BeginSwitch(gCtx, "acct-g")
			if err != nil {
				t.Errorf("concurrent BeginSwitch: %v", err)
				return
			}
			cur := inCS.Add(1)
			for {
				prev := maxCS.Load()
				if cur <= prev || maxCS.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			inCS.Add(-1)
			_ = gtx.Release()
		}()
	}
	wg.Wait()
	if maxCS.Load() != 1 {
		t.Fatalf("max concurrent critical section holders = %d, want 1", maxCS.Load())
	}

	// Real multi-process contention via subprocess re-exec.
	readyFile := filepath.Join(dir, "ready")
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmd := exec.Command(exe, "-test.run=^TestSwitchLockHelperProcess$") //nolint:gosec // Re-execs current test binary.
	cmd.Env = append(os.Environ(),
		"IANUS_TEST_LOCK_HELPER=1",
		"IANUS_TEST_LOCK_PATH="+lockPath,
		"IANUS_TEST_READY_FILE="+readyFile,
		"IANUS_TEST_HOLD_MS=250ms",
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper process: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancel()
	if _, err := lock.BeginSwitch(shortCtx, "acct-blocked"); !errors.Is(err, context.DeadlineExceeded) {
		_ = cmd.Wait()
		t.Fatalf("BeginSwitch while child holds lock err = %v, want DeadlineExceeded", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("helper process wait: %v", err)
	}
	// After child exits, lock acquisition succeeds immediately.
	txAfter, err := lock.BeginSwitch(ctx, "acct-after")
	if err != nil {
		t.Fatalf("BeginSwitch after child exit: %v", err)
	}
	_ = txAfter.Release()

	// Symlink lock path must be refused.
	if runtime.GOOS != "windows" {
		target := filepath.Join(dir, "real-lock")
		_ = os.WriteFile(target, nil, 0o600)
		link := filepath.Join(dir, "link.lock")
		if err := os.Symlink(target, link); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		symLock, _ := NewSharedSwitchLock(link)
		if _, err := symLock.BeginSwitch(ctx, "acct-sym"); !errors.Is(err, ErrSymlinkRefused) {
			t.Fatalf("symlink lock err = %v, want ErrSymlinkRefused", err)
		}
	}
}

func TestSharedSwitchLockAbandonedApplyMarksDesynced(t *testing.T) {
	ctx := context.Background()
	lockPath := filepath.Join(t.TempDir(), "abandon.lock")
	lock, err := NewSharedSwitchLock(lockPath)
	if err != nil {
		t.Fatalf("NewSharedSwitchLock: %v", err)
	}
	tx, err := lock.BeginSwitch(ctx, "acct-x")
	if err != nil {
		t.Fatalf("BeginSwitch: %v", err)
	}
	if _, err := tx.Snapshot(ctx, func(context.Context) (SwitchSnapshot, error) {
		return SwitchSnapshot{AccountID: "a"}, nil
	}); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := tx.DrainCheck(ctx, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("DrainCheck: %v", err)
	}
	if err := tx.Apply(ctx, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	// Abandon without Commit or Rollback.
	if err := tx.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if desynced, _, err := lock.IsDesynced(); err != nil || !desynced {
		t.Fatalf("abandoned post-apply should set Desynced, got (%v, %v)", desynced, err)
	}
}
