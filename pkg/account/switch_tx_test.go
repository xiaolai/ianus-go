package account

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestExecuteSwitchCancelBetweenReadbackAndCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	lockPath := filepath.Join(t.TempDir(), "cancel-commit.lock")
	lock, err := NewSharedSwitchLock(lockPath)
	if err != nil {
		t.Fatalf("NewSharedSwitchLock: %v", err)
	}
	if lock.LockPath() != lockPath {
		t.Fatalf("LockPath() = %q, want %q", lock.LockPath(), lockPath)
	}

	commitCalled := false
	rcpt, err := lock.ExecuteSwitch(ctx, SwitchPlan{
		TargetAccountID: "acct-b",
		ExpectedDigest:  "digest-b",
		Snapshot: func(context.Context) (SwitchSnapshot, error) {
			return SwitchSnapshot{AccountID: "acct-a", Digest: "digest-a"}, nil
		},
		DrainCheck: func(context.Context) error { return nil },
		Apply:      func(context.Context) error { return nil },
		ReadbackVerify: func(context.Context) (string, error) {
			// Cancel context right after ReadbackVerify succeeds, before Commit.
			cancel()
			return "digest-b", nil
		},
		Commit: func(context.Context) error {
			commitCalled = true
			return nil
		},
		Rollback: func(context.Context, SwitchSnapshot) error { return nil },
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ExecuteSwitch err = %v, want context.Canceled", err)
	}
	if commitCalled {
		t.Fatal("Commit callback must not run after context cancellation")
	}
	if rcpt.Phase != SwitchPhaseDesynced {
		t.Fatalf("rcpt.Phase = %s, want %s", rcpt.Phase, SwitchPhaseDesynced)
	}
	if !rcpt.Desynced {
		t.Fatal("rcpt.Desynced = false, want true")
	}
	if desynced, _, dErr := lock.IsDesynced(); dErr != nil || !desynced {
		t.Fatalf("lock.IsDesynced() = (%v, %v), want (true, nil)", desynced, dErr)
	}

	// Lock file must already be released so ResetDesynced can acquire it immediately.
	if err := lock.ResetDesynced(context.Background(), "recovered", nil); err != nil {
		t.Fatalf("ResetDesynced after cancellation: %v", err)
	}
}

func TestSwitchLockValidationAndTxGuards(t *testing.T) {
	if _, err := NewSharedSwitchLock(""); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty lockPath err = %v, want ErrInvalidInput", err)
	}
	if _, err := NewSharedSwitchLock("bad\x00path"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NUL lockPath err = %v, want ErrInvalidInput", err)
	}

	ctx := context.Background()
	lockPath := filepath.Join(t.TempDir(), "guards.lock")
	lock, err := NewSharedSwitchLock(lockPath)
	if err != nil {
		t.Fatalf("NewSharedSwitchLock: %v", err)
	}

	// Missing required callbacks rejected before locking.
	if _, err := lock.ExecuteSwitch(ctx, SwitchPlan{TargetAccountID: "a"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("missing callbacks err = %v, want ErrInvalidInput", err)
	}

	// Corrupt desynced marker fails closed as Desynced.
	if err := os.WriteFile(lockPath+".desynced", []byte("{not-json"), 0o600); err != nil {
		t.Fatalf("write corrupt marker: %v", err)
	}
	if desynced, reason, err := lock.IsDesynced(); err != nil || !desynced || reason == "" {
		t.Fatalf("corrupt marker IsDesynced = (%v, %q, %v)", desynced, reason, err)
	}
	if err := lock.ResetDesynced(ctx, "clear", nil); err != nil {
		t.Fatalf("ResetDesynced: %v", err)
	}

	// Snapshot failure inside ExecuteSwitch aborts cleanly and releases lock.
	rcpt, err := lock.ExecuteSwitch(ctx, SwitchPlan{
		TargetAccountID: "acct-b",
		Snapshot:        func(context.Context) (SwitchSnapshot, error) { return SwitchSnapshot{}, errors.New("snap boom") },
		DrainCheck:      func(context.Context) error { return nil },
		Apply:           func(context.Context) error { return nil },
		ReadbackVerify:  func(context.Context) (string, error) { return "", nil },
		Rollback:        func(context.Context, SwitchSnapshot) error { return nil },
	})
	if err == nil || rcpt.Phase != SwitchPhaseAborted || rcpt.Desynced {
		t.Fatalf("snapshot fail = (%+v, %v)", rcpt, err)
	}

	// Commit callback error marks Desynced and sets rcpt.Desynced.
	rcpt, err = lock.ExecuteSwitch(ctx, SwitchPlan{
		TargetAccountID: "acct-b",
		ExpectedDigest:  "ok",
		Snapshot:        func(context.Context) (SwitchSnapshot, error) { return SwitchSnapshot{AccountID: "acct-a"}, nil },
		DrainCheck:      func(context.Context) error { return nil },
		Apply:           func(context.Context) error { return nil },
		ReadbackVerify:  func(context.Context) (string, error) { return "ok", nil },
		Commit:          func(context.Context) error { return errors.New("commit boom") },
		Rollback:        func(context.Context, SwitchSnapshot) error { return nil },
	})
	if !errors.Is(err, ErrSwitchDesynced) || rcpt.Phase != SwitchPhaseDesynced || !rcpt.Desynced {
		t.Fatalf("commit fail = (%+v, %v)", rcpt, err)
	}
	_ = lock.ResetDesynced(ctx, "clear", nil)

	// SwitchTx phase ordering, nil callbacks, and closed-tx errors.
	tx, err := lock.BeginSwitch(ctx, "acct-tx")
	if err != nil {
		t.Fatalf("BeginSwitch: %v", err)
	}
	if _, err := tx.Snapshot(ctx, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("nil snapshot cb err = %v", err)
	}
	if err := tx.DrainCheck(ctx, nil); !errors.Is(err, ErrSwitchOrder) {
		t.Fatalf("out-of-order DrainCheck err = %v", err)
	}
	if _, err := tx.ReadbackVerify(ctx, "x", nil); !errors.Is(err, ErrSwitchOrder) {
		t.Fatalf("out-of-order ReadbackVerify err = %v", err)
	}
	if err := tx.Commit(ctx, nil); !errors.Is(err, ErrSwitchOrder) {
		t.Fatalf("out-of-order Commit err = %v", err)
	}
	if _, err := tx.Snapshot(ctx, func(context.Context) (SwitchSnapshot, error) {
		return SwitchSnapshot{AccountID: "a"}, nil
	}); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := tx.DrainCheck(ctx, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("nil drain cb err = %v", err)
	}
	if err := tx.DrainCheck(ctx, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("DrainCheck: %v", err)
	}
	if err := tx.Apply(ctx, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("nil apply cb err = %v", err)
	}
	if err := tx.Apply(ctx, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, err := tx.ReadbackVerify(ctx, "", nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("nil readback cb err = %v", err)
	}
	if err := tx.Rollback(ctx, nil); !errors.Is(err, ErrSwitchRollbackFailed) {
		t.Fatalf("nil rollback cb err = %v", err)
	}
	// After Rollback closed tx, subsequent calls return ErrSwitchClosed.
	if _, err := tx.Snapshot(ctx, nil); !errors.Is(err, ErrSwitchClosed) {
		t.Fatalf("closed Snapshot err = %v", err)
	}
	if err := tx.DrainCheck(ctx, nil); !errors.Is(err, ErrSwitchClosed) {
		t.Fatalf("closed DrainCheck err = %v", err)
	}
	if err := tx.Apply(ctx, nil); !errors.Is(err, ErrSwitchClosed) {
		t.Fatalf("closed Apply err = %v", err)
	}
	if _, err := tx.ReadbackVerify(ctx, "", nil); !errors.Is(err, ErrSwitchClosed) {
		t.Fatalf("closed ReadbackVerify err = %v", err)
	}
	if err := tx.Commit(ctx, nil); !errors.Is(err, ErrSwitchClosed) {
		t.Fatalf("closed Commit err = %v", err)
	}
	if err := tx.Rollback(ctx, nil); !errors.Is(err, ErrSwitchClosed) {
		t.Fatalf("closed Rollback err = %v", err)
	}

	// Capabilities & Grok socket helpers coverage.
	if e := LookupModeCapability(ProviderCodex, "darwin", state.IsolationNative); e.Capability != CapSingleSlotNative {
		t.Fatalf("native cap = %s, want %s", e.Capability, CapSingleSlotNative)
	}
	if e := LookupCapability(ProviderCodex, "windows"); e.Status != StatusUnsupported {
		t.Fatalf("windows codex status = %s, want %s", e.Status, StatusUnsupported)
	}
	if e := LookupModeCapability(ProviderCodex, runtime.GOOS, state.IsolationMode(99)); e.Status != StatusUnsupported {
		t.Fatalf("bogus mode status = %s, want %s", e.Status, StatusUnsupported)
	}
	if e := LookupModeCapability("unknown", runtime.GOOS, state.IsolationIsolated); e.Status != StatusUnsupported {
		t.Fatalf("unknown provider status = %s, want %s", e.Status, StatusUnsupported)
	}
	if _, ok := DialectForProvider("unknown"); ok {
		t.Fatal("expected false dialect for unknown provider")
	}
	if got := AllCapabilitiesFor("unknown", runtime.GOOS); got != nil {
		t.Fatalf("expected nil capabilities, got %v", got)
	}
	if err := ValidateGrokSocketPath(""); !errors.Is(err, ErrSocketPathTooLong) {
		t.Fatalf("empty grok socket err = %v", err)
	}
	if err := ValidateGrokSocketPath("/" + strings.Repeat("a", MaxUnixSocketPathLen+10)); !errors.Is(err, ErrSocketPathTooLong) {
		t.Fatalf("long grok socket err = %v", err)
	}
	if runtime.GOOS != "windows" {
		if err := ValidateGrokSocketPath("/tmp/grok.sock"); err != nil {
			t.Fatalf("ValidateGrokSocketPath: %v", err)
		}
		fbDir := filepath.Join(t.TempDir(), "fb")
		if err := os.MkdirAll(fbDir, 0o700); err != nil {
			t.Fatalf("mkdir fbDir: %v", err)
		}
		if err := (ResolvedProfile{GrokLeaderSockDir: fbDir}).CleanupGrokSock(); err != nil {
			t.Fatalf("CleanupGrokSock: %v", err)
		}
		if err := (ResolvedProfile{}).CleanupGrokSock(); err != nil {
			t.Fatalf("empty CleanupGrokSock: %v", err)
		}
	}
}
