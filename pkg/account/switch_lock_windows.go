//go:build windows

package account

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
	"unsafe"
)

const (
	lockfileFailImmediately = 0x00000001
	lockfileExclusiveLock   = 0x00000002
	errLockViolation        = syscall.Errno(33) // ERROR_LOCK_VIOLATION
)

var (
	modKernel32      = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = modKernel32.NewProc("LockFileEx")
	procUnlockFileEx = modKernel32.NewProc("UnlockFileEx")
)

type fileLockHandle interface {
	Release() error
}

type windowsFileLock struct {
	file *os.File
}

func (w *windowsFileLock) Release() error {
	if w == nil || w.file == nil {
		return nil
	}
	f := w.file
	w.file = nil
	var ov syscall.Overlapped
	r1, _, callErr := procUnlockFileEx.Call(
		f.Fd(),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&ov)), //nolint:gosec // G103: Win32 UnlockFileEx requires *syscall.Overlapped.
	)
	var uErr error
	if r1 == 0 {
		uErr = fmt.Errorf("account: UnlockFileEx: %w", callErr)
	}
	return errors.Join(uErr, f.Close())
}

func ensureLockDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil { //nolint:gosec // G703: caller-configured lock dir path.
		return fmt.Errorf("account: mkdir lock dir %q: %w", dir, err)
	}
	return nil
}

func acquireAdvisoryFileLock(ctx context.Context, lockPath string) (fileLockHandle, error) {
	dir := filepath.Dir(lockPath)
	if err := ensureLockDir(dir); err != nil {
		return nil, err
	}
	if err := rejectLeafSymlink(lockPath); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, switchLockFilePerm) //nolint:gosec // Caller-configured lock path.
	if err != nil {
		return nil, fmt.Errorf("account: open switch lock %q: %w", lockPath, err)
	}
	for {
		var ov syscall.Overlapped
		r1, _, callErr := procLockFileEx.Call(
			f.Fd(),
			lockfileExclusiveLock|lockfileFailImmediately,
			0,
			1,
			0,
			uintptr(unsafe.Pointer(&ov)), //nolint:gosec // G103: Win32 LockFileEx requires *syscall.Overlapped.
		)
		if r1 != 0 {
			return &windowsFileLock{file: f}, nil
		}
		if !errors.Is(callErr, errLockViolation) {
			_ = f.Close()
			return nil, fmt.Errorf("account: LockFileEx %q: %w", lockPath, callErr)
		}
		timer := time.NewTimer(switchLockPollStep)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = f.Close()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func writeFileAtomicPrivate(target string, data []byte) error {
	dir := filepath.Dir(target)
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Errorf("account: rand marker suffix: %w", err)
	}
	tmp := filepath.Join(dir, ".ianus-lock-state-"+hex.EncodeToString(rnd[:])+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_RDWR, switchLockFilePerm) //nolint:gosec // Staging path in lock dir.
	if err != nil {
		return fmt.Errorf("account: create marker temp %q: %w", tmp, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp) //nolint:gosec // G703: cleaning up staging file created in lock dir.
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp) //nolint:gosec // G703: cleaning up staging file created in lock dir.
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp) //nolint:gosec // G703: cleaning up staging file created in lock dir.
		return err
	}
	if err := os.Rename(tmp, target); err != nil { //nolint:gosec // G703: atomic marker replace within lock dir.
		_ = os.Remove(tmp) //nolint:gosec // G703: cleaning up staging file created in lock dir.
		return err
	}
	return nil
}
