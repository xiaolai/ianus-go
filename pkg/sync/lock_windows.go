//go:build windows

package sync

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"golang.org/x/sys/windows"
)

const (
	syncLockPollInitial = 5 * time.Millisecond
	syncLockPollMax     = 25 * time.Millisecond
)

func syncLockPath(homeRoot string, provider account.Provider, accountID string) string {
	return filepath.Join(homeRoot, "run", fmt.Sprintf("sync-%s-%s.lock", provider, accountID))
}

func acquireSyncLock(ctx context.Context, homeRoot string, provider account.Provider, accountID string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lockPath := syncLockPath(homeRoot, provider, accountID)
	runDir := filepath.Dir(lockPath)
	if err := checkNoSymlinkSubtree(homeRoot, runDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(runDir, privateDirPerm); err != nil {
		return nil, fmt.Errorf("sync: mkdir lock dir %q: %w", runDir, err)
	}
	runPtr, err := windows.UTF16PtrFromString(runDir)
	if err != nil {
		return nil, fmt.Errorf("sync: lock dir path %q: %w", runDir, err)
	}
	if attrs, aErr := windows.GetFileAttributes(runPtr); aErr != nil {
		return nil, fmt.Errorf("sync: stat lock dir %q: %w", runDir, aErr)
	} else if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return nil, fmt.Errorf("%w: %q", ErrSymlinkRefused, runDir)
	}

	ptr, err := windows.UTF16PtrFromString(lockPath)
	if err != nil {
		return nil, fmt.Errorf("sync: lock path %q: %w", lockPath, err)
	}
	h, err := windows.CreateFile(
		ptr,
		windows.GENERIC_READ|windows.GENERIC_WRITE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
		nil,
		windows.OPEN_ALWAYS,
		windows.FILE_ATTRIBUTE_NORMAL|windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return nil, fmt.Errorf("sync: open lock %q: %w", lockPath, err)
	}
	keepOpen := false
	defer func() {
		if !keepOpen {
			_ = windows.CloseHandle(h)
		}
	}()

	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return nil, fmt.Errorf("sync: stat lock %q: %w", lockPath, err)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return nil, fmt.Errorf("%w: %q", ErrSymlinkRefused, lockPath)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		return nil, fmt.Errorf("%w: lock %q is not a regular file", ErrInvalidInput, lockPath)
	}

	var ov windows.Overlapped
	wait := syncLockPollInitial
	for {
		err := windows.LockFileEx(h, windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &ov)
		if err == nil {
			keepOpen = true
			return func() {
				var unlockOV windows.Overlapped
				_ = windows.UnlockFileEx(h, 0, 1, 0, &unlockOV)
				_ = windows.CloseHandle(h)
			}, nil
		}
		if !errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			return nil, fmt.Errorf("sync: LockFileEx %q: %w", lockPath, err)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		if wait < syncLockPollMax {
			wait = min(wait*2, syncLockPollMax)
		}
	}
}
