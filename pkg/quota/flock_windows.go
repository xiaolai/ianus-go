//go:build windows

package quota

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/windows"
)

const (
	maxSharedLockWait       = 5 * time.Second
	sharedLockRetryInterval = 25 * time.Millisecond
	lockDirPerm             = 0o700
	shareRW                 = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE
	shareRWD                = shareRW | windows.FILE_SHARE_DELETE
	noFollowDirFlags        = windows.FILE_FLAG_BACKUP_SEMANTICS | windows.FILE_FLAG_OPEN_REPARSE_POINT
)

// AcquireSharedLock acquires a Win32 shared LockFileEx lock bounded by min(ctx, 5s),
// creating parent dirs and refusing reparse points or non-regular files.
func AcquireSharedLock(ctx context.Context, path string) (func(), error) {
	if path == "" || strings.ContainsRune(path, 0) {
		return nil, fmt.Errorf("quota: invalid lock path %q", path)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ensureLockParentDir(filepath.Dir(filepath.Clean(path))); err != nil {
		return nil, err
	}
	clean, h, err := openNoFollow(path, windows.GENERIC_READ|windows.GENERIC_WRITE, shareRW,
		windows.OPEN_ALWAYS, windows.FILE_ATTRIBUTE_NORMAL|windows.FILE_FLAG_OPEN_REPARSE_POINT)
	if err != nil {
		return nil, fmt.Errorf("quota: open lock %q: %w", path, err)
	}
	if err := checkHandle(h, clean, false); err != nil {
		_ = windows.CloseHandle(h)
		return nil, err
	}
	deadline := time.Now().Add(maxSharedLockWait)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	var ol windows.Overlapped
	for {
		err := windows.LockFileEx(h, windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &ol)
		if err == nil {
			var once sync.Once
			return func() {
				once.Do(func() {
					var uol windows.Overlapped
					_ = windows.UnlockFileEx(h, 0, 1, 0, &uol)
					_ = windows.CloseHandle(h)
				})
			}, nil
		}
		if !errors.Is(err, windows.ERROR_LOCK_VIOLATION) && !errors.Is(err, windows.ERROR_IO_PENDING) {
			_ = windows.CloseHandle(h)
			return nil, fmt.Errorf("quota: LockFileEx %q: %w", clean, err)
		}
		if cErr := ctx.Err(); cErr != nil {
			_ = windows.CloseHandle(h)
			return nil, cErr
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			_ = windows.CloseHandle(h)
			return nil, fmt.Errorf("%w: %q", ErrLockTimeout, clean)
		}
		timer := time.NewTimer(min(rem, sharedLockRetryInterval))
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = windows.CloseHandle(h)
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func openNoFollow(path string, access, share, disp, flags uint32) (string, windows.Handle, error) {
	if path == "" || strings.ContainsRune(path, 0) {
		return "", windows.InvalidHandle, fmt.Errorf("quota: invalid path %q", path)
	}
	clean := filepath.Clean(path)
	ptr, err := windows.UTF16PtrFromString(clean)
	if err != nil {
		return "", windows.InvalidHandle, fmt.Errorf("quota: invalid path %q: %w", clean, err)
	}
	h, err := windows.CreateFile(ptr, access, share, nil, disp, flags, 0)
	return clean, h, err
}

func checkHandle(h windows.Handle, clean string, wantDir bool) error {
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return fmt.Errorf("quota: stat %q: %w", clean, err)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return fmt.Errorf("%w: %q", ErrSymlinkRefused, clean)
	}
	if wantDir != (info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0) {
		return fmt.Errorf("%w: %q", ErrNotRegularFile, clean)
	}
	if !wantDir {
		if ft, err := windows.GetFileType(h); err != nil || ft != windows.FILE_TYPE_DISK {
			return fmt.Errorf("%w: %q", ErrNotRegularFile, clean)
		}
	}
	return nil
}

func ensureLockParentDir(dir string) error {
	clean := filepath.Clean(dir)
	vol := filepath.VolumeName(clean)
	rest := strings.TrimPrefix(clean, vol)
	rooted := len(rest) > 0 && (rest[0] == '\\' || rest[0] == '/')
	cur, checked := vol, false
	if rooted {
		cur, checked = cur+string(filepath.Separator), true
		if err := ensureSingleDirNoReparse(cur); err != nil {
			return err
		}
	}
	for _, part := range strings.FieldsFunc(rest, func(r rune) bool { return r == '\\' || r == '/' }) {
		if part == "." {
			continue
		}
		if cur == "" {
			cur = part
		} else if (cur == vol && !rooted) || strings.HasSuffix(cur, `\`) || strings.HasSuffix(cur, `/`) {
			cur += part
		} else {
			cur = filepath.Join(cur, part)
		}
		if err := ensureSingleDirNoReparse(cur); err != nil {
			return err
		}
		checked = true
	}
	if !checked && cur == "" {
		return ensureSingleDirNoReparse(".")
	}
	if !checked {
		return ensureSingleDirNoReparse(cur)
	}
	return nil
}

func ensureSingleDirNoReparse(dir string) error {
	clean, h, err := openNoFollow(dir, windows.FILE_READ_ATTRIBUTES, shareRWD, windows.OPEN_EXISTING, noFollowDirFlags)
	if errors.Is(err, windows.ERROR_FILE_NOT_FOUND) || errors.Is(err, windows.ERROR_PATH_NOT_FOUND) {
		if mkErr := os.Mkdir(dir, lockDirPerm); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
			return fmt.Errorf("quota: mkdir lock dir %q: %w", dir, mkErr)
		}
		clean, h, err = openNoFollow(dir, windows.FILE_READ_ATTRIBUTES, shareRWD, windows.OPEN_EXISTING, noFollowDirFlags)
	}
	if err != nil {
		return fmt.Errorf("quota: open lock dir %q: %w", dir, err)
	}
	defer func() { _ = windows.CloseHandle(h) }()
	return checkHandle(h, clean, true)
}

// ReadRegularFileNoFollow opens path without following reparse points and reads up to maxBytes.
func ReadRegularFileNoFollow(path string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	clean, h, err := openNoFollow(path, windows.GENERIC_READ, shareRWD, windows.OPEN_EXISTING, noFollowDirFlags)
	if err != nil {
		return nil, err
	}
	if err := checkHandle(h, clean, false); err != nil {
		_ = windows.CloseHandle(h)
		return nil, err
	}
	f := os.NewFile(uintptr(h), clean)
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: %q", ErrFileTooLarge, clean)
	}
	return data, nil
}
