//go:build windows

package account

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

const isolatedDirPerm = 0o700

// ensureDirNoFollow creates dir if absent and refuses symlinks or NTFS reparse
// points via FILE_FLAG_OPEN_REPARSE_POINT.
func ensureDirNoFollow(dir string) error {
	_, err := ensureDirNoFollowTracked(dir)
	return err
}

// ensureDirNoFollowTracked creates dir if absent, reports whether this call
// created it, and verifies via handle attributes that it is a real directory
// rather than a symlink or NTFS junction/reparse point.
func ensureDirNoFollowTracked(dir string) (bool, error) {
	created := false
	fi, err := os.Lstat(dir) //nolint:gosec // G703: verifying non-symlink directory before handle check.
	switch {
	case errors.Is(err, os.ErrNotExist):
		if mkErr := os.Mkdir(dir, isolatedDirPerm); mkErr != nil { //nolint:gosec // G703: creating isolated dir followed by reparse check.
			if !errors.Is(mkErr, os.ErrExist) {
				return false, fmt.Errorf("account: mkdir %q: %w", dir, mkErr)
			}
		} else {
			created = true
		}
	case err != nil:
		return false, fmt.Errorf("account: lstat %q: %w", dir, err)
	case fi.Mode()&os.ModeSymlink != 0:
		return false, fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
	case !fi.IsDir():
		return false, fmt.Errorf("%w: %q is not a directory", ErrInvalidInput, dir)
	}

	if err := inspectDirHandleNoFollow(dir, false); err != nil {
		return created, err
	}
	// NTFS does not enforce POSIX 0o700 via os.Chmod; best-effort only.
	_ = os.Chmod(dir, isolatedDirPerm) //nolint:gosec // G302: directory requires 0o700 owner search bit (best-effort on NTFS).
	return created, nil
}

// verifyDirNoFollow opens an existing directory with FILE_FLAG_OPEN_REPARSE_POINT
// and rejects symlinks, NTFS reparse points, and non-directories without
// mutating permissions or attributes.
func verifyDirNoFollow(dir string) error {
	return inspectDirHandleNoFollow(dir, true)
}

func inspectDirHandleNoFollow(dir string, nonDirAsSymlink bool) error {
	ptr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return fmt.Errorf("account: invalid dir path %q: %w", dir, err)
	}
	h, err := windows.CreateFile(
		ptr,
		windows.FILE_READ_ATTRIBUTES,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return fmt.Errorf("account: open dir %q: %w", dir, err)
	}
	defer func() { _ = windows.CloseHandle(h) }()

	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return fmt.Errorf("account: stat dir %q: %w", dir, err)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY == 0 {
		if nonDirAsSymlink {
			return fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
		}
		return fmt.Errorf("%w: %q is not a directory", ErrInvalidInput, dir)
	}
	return nil
}

func isReparsePath(clean string, fi os.FileInfo) (bool, error) {
	if fi.Mode()&os.ModeSymlink != 0 {
		return true, nil
	}
	ptr, err := windows.UTF16PtrFromString(clean)
	if err != nil {
		return false, fmt.Errorf("account: invalid path %q: %w", clean, err)
	}
	attrs, err := windows.GetFileAttributes(ptr)
	if err != nil {
		if errors.Is(err, windows.ERROR_FILE_NOT_FOUND) || errors.Is(err, windows.ERROR_PATH_NOT_FOUND) {
			return false, nil
		}
		return false, fmt.Errorf("account: get attributes %q: %w", clean, err)
	}
	return attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0, nil
}
