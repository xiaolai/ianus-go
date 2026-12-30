//go:build darwin || linux || freebsd || openbsd || netbsd

package account

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

const isolatedDirPerm = 0o700

// ensureDirNoFollow creates dir with mode 0o700 if absent, refuses symlinks
// atomically via O_NOFOLLOW|O_DIRECTORY, and tightens mode via fchmod on the
// opened descriptor (eliminating Lstat/Chmod TOCTOU races).
func ensureDirNoFollow(dir string) error {
	_, err := ensureDirNoFollowTracked(dir)
	return err
}

// ensureDirNoFollowTracked creates dir with mode 0o700 if absent, reports
// whether this call created it, refuses symlinks atomically via
// O_NOFOLLOW|O_DIRECTORY, and tightens mode via fchmod on the opened fd.
func ensureDirNoFollowTracked(dir string) (bool, error) {
	created := false
	fi, err := os.Lstat(dir) //nolint:gosec // G703: verifying non-symlink directory before O_NOFOLLOW open.
	switch {
	case errors.Is(err, os.ErrNotExist):
		if mkErr := os.Mkdir(dir, isolatedDirPerm); mkErr != nil { //nolint:gosec // G703: creating isolated 0o700 dir followed by O_NOFOLLOW open.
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

	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.ENOTDIR) {
			return false, fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
		}
		return created, fmt.Errorf("account: open dir %q: %w", dir, err)
	}
	defer func() { _ = syscall.Close(fd) }()

	if err := verifyFDNoFollow(fd, dir, true); err != nil {
		return created, err
	}
	return created, nil
}

// verifyDirNoFollow opens an existing directory with O_NOFOLLOW|O_DIRECTORY
// without mutating its mode (used for pre-existing parent dirs like HomeRoot).
func verifyDirNoFollow(dir string) error {
	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.ENOTDIR) {
			return fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
		}
		return fmt.Errorf("account: open dir %q: %w", dir, err)
	}
	defer func() { _ = syscall.Close(fd) }()
	return verifyFDNoFollow(fd, dir, false)
}

func verifyFDNoFollow(fd int, dir string, tighten bool) error {
	if !tighten {
		return nil
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return fmt.Errorf("account: fstat %q: %w", dir, err)
	}
	if st.Mode&0o777 != isolatedDirPerm {
		if err := syscall.Fchmod(fd, isolatedDirPerm); err != nil {
			return fmt.Errorf("account: fchmod %q: %w", dir, err)
		}
	}
	return nil
}

func isReparsePath(_ string, fi os.FileInfo) (bool, error) {
	return fi.Mode()&os.ModeSymlink != 0, nil
}
