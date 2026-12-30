//go:build darwin || linux || freebsd || openbsd || netbsd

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
	"syscall"
	"time"
)

const (
	maxSharedLockWait       = 5 * time.Second
	sharedLockRetryInterval = 25 * time.Millisecond
	lockFilePerm            = 0o600
	lockDirPerm             = 0o700
)

// AcquireSharedLock acquires a non-blocking-retry POSIX LOCK_SH on path,
// bounded by min(ctx deadline, 5s). It creates missing parent directories
// (0o700), refuses symlinked parent dirs and symlinked lock paths via
// O_NOFOLLOW, opens mode 0o600, and rejects non-regular files.
func AcquireSharedLock(ctx context.Context, path string) (func(), error) {
	if path == "" || strings.ContainsRune(path, 0) {
		return nil, fmt.Errorf("quota: invalid lock path %q", path)
	}
	clean := filepath.Clean(path)
	if err := ensureLockParentDir(filepath.Dir(clean)); err != nil {
		return nil, err
	}

	fd, err := syscall.Open(clean, syscall.O_CREAT|syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, lockFilePerm)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, fmt.Errorf("%w: %q", ErrSymlinkRefused, clean)
		}
		if errors.Is(err, syscall.EISDIR) {
			return nil, fmt.Errorf("%w: %q", ErrNotRegularFile, clean)
		}
		return nil, fmt.Errorf("quota: open lock %q: %w", clean, err)
	}

	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		_ = syscall.Close(fd)
		return nil, fmt.Errorf("quota: fstat lock %q: %w", clean, err)
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG {
		_ = syscall.Close(fd)
		return nil, fmt.Errorf("%w: %q", ErrNotRegularFile, clean)
	}
	if st.Mode&0o777 != lockFilePerm {
		_ = syscall.Fchmod(fd, lockFilePerm)
	}

	deadline := time.Now().Add(maxSharedLockWait)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}

	for {
		err := syscall.Flock(fd, syscall.LOCK_SH|syscall.LOCK_NB)
		if err == nil {
			var once sync.Once
			unlock := func() {
				once.Do(func() {
					_ = syscall.Flock(fd, syscall.LOCK_UN)
					_ = syscall.Close(fd)
				})
			}
			return unlock, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			_ = syscall.Close(fd)
			return nil, fmt.Errorf("quota: flock %q: %w", clean, err)
		}
		if cErr := ctx.Err(); cErr != nil {
			_ = syscall.Close(fd)
			return nil, cErr
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			_ = syscall.Close(fd)
			return nil, fmt.Errorf("%w: %q", ErrLockTimeout, clean)
		}
		wait := sharedLockRetryInterval
		if rem < wait {
			wait = rem
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = syscall.Close(fd)
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func ensureLockParentDir(dir string) error {
	fi, err := os.Lstat(dir) //nolint:gosec // G703: validating lock parent directory against symlinks
	switch {
	case errors.Is(err, os.ErrNotExist):
		if mkErr := os.MkdirAll(dir, lockDirPerm); mkErr != nil {
			return fmt.Errorf("quota: mkdir lock dir %q: %w", dir, mkErr)
		}
	case err != nil:
		return fmt.Errorf("quota: lstat lock dir %q: %w", dir, err)
	case fi.Mode()&os.ModeSymlink != 0:
		return fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
	case !fi.IsDir():
		return fmt.Errorf("%w: %q is not a directory", ErrNotRegularFile, dir)
	}
	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.ENOTDIR) {
			return fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
		}
		return fmt.Errorf("quota: open lock dir %q: %w", dir, err)
	}
	_ = syscall.Close(fd)
	return nil
}

// ReadRegularFileNoFollow opens path with O_NOFOLLOW, verifies it is a regular
// file, and reads up to maxBytes bytes (failing with ErrFileTooLarge if larger).
func ReadRegularFileNoFollow(path string, maxBytes int64) ([]byte, error) {
	if path == "" || strings.ContainsRune(path, 0) {
		return nil, fmt.Errorf("quota: invalid file path %q", path)
	}
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	clean := filepath.Clean(path)
	// O_NONBLOCK prevents open(2) from blocking indefinitely on a FIFO before Fstat rejects it.
	fd, err := syscall.Open(clean, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, fmt.Errorf("%w: %q", ErrSymlinkRefused, clean)
		}
		return nil, err
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		_ = syscall.Close(fd)
		return nil, err
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG {
		_ = syscall.Close(fd)
		return nil, fmt.Errorf("%w: %q", ErrNotRegularFile, clean)
	}
	f := os.NewFile(uintptr(fd), clean)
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
