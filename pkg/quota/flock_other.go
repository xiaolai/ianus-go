//go:build !(darwin || linux || freebsd || openbsd || netbsd || windows)

package quota

import (
	"context"
	"fmt"
	"io"
	"os"
)

// AcquireSharedLock fails closed on platforms without POSIX flock support.
func AcquireSharedLock(_ context.Context, _ string) (func(), error) {
	return nil, ErrLockUnsupported
}

// ReadRegularFileNoFollow reads a bounded regular file on non-unix platforms.
func ReadRegularFileNoFollow(path string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	fi, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %q", ErrSymlinkRefused, path)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %q", ErrNotRegularFile, path)
	}
	f, err := os.Open(path) //nolint:gosec // G304: caller-provided path validated above
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: %q", ErrFileTooLarge, path)
	}
	return data, nil
}
