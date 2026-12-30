//go:build !unix && !windows

package account

import (
	"context"
	"fmt"
)

type fileLockHandle interface {
	Release() error
}

func ensureLockDir(dir string) error {
	return fmt.Errorf("%w: %q", ErrSwitchLockUnsupported, dir)
}

func acquireAdvisoryFileLock(_ context.Context, lockPath string) (fileLockHandle, error) {
	return nil, fmt.Errorf("%w: %q", ErrSwitchLockUnsupported, lockPath)
}

func writeFileAtomicPrivate(target string, _ []byte) error {
	return fmt.Errorf("%w: %q", ErrSwitchLockUnsupported, target)
}
