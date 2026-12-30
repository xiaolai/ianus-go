//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd && !windows

package account

import (
	"fmt"
	"os"
)

const isolatedDirPerm = 0o700

// ensureDirNoFollow fails closed on platforms lacking O_NOFOLLOW guarantees.
func ensureDirNoFollow(dir string) error {
	_, err := ensureDirNoFollowTracked(dir)
	return err
}

func ensureDirNoFollowTracked(dir string) (bool, error) {
	return false, fmt.Errorf("%w: O_NOFOLLOW directory enforcement unavailable for %q", ErrUnsupportedCapability, dir)
}

func verifyDirNoFollow(dir string) error {
	return fmt.Errorf("%w: O_NOFOLLOW directory enforcement unavailable for %q", ErrUnsupportedCapability, dir)
}

func isReparsePath(_ string, fi os.FileInfo) (bool, error) {
	return fi.Mode()&os.ModeSymlink != 0, nil
}
