//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd

package sync

import "fmt"

const (
	privateDirPerm  = 0o700
	privateFilePerm = 0o600
)

func verifyDirNoFollow(dir string) error {
	return fmt.Errorf("%w: %q", ErrUnsupportedPlatform, dir)
}

func ensureDirNoFollow(dir string, _ bool) error {
	return fmt.Errorf("%w: %q", ErrUnsupportedPlatform, dir)
}

func readRegularNoFollow(path string, _ int64) ([]byte, int64, bool, bool, error) {
	return nil, 0, false, false, fmt.Errorf("%w: %q", ErrUnsupportedPlatform, path)
}

func hashRegularNoFollow(path string) (string, bool, bool, error) {
	return "", false, false, fmt.Errorf("%w: %q", ErrUnsupportedPlatform, path)
}

func atomicWriteNoFollow(destPath string, _ []byte, _ string, _ bool, _ string, _ bool) error {
	return fmt.Errorf("%w: %q", ErrUnsupportedPlatform, destPath)
}
