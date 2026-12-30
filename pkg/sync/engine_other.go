//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd && !windows

package sync

import (
	"fmt"
	"os"
)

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

func isReparsePath(_ string, fi os.FileInfo) (bool, error) {
	return fi.Mode()&os.ModeSymlink != 0, nil
}

func isDirEntryReparse(_ string, de os.DirEntry) (bool, error) {
	return de.Type()&os.ModeSymlink != 0, nil
}
