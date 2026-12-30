//go:build windows

package sync

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/windows"
)

const (
	privateDirPerm  = 0o700
	privateFilePerm = 0o600
)

func verifyDirNoFollow(dir string) error {
	ptr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return fmt.Errorf("sync: invalid dir path %q: %w", dir, err)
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
		return fmt.Errorf("sync: open dir %q: %w", dir, err)
	}
	defer func() { _ = windows.CloseHandle(h) }()

	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return fmt.Errorf("sync: stat dir %q: %w", dir, err)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY == 0 {
		return fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
	}
	return nil
}

func ensureDirNoFollow(dir string, _ bool) error {
	fi, err := os.Lstat(dir)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if mkErr := os.Mkdir(dir, privateDirPerm); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
			return fmt.Errorf("sync: mkdir %q: %w", dir, mkErr)
		}
	case err != nil:
		return fmt.Errorf("sync: lstat %q: %w", dir, err)
	case fi.Mode()&os.ModeSymlink != 0:
		return fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
	case !fi.IsDir():
		return fmt.Errorf("%w: %q is not a directory", ErrInvalidInput, dir)
	}
	return verifyDirNoFollow(dir)
}

func openNoFollowHandle(path string) (windows.Handle, windows.ByHandleFileInformation, error) {
	ptr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return windows.InvalidHandle, windows.ByHandleFileInformation{}, fmt.Errorf("sync: invalid path %q: %w", path, err)
	}
	h, err := windows.CreateFile(
		ptr,
		windows.GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return windows.InvalidHandle, windows.ByHandleFileInformation{}, err
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		_ = windows.CloseHandle(h)
		return windows.InvalidHandle, windows.ByHandleFileInformation{}, err
	}
	return h, info, nil
}

// readRegularNoFollow opens path without following symlinks or NTFS reparse
// points, rejects non-regular files (directories, pipes, devices), and reads
// up to maxBytes. Returns (data, size, tooLarge, nonRegular, err).
func readRegularNoFollow(path string, maxBytes int64) ([]byte, int64, bool, bool, error) {
	h, info, err := openNoFollowHandle(path)
	if err != nil {
		return nil, 0, false, false, err
	}
	f := os.NewFile(uintptr(h), path)
	defer func() { _ = f.Close() }()

	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return nil, 0, false, false, fmt.Errorf("%w: %q", ErrSymlinkRefused, path)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		return nil, 0, false, true, nil
	}
	if ft, ftErr := windows.GetFileType(h); ftErr != nil || ft != windows.FILE_TYPE_DISK {
		return nil, 0, false, true, nil
	}
	// #nosec G115 -- Windows file size is non-negative uint64 bounded below math.MaxInt64 on NTFS.
	size := int64((uint64(info.FileSizeHigh) << 32) | uint64(info.FileSizeLow))
	if size < 0 || size > maxBytes {
		return nil, size, true, false, nil
	}
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, 0, false, false, fmt.Errorf("sync: read %q: %w", path, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, int64(len(data)), true, false, nil
	}
	return data, int64(len(data)), false, false, nil
}

// hashRegularNoFollow hashes an existing regular destination file without
// loading it fully into memory or following symlinks/reparse points.
func hashRegularNoFollow(path string) (digest string, exists bool, nonRegular bool, err error) {
	h, info, err := openNoFollowHandle(path)
	if err != nil {
		if errors.Is(err, windows.ERROR_FILE_NOT_FOUND) || errors.Is(err, windows.ERROR_PATH_NOT_FOUND) {
			return "", false, false, nil
		}
		return "", true, false, fmt.Errorf("sync: open dest %q: %w", path, err)
	}
	f := os.NewFile(uintptr(h), path)
	defer func() { _ = f.Close() }()

	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return "", true, false, fmt.Errorf("%w: %q", ErrSymlinkRefused, path)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		return "", true, true, nil
	}
	if ft, ftErr := windows.GetFileType(h); ftErr != nil || ft != windows.FILE_TYPE_DISK {
		return "", true, true, nil
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, f); err != nil {
		return "", true, false, fmt.Errorf("sync: hash dest %q: %w", path, err)
	}
	return "sha256:" + hex.EncodeToString(hash.Sum(nil)), true, false, nil
}

// atomicWriteNoFollow stages data into a unique temp file inside
// filepath.Dir(destPath), verifies its SHA-256 via seek+readback, fsyncs it,
// and atomically publishes onto destPath (hard-link no-replace for new files
// when !force, re-hash + rename for replacements).
func atomicWriteNoFollow(destPath string, data []byte, expectedDigest string, destExists bool, plannedDestDigest string, force bool) error {
	dir := filepath.Dir(destPath)
	if err := verifyDirNoFollow(dir); err != nil {
		return err
	}
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Errorf("sync: rand staging suffix: %w", err)
	}
	tmpPath := filepath.Join(dir, ".ianus-stage-"+hex.EncodeToString(rnd[:])+".tmp")
	f, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, privateFilePerm) //nolint:gosec // G304: unique staging file inside verified dest dir.
	if err != nil {
		return fmt.Errorf("sync: create stage file %q: %w", tmpPath, err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = f.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("sync: write stage file %q: %w", tmpPath, err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("sync: seek stage file %q: %w", tmpPath, err)
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, f); err != nil {
		return fmt.Errorf("sync: verify stage file %q: %w", tmpPath, err)
	}
	if got := "sha256:" + hex.EncodeToString(hash.Sum(nil)); got != expectedDigest {
		return fmt.Errorf("sync: staged digest mismatch: got=%s want=%s", got, expectedDigest)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync: fsync stage file %q: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("sync: close stage file %q: %w", tmpPath, err)
	}
	cleanup = false
	if err := publishStagedNoFollow(tmpPath, destPath, destExists, plannedDestDigest, force); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func publishStagedNoFollow(tmpPath, destPath string, destExists bool, plannedDestDigest string, force bool) error {
	if !force && !destExists {
		if err := rejectDestReparse(destPath); err != nil {
			return err
		}
		if err := os.Link(tmpPath, destPath); err != nil {
			if errors.Is(err, os.ErrExist) {
				return fmt.Errorf("%w: destination %q created concurrently during sync", ErrConflict, destPath)
			}
			return fmt.Errorf("sync: link %q -> %q: %w", tmpPath, destPath, err)
		}
		_ = os.Remove(tmpPath)
		return nil
	}
	if !force && destExists {
		curDigest, curExists, curNonRegular, err := hashRegularNoFollow(destPath)
		if err != nil {
			return err
		}
		if curNonRegular {
			return fmt.Errorf("%w: destination %q is not a regular file", ErrInvalidInput, destPath)
		}
		if !curExists || curDigest != plannedDestDigest {
			return fmt.Errorf("%w: destination %q modified concurrently during sync", ErrConflict, destPath)
		}
	} else if err := rejectDestReparse(destPath); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return fmt.Errorf("sync: rename %q -> %q: %w", tmpPath, destPath, err)
	}
	return nil
}

func rejectDestReparse(path string) error {
	fi, err := os.Lstat(path) //nolint:gosec // G703: refusing symlink/reparse overwrite before rename.
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("sync: lstat dest %q: %w", path, err)
	}
	isLink, err := isReparsePath(path, fi)
	if err != nil {
		return err
	}
	if isLink {
		return fmt.Errorf("%w: %q", ErrSymlinkRefused, path)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%w: destination %q is not a regular file", ErrInvalidInput, path)
	}
	return nil
}

func isReparsePath(clean string, fi os.FileInfo) (bool, error) {
	if fi.Mode()&os.ModeSymlink != 0 {
		return true, nil
	}
	return hasReparsePointAttr(clean)
}

func isDirEntryReparse(absPath string, de os.DirEntry) (bool, error) {
	if de.Type()&os.ModeSymlink != 0 {
		return true, nil
	}
	return hasReparsePointAttr(absPath)
}

func hasReparsePointAttr(path string) (bool, error) {
	ptr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return false, fmt.Errorf("sync: invalid path %q: %w", path, err)
	}
	attrs, err := windows.GetFileAttributes(ptr)
	if err != nil {
		if errors.Is(err, windows.ERROR_FILE_NOT_FOUND) || errors.Is(err, windows.ERROR_PATH_NOT_FOUND) {
			return false, nil
		}
		return false, fmt.Errorf("sync: get attributes %q: %w", path, err)
	}
	return attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0, nil
}
