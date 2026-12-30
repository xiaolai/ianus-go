//go:build darwin || linux || freebsd || openbsd || netbsd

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
	"syscall"
)

const (
	privateDirPerm  = 0o700
	privateFilePerm = 0o600
)

func verifyDirNoFollow(dir string) error {
	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.ENOTDIR) {
			return fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
		}
		return fmt.Errorf("sync: open dir %q: %w", dir, err)
	}
	return syscall.Close(fd)
}

func ensureDirNoFollow(dir string, tighten bool) error {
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

	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.ENOTDIR) {
			return fmt.Errorf("%w: %q", ErrSymlinkRefused, dir)
		}
		return fmt.Errorf("sync: open dir %q: %w", dir, err)
	}
	defer func() { _ = syscall.Close(fd) }()

	if tighten {
		var st syscall.Stat_t
		if err := syscall.Fstat(fd, &st); err != nil {
			return fmt.Errorf("sync: fstat dir %q: %w", dir, err)
		}
		if st.Mode&0o777 != privateDirPerm {
			if err := syscall.Fchmod(fd, privateDirPerm); err != nil {
				return fmt.Errorf("sync: fchmod dir %q: %w", dir, err)
			}
		}
	}
	return nil
}

// readRegularNoFollow opens path without following symlinks, rejects
// non-regular files (FIFO, socket, device, dir), and reads up to maxBytes.
// Returns (data, size, tooLarge, nonRegular, err).
func readRegularNoFollow(path string, maxBytes int64) ([]byte, int64, bool, bool, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, 0, false, false, fmt.Errorf("%w: %q", ErrSymlinkRefused, path)
		}
		return nil, 0, false, false, err
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { _ = f.Close() }()

	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return nil, 0, false, false, fmt.Errorf("sync: fstat %q: %w", path, err)
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return nil, 0, false, true, nil
	}
	if st.Size > maxBytes {
		return nil, st.Size, true, false, nil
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
// loading it fully into memory or following symlinks.
func hashRegularNoFollow(path string) (digest string, exists bool, nonRegular bool, err error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, syscall.ENOENT) {
			return "", false, false, nil
		}
		if errors.Is(err, syscall.ELOOP) {
			return "", true, false, fmt.Errorf("%w: %q", ErrSymlinkRefused, path)
		}
		return "", true, false, fmt.Errorf("sync: open dest %q: %w", path, err)
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { _ = f.Close() }()

	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return "", true, false, fmt.Errorf("sync: fstat dest %q: %w", path, err)
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return "", true, true, nil
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", true, false, fmt.Errorf("sync: hash dest %q: %w", path, err)
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), true, false, nil
}

// atomicWriteNoFollow stages data into a unique 0o600 temp file inside
// filepath.Dir(destPath), verifies its SHA-256 via seek+readback on the open
// descriptor, fsyncs the file, atomically publishes onto destPath (re-hashing
// existing files or using link-based no-replace for new files when !force), and
// fsyncs the parent directory.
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
	fd, err := syscall.Open(tmpPath, syscall.O_RDWR|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW, privateFilePerm)
	if err != nil {
		return fmt.Errorf("sync: create stage file %q: %w", tmpPath, err)
	}
	f := os.NewFile(uintptr(fd), tmpPath)
	cleanup := true
	defer func() {
		if cleanup {
			_ = f.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if err := syscall.Fchmod(fd, privateFilePerm); err != nil {
		return fmt.Errorf("sync: fchmod stage file %q: %w", tmpPath, err)
	}
	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("sync: write stage file %q: %w", tmpPath, err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("sync: seek stage file %q: %w", tmpPath, err)
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return fmt.Errorf("sync: verify stage file %q: %w", tmpPath, err)
	}
	if got := "sha256:" + hex.EncodeToString(h.Sum(nil)); got != expectedDigest {
		return fmt.Errorf("sync: staged digest mismatch: got=%s want=%s", got, expectedDigest)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync: fsync stage file %q: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("sync: close stage file %q: %w", tmpPath, err)
	}
	// Avoid double close in defer while still cleaning up if publish fails.
	cleanup = false
	if err := publishStagedNoFollow(tmpPath, destPath, destExists, plannedDestDigest, force); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	syncDirBestEffort(dir)
	return nil
}

func publishStagedNoFollow(tmpPath, destPath string, destExists bool, plannedDestDigest string, force bool) error {
	if !force && !destExists {
		if err := rejectDestSymlink(destPath); err != nil {
			return err
		}
		if err := os.Link(tmpPath, destPath); err != nil {
			if errors.Is(err, os.ErrExist) || errors.Is(err, syscall.EEXIST) {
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
	} else if err := rejectDestSymlink(destPath); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return fmt.Errorf("sync: rename %q -> %q: %w", tmpPath, destPath, err)
	}
	return nil
}

func rejectDestSymlink(path string) error {
	fi, err := os.Lstat(path) //nolint:gosec // G703: refusing symlink overwrite before rename
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("sync: lstat dest %q: %w", path, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %q", ErrSymlinkRefused, path)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%w: destination %q is not a regular file", ErrInvalidInput, path)
	}
	return nil
}

func syncDirBestEffort(dir string) {
	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return
	}
	_ = syscall.Fsync(fd)
	_ = syscall.Close(fd)
}

func isReparsePath(_ string, fi os.FileInfo) (bool, error) {
	return fi.Mode()&os.ModeSymlink != 0, nil
}

func isDirEntryReparse(_ string, de os.DirEntry) (bool, error) {
	return de.Type()&os.ModeSymlink != 0, nil
}
