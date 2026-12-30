//go:build unix

package account

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

type fileLockHandle interface {
	Release() error
}

type unixFileLock struct {
	fd int
}

func (u *unixFileLock) Release() error {
	if u == nil || u.fd < 0 {
		return nil
	}
	fd := u.fd
	u.fd = -1
	uErr := syscall.Flock(fd, syscall.LOCK_UN)
	cErr := syscall.Close(fd)
	return errors.Join(uErr, cErr)
}

func ensureLockDir(dir string) error {
	ancestor, err := existingCanonicalAncestor(dir)
	if err != nil {
		return err
	}
	var created []string
	return ensureDirTreeNoFollowTracked(ancestor, dir, &created)
}

func acquireAdvisoryFileLock(ctx context.Context, lockPath string) (fileLockHandle, error) {
	dir := filepath.Dir(lockPath)
	if err := ensureLockDir(dir); err != nil {
		return nil, err
	}
	if err := rejectLeafSymlink(lockPath); err != nil {
		return nil, err
	}

	fd, err := syscall.Open(lockPath, syscall.O_CREAT|syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, switchLockFilePerm)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, fmt.Errorf("%w: %q", ErrSymlinkRefused, lockPath)
		}
		return nil, fmt.Errorf("account: open switch lock %q: %w", lockPath, err)
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		_ = syscall.Close(fd)
		return nil, fmt.Errorf("account: fstat switch lock %q: %w", lockPath, err)
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG {
		_ = syscall.Close(fd)
		return nil, fmt.Errorf("%w: switch lock %q is not a regular file", ErrInvalidInput, lockPath)
	}
	if st.Mode&0o777 != switchLockFilePerm {
		if err := syscall.Fchmod(fd, switchLockFilePerm); err != nil {
			_ = syscall.Close(fd)
			return nil, fmt.Errorf("account: fchmod switch lock %q: %w", lockPath, err)
		}
	}

	for {
		err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return &unixFileLock{fd: fd}, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			_ = syscall.Close(fd)
			return nil, fmt.Errorf("account: flock %q: %w", lockPath, err)
		}
		timer := time.NewTimer(switchLockPollStep)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = syscall.Close(fd)
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func writeFileAtomicPrivate(target string, data []byte) error {
	dir := filepath.Dir(target)
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Errorf("account: rand marker suffix: %w", err)
	}
	tmp := filepath.Join(dir, ".ianus-lock-state-"+hex.EncodeToString(rnd[:])+".tmp")
	fd, err := syscall.Open(tmp, syscall.O_RDWR|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, switchLockFilePerm)
	if err != nil {
		return fmt.Errorf("account: create marker temp %q: %w", tmp, err)
	}
	f := os.NewFile(uintptr(fd), tmp)
	cleanup := true
	defer func() {
		if cleanup {
			_ = f.Close()
			_ = os.Remove(tmp) //nolint:gosec // G703: temp staging file created exclusively in lock dir.
		}
	}()
	if err := syscall.Fchmod(fd, switchLockFilePerm); err != nil {
		return fmt.Errorf("account: fchmod marker temp %q: %w", tmp, err)
	}
	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("account: write marker temp %q: %w", tmp, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("account: fsync marker temp %q: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("account: close marker temp %q: %w", tmp, err)
	}
	cleanup = false
	if err := os.Rename(tmp, target); err != nil { //nolint:gosec // G703: atomic rename of O_EXCL temp onto configured marker path.
		_ = os.Remove(tmp) //nolint:gosec // G703: cleanup temp file on rename failure.
		return fmt.Errorf("account: rename marker %q -> %q: %w", tmp, target, err)
	}
	return nil
}
