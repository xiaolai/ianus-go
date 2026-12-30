//go:build darwin || linux || freebsd || openbsd || netbsd

package sync

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"syscall"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
)

const (
	syncLockPollInitial = 5 * time.Millisecond
	syncLockPollMax     = 25 * time.Millisecond
)

func syncLockPath(homeRoot string, provider account.Provider, accountID string) string {
	return filepath.Join(homeRoot, "run", fmt.Sprintf("sync-%s-%s.lock", provider, accountID))
}

func acquireSyncLock(ctx context.Context, homeRoot string, provider account.Provider, accountID string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lockPath := syncLockPath(homeRoot, provider, accountID)
	runDir := filepath.Dir(lockPath)
	if err := checkNoSymlinkSubtree(homeRoot, runDir); err != nil {
		return nil, err
	}
	if err := ensureHomeAndDest(homeRoot, runDir); err != nil {
		return nil, err
	}
	if err := rejectLeafSymlink(lockPath); err != nil {
		return nil, err
	}

	fd, err := syscall.Open(lockPath, syscall.O_RDWR|syscall.O_CREAT|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, privateFilePerm)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, fmt.Errorf("%w: %q", ErrSymlinkRefused, lockPath)
		}
		return nil, fmt.Errorf("sync: open lock %q: %w", lockPath, err)
	}
	keepOpen := false
	defer func() {
		if !keepOpen {
			_ = syscall.Close(fd)
		}
	}()

	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return nil, fmt.Errorf("sync: fstat lock %q: %w", lockPath, err)
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return nil, fmt.Errorf("%w: lock %q is not a regular file", ErrInvalidInput, lockPath)
	}
	if st.Mode&0o777 != privateFilePerm {
		if err := syscall.Fchmod(fd, privateFilePerm); err != nil {
			return nil, fmt.Errorf("sync: fchmod lock %q: %w", lockPath, err)
		}
	}

	wait := syncLockPollInitial
	for {
		err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			keepOpen = true
			return func() {
				_ = syscall.Flock(fd, syscall.LOCK_UN)
				_ = syscall.Close(fd)
			}, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("sync: flock %q: %w", lockPath, err)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		if wait < syncLockPollMax {
			wait = min(wait*2, syncLockPollMax)
		}
	}
}
