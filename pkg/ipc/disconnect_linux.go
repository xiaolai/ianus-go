//go:build linux

package ipc

import (
	"context"
	"errors"
	"math"
	"net"
	"sync"

	"golang.org/x/sys/unix"
)

func startConnDisconnectWatcher(conn *net.UnixConn, cancel context.CancelFunc) func() {
	rc, err := conn.SyscallConn()
	if err != nil {
		cancel()
		return func() {}
	}

	var wakeFds [2]int
	if err := unix.Pipe2(wakeFds[:], unix.O_CLOEXEC); err != nil {
		cancel()
		return func() {}
	}
	wakeR, wakeW := wakeFds[0], wakeFds[1]

	var (
		sockFd int32
		fdErr  error
	)
	ctrlErr := rc.Control(func(fd uintptr) {
		if fd > math.MaxInt32 {
			fdErr = errors.New("ipc: socket descriptor out of range")
			return
		}
		sockFd = int32(fd)
	})
	if ctrlErr != nil || fdErr != nil || wakeR > math.MaxInt32 {
		_ = unix.Close(wakeR)
		_ = unix.Close(wakeW)
		cancel()
		return func() {}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = unix.Close(wakeR) }()

		pfds := []unix.PollFd{
			{Fd: sockFd, Events: unix.POLLRDHUP},
			{Fd: int32(wakeR), Events: unix.POLLIN}, //nolint:gosec // G115: wakeR bounded by math.MaxInt32 above.
		}
		for {
			_, pErr := unix.Poll(pfds, -1)
			if pErr != nil {
				if errors.Is(pErr, unix.EINTR) {
					continue
				}
				cancel()
				return
			}
			if pfds[1].Revents != 0 {
				return
			}
			if pfds[0].Revents&(unix.POLLRDHUP|unix.POLLHUP|unix.POLLERR|unix.POLLNVAL) != 0 {
				cancel()
				return
			}
		}
	}()

	var stopOnce sync.Once
	return func() {
		stopOnce.Do(func() {
			_ = unix.Close(wakeW)
		})
		<-done
	}
}
