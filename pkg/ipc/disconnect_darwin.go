//go:build darwin

package ipc

import (
	"context"
	"errors"
	"math"
	"net"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

func startConnDisconnectWatcher(conn *net.UnixConn, cancel context.CancelFunc) func() {
	rc, err := conn.SyscallConn()
	if err != nil {
		cancel()
		return func() {}
	}

	syscall.ForkLock.RLock()
	kq, err := unix.Kqueue()
	if err == nil {
		unix.CloseOnExec(kq)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		cancel()
		return func() {}
	}

	var wakeFds [2]int
	syscall.ForkLock.RLock()
	err = unix.Pipe(wakeFds[:])
	if err == nil {
		unix.CloseOnExec(wakeFds[0])
		unix.CloseOnExec(wakeFds[1])
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		_ = unix.Close(kq)
		cancel()
		return func() {}
	}
	wakeR, wakeW := wakeFds[0], wakeFds[1]
	wakeIdent := uint64(wakeR) //nolint:gosec // G115: POSIX pipe fd is non-negative.

	var (
		sockIdent uint64
		regErr    error
	)
	ctrlErr := rc.Control(func(fd uintptr) {
		if fd > math.MaxInt {
			regErr = errors.New("ipc: socket descriptor out of range")
			return
		}
		sockIdent = uint64(fd)
		changes := []unix.Kevent_t{
			{
				Ident:  sockIdent,
				Filter: unix.EVFILT_READ,
				Flags:  unix.EV_ADD | unix.EV_CLEAR,
			},
			{
				Ident:  wakeIdent,
				Filter: unix.EVFILT_READ,
				Flags:  unix.EV_ADD,
			},
		}
		_, regErr = unix.Kevent(kq, changes, nil, nil)
	})
	if ctrlErr != nil || regErr != nil {
		_ = unix.Close(wakeR)
		_ = unix.Close(wakeW)
		_ = unix.Close(kq)
		cancel()
		return func() {}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = unix.Close(kq) }()
		defer func() { _ = unix.Close(wakeR) }()

		var events [2]unix.Kevent_t
		for {
			n, kErr := unix.Kevent(kq, nil, events[:], nil)
			if kErr != nil {
				if errors.Is(kErr, unix.EINTR) {
					continue
				}
				cancel()
				return
			}
			for i := 0; i < n; i++ {
				ev := events[i]
				if ev.Ident == wakeIdent {
					return
				}
				if ev.Ident == sockIdent && (ev.Flags&unix.EV_EOF != 0 || ev.Flags&unix.EV_ERROR != 0) {
					cancel()
					return
				}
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
