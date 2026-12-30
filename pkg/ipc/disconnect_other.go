//go:build unix && !darwin && !linux

package ipc

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"syscall"
	"time"
)

func startConnDisconnectWatcher(conn *net.UnixConn, cancel context.CancelFunc) func() {
	stopCh := make(chan struct{})
	done := make(chan struct{})
	go watchConnDisconnectPeek(conn, stopCh, done, cancel)

	var stopOnce sync.Once
	return func() {
		stopOnce.Do(func() {
			close(stopCh)
			_ = conn.SetReadDeadline(time.Now())
		})
		<-done
		_ = conn.SetReadDeadline(time.Time{})
	}
}

func watchConnDisconnectPeek(conn *net.UnixConn, stopCh <-chan struct{}, done chan<- struct{}, cancel context.CancelFunc) {
	defer close(done)
	select {
	case <-stopCh:
		return
	default:
	}
	rc, err := conn.SyscallConn()
	if err != nil {
		select {
		case <-stopCh:
		default:
			cancel()
		}
		return
	}
	var disconnected bool
	rcErr := rc.Read(func(fd uintptr) bool {
		select {
		case <-stopCh:
			return true
		default:
		}
		var b [1]byte
		n, _, rErr := syscall.Recvfrom(int(fd), b[:], syscall.MSG_PEEK) //nolint:gosec // G115: fd from SyscallConn fits in int on Unix.
		if errors.Is(rErr, syscall.EAGAIN) || errors.Is(rErr, syscall.EWOULDBLOCK) || errors.Is(rErr, syscall.EINTR) {
			return false
		}
		if rErr == nil && n > 0 {
			// Client pipelined bytes; leave them unread and do not treat as disconnect.
			return true
		}
		disconnected = true
		return true
	})
	select {
	case <-stopCh:
		return
	default:
	}
	if disconnected || (rcErr != nil && !errors.Is(rcErr, os.ErrDeadlineExceeded)) {
		cancel()
	}
}
