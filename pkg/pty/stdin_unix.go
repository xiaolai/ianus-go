//go:build unix

package pty

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func setNonblock(f *os.File) error {
	conn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var setErr error
	if err := conn.Control(func(fd uintptr) {
		setErr = unix.SetNonblock(int(fd), true) //nolint:gosec // OS file descriptor fits int
	}); err != nil {
		return err
	}
	return setErr
}

func (t *Terminal) readInterruptible(p []byte) (int, error) {
	if t.isClosed() {
		return 0, io.EOF
	}
	ptmxConn, err := t.ptmx.SyscallConn()
	if err != nil {
		return 0, io.EOF
	}
	wakeConn, err := t.readWakeR.SyscallConn()
	if err != nil {
		return 0, io.EOF
	}
	var (
		nRead   int
		readErr error
	)
	cErr := ptmxConn.Control(func(ptmxFd uintptr) {
		wErr := wakeConn.Control(func(wakeFd uintptr) {
			if ptmxFd > math.MaxInt32 || wakeFd > math.MaxInt32 {
				readErr = io.EOF
				return
			}
			pfd := int(ptmxFd)
			pfds := []unix.PollFd{
				{Fd: int32(ptmxFd), Events: unix.POLLIN}, //nolint:gosec // bounds checked above
				{Fd: int32(wakeFd), Events: unix.POLLIN}, //nolint:gosec // bounds checked above
			}
			for {
				if t.isClosed() {
					readErr = io.EOF
					return
				}
				pfds[0].Revents = 0
				pfds[1].Revents = 0
				n, pErr := unix.Poll(pfds, -1)
				if pErr != nil {
					if errors.Is(pErr, unix.EINTR) {
						continue
					}
					readErr = pErr
					return
				}
				if n == 0 {
					continue
				}
				if pfds[1].Revents != 0 {
					readErr = io.EOF
					return
				}
				if pfds[0].Revents&(unix.POLLIN|unix.POLLHUP|unix.POLLERR) == 0 {
					continue
				}
				nr, rErr := unix.Read(pfd, p)
				if nr > 0 {
					nRead = nr
					if rErr == nil || errors.Is(rErr, unix.EAGAIN) || errors.Is(rErr, unix.EWOULDBLOCK) {
						return
					}
					if errors.Is(rErr, syscall.EIO) {
						readErr = io.EOF
						return
					}
					readErr = rErr
					return
				}
				if rErr != nil {
					if errors.Is(rErr, unix.EINTR) || errors.Is(rErr, unix.EAGAIN) || errors.Is(rErr, unix.EWOULDBLOCK) {
						if pfds[0].Revents&unix.POLLHUP != 0 && pfds[0].Revents&unix.POLLIN == 0 {
							readErr = io.EOF
							return
						}
						continue
					}
					if errors.Is(rErr, syscall.EIO) {
						readErr = io.EOF
						return
					}
					readErr = rErr
					return
				}
				readErr = io.EOF
				return
			}
		})
		if wErr != nil && readErr == nil {
			readErr = io.EOF
		}
	})
	if cErr != nil && readErr == nil {
		return 0, io.EOF
	}
	return nRead, readErr
}

func (t *Terminal) writeInterruptible(p []byte, wakeR *os.File) (int, error) {
	if t.isClosed() {
		return 0, ErrTerminalClosed
	}
	ptmxConn, err := t.ptmx.SyscallConn()
	if err != nil {
		return 0, ErrTerminalClosed
	}
	wakeConn, err := wakeR.SyscallConn()
	if err != nil {
		return 0, ErrTerminalClosed
	}
	var (
		written  int
		writeErr error
	)
	cErr := ptmxConn.Control(func(ptmxFd uintptr) {
		wErr := wakeConn.Control(func(wakeFd uintptr) {
			if ptmxFd > math.MaxInt32 || wakeFd > math.MaxInt32 {
				writeErr = ErrTerminalClosed
				return
			}
			pfd := int(ptmxFd)
			pfds := []unix.PollFd{
				{Fd: int32(ptmxFd), Events: unix.POLLOUT}, //nolint:gosec // bounds checked above
				{Fd: int32(wakeFd), Events: unix.POLLIN},  //nolint:gosec // bounds checked above
			}
			for written < len(p) {
				if t.isClosed() {
					writeErr = ErrTerminalClosed
					return
				}
				nw, err := unix.Write(pfd, p[written:])
				if nw > 0 {
					written += nw
				}
				if err == nil {
					continue
				}
				if !errors.Is(err, unix.EINTR) && !errors.Is(err, unix.EAGAIN) && !errors.Is(err, unix.EWOULDBLOCK) {
					writeErr = err
					return
				}
				pfds[0].Revents = 0
				pfds[1].Revents = 0
				n, pErr := unix.Poll(pfds, -1)
				if pErr != nil {
					if errors.Is(pErr, unix.EINTR) {
						continue
					}
					writeErr = pErr
					return
				}
				if n == 0 {
					continue
				}
				if pfds[1].Revents != 0 {
					writeErr = ErrTerminalClosed
					return
				}
				if pfds[0].Revents&(unix.POLLHUP|unix.POLLERR) != 0 && pfds[0].Revents&unix.POLLOUT == 0 {
					writeErr = syscall.EIO
					return
				}
			}
		})
		if wErr != nil && writeErr == nil {
			writeErr = ErrTerminalClosed
		}
	})
	if cErr != nil && writeErr == nil {
		return written, ErrTerminalClosed
	}
	return written, writeErr
}

func copyStdinFile(ctx context.Context, term *Terminal, src, wakeR *os.File) {
	srcConn, err := src.SyscallConn()
	if err != nil {
		return
	}
	wakeConn, err := wakeR.SyscallConn()
	if err != nil {
		return
	}
	_ = srcConn.Control(func(srcFd uintptr) {
		_ = wakeConn.Control(func(wakeFd uintptr) {
			if srcFd > math.MaxInt32 || wakeFd > math.MaxInt32 {
				return
			}
			sfd := int(srcFd)
			pfds := []unix.PollFd{
				{Fd: int32(srcFd), Events: unix.POLLIN},  //nolint:gosec // bounds checked above
				{Fd: int32(wakeFd), Events: unix.POLLIN}, //nolint:gosec // bounds checked above
			}
			buf := make([]byte, stdinCopyBufBytes)
			for {
				if ctx.Err() != nil {
					return
				}
				select {
				case <-term.done:
					return
				default:
				}
				pfds[0].Revents = 0
				pfds[1].Revents = 0
				n, pErr := unix.Poll(pfds, -1)
				if pErr != nil {
					if errors.Is(pErr, unix.EINTR) {
						continue
					}
					return
				}
				if n == 0 {
					continue
				}
				if pfds[1].Revents != 0 || pfds[0].Revents&unix.POLLIN == 0 {
					return
				}
				if ctx.Err() != nil {
					return
				}
				select {
				case <-term.done:
					return
				default:
				}
				nr, rErr := unix.Read(sfd, buf)
				if nr > 0 {
					if _, wErr := term.writeInterruptible(buf[:nr], wakeR); wErr != nil {
						return
					}
				}
				if rErr != nil {
					if errors.Is(rErr, unix.EINTR) || errors.Is(rErr, unix.EAGAIN) || errors.Is(rErr, unix.EWOULDBLOCK) {
						continue
					}
					return
				}
				if nr == 0 {
					return
				}
			}
		})
	})
}

func copyStdinReader(ctx context.Context, term *Terminal, src io.Reader, wakeR *os.File) {
	buf := make([]byte, stdinCopyBufBytes)
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-term.done:
			return
		default:
		}
		n, rErr := src.Read(buf)
		if n > 0 {
			if ctx.Err() != nil {
				return
			}
			select {
			case <-term.done:
				return
			default:
			}
			if _, wErr := term.writeInterruptible(buf[:n], wakeR); wErr != nil {
				return
			}
		}
		if rErr != nil {
			return
		}
	}
}
