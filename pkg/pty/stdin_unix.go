//go:build unix

package pty

import (
	"context"
	"errors"
	"io"
	"math"
	"os"

	"golang.org/x/sys/unix"
)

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
					if _, wErr := term.Write(buf[:nr]); wErr != nil {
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

func copyStdinReader(ctx context.Context, term *Terminal, src io.Reader) {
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
			if _, wErr := term.Write(buf[:n]); wErr != nil {
				return
			}
		}
		if rErr != nil {
			return
		}
	}
}
