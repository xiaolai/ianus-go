//go:build darwin

package rpc

import (
	"fmt"
	"net"

	"golang.org/x/sys/unix"
)

func verifyPeerUID(nc net.Conn, expectedUID uint32) error {
	uc, ok := nc.(*net.UnixConn)
	if !ok {
		return fmt.Errorf("%w: expected *net.UnixConn", ErrInvalidSocketPath)
	}
	rawConn, err := uc.SyscallConn()
	if err != nil {
		return fmt.Errorf("%w: syscall conn: %v", ErrPeerUIDMismatch, err)
	}
	var (
		cred    *unix.Xucred
		sockErr error
	)
	if err := rawConn.Control(func(fd uintptr) {
		cred, sockErr = unix.GetsockoptXucred(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERCRED)
	}); err != nil {
		return fmt.Errorf("%w: control: %v", ErrPeerUIDMismatch, err)
	}
	if sockErr != nil {
		return fmt.Errorf("%w: LOCAL_PEERCRED: %v", ErrPeerUIDMismatch, sockErr)
	}
	if cred == nil || cred.Uid != expectedUID {
		got := uint32(0)
		if cred != nil {
			got = cred.Uid
		}
		return fmt.Errorf("%w: got uid=%d want=%d", ErrPeerUIDMismatch, got, expectedUID)
	}
	return nil
}
