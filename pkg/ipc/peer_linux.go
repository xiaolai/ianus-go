//go:build linux

package ipc

import (
	"fmt"
	"math"
	"syscall"
)

func peerUIDFromFD(fd uintptr) (uint32, error) {
	if fd > math.MaxInt {
		return 0, fmt.Errorf("ipc: file descriptor out of range")
	}
	cred, err := syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	if err != nil {
		return 0, fmt.Errorf("ipc: getsockopt SO_PEERCRED: %w", err)
	}
	return cred.Uid, nil
}
