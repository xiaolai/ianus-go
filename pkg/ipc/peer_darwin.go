//go:build darwin

package ipc

import (
	"fmt"
	"math"

	"golang.org/x/sys/unix"
)

func peerUIDFromFD(fd uintptr) (uint32, error) {
	if fd > math.MaxInt {
		return 0, fmt.Errorf("ipc: file descriptor out of range")
	}
	cred, err := unix.GetsockoptXucred(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERCRED)
	if err != nil {
		return 0, fmt.Errorf("ipc: getsockopt LOCAL_PEERCRED: %w", err)
	}
	return cred.Uid, nil
}
