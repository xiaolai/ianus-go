//go:build unix && !darwin && !linux

package rpc

import (
	"fmt"
	"net"
)

func verifyPeerUID(_ net.Conn, _ uint32) error {
	return fmt.Errorf("%w: peer UID check not implemented on this unix OS", ErrUnsupportedPlatform)
}
