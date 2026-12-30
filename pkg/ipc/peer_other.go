//go:build unix && !darwin && !linux

package ipc

func peerUIDFromFD(uintptr) (uint32, error) {
	return 0, ErrUnsupportedPlatform
}
