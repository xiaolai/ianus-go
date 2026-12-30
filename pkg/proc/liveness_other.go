//go:build !darwin && !linux && !windows

package proc

import "context"

// ProcessStartTime is unsupported on this platform and fails closed.
func ProcessStartTime(_ int) (uint64, error) {
	return 0, ErrPlatformUnsupported
}

func processStartTime(_ context.Context, _ int) (uint64, error) {
	return 0, ErrPlatformUnsupported
}

// IsSameProcessAlive fails closed on unsupported platforms.
func IsSameProcessAlive(_ int, _ uint64) bool {
	return false
}

// ReapChild is unsupported on this platform.
func ReapChild(_ int) error {
	return ErrPlatformUnsupported
}
