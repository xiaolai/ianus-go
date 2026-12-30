//go:build windows

package proc

import (
	"context"
	"errors"
	"fmt"

	"golang.org/x/sys/windows"
)

const windowsStillActive uint32 = 259

var errWindowsProcessDead = errors.New("proc: process not alive")

// ProcessStartTime returns the creation timestamp of pid as Unix nanoseconds
// via OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION) and GetProcessTimes.
// Exited processes return an error to match Darwin/Linux zombie refusal.
func ProcessStartTime(pid int) (uint64, error) {
	return processStartTime(context.Background(), pid)
}

func processStartTime(_ context.Context, pid int) (uint64, error) {
	if pid <= 0 {
		return 0, ErrInvalidPID
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid)) //nolint:gosec // pid validated > 0 above.
	if err != nil {
		return 0, fmt.Errorf("%w: pid %d: %w", errWindowsProcessDead, pid, err)
	}
	defer func() { _ = windows.CloseHandle(h) }()

	var exitCode uint32
	if err := windows.GetExitCodeProcess(h, &exitCode); err == nil && exitCode != windowsStillActive {
		return 0, fmt.Errorf("%w: pid %d exited with code %d", errWindowsProcessDead, pid, exitCode)
	}

	var creation, exit, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(h, &creation, &exit, &kernel, &user); err != nil {
		return 0, fmt.Errorf("proc: GetProcessTimes(%d): %w", pid, err)
	}
	nsec := creation.Nanoseconds()
	if nsec <= 0 {
		return 0, fmt.Errorf("proc: invalid creation FILETIME for pid %d: %d", pid, nsec)
	}
	return uint64(nsec), nil
}

// IsSameProcessAlive reports whether pid is currently running and matches
// expectedStartTime (Unix nanoseconds from GetProcessTimes CreationTime).
func IsSameProcessAlive(pid int, expectedStartTime uint64) bool {
	if pid <= 0 || expectedStartTime == 0 {
		return false
	}
	start, err := ProcessStartTime(pid)
	return err == nil && start == expectedStartTime
}

// ReapChild is unsupported on Windows (no POSIX wait4 zombie queue).
func ReapChild(pid int) error {
	return reapChild(pid)
}
