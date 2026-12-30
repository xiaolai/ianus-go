//go:build linux

package proc

import (
	"context"
	"fmt"
	"os"
	"strconv"
)

// ProcessStartTime reads field 22 (starttime in clock ticks) from
// /proc/<pid>/stat. Zombie ('Z') and dead ('X'/'x') processes return an error.
func ProcessStartTime(pid int) (uint64, error) {
	return processStartTime(context.Background(), pid)
}

func processStartTime(_ context.Context, pid int) (uint64, error) {
	if pid <= 0 {
		return 0, ErrInvalidPID
	}
	path := "/proc/" + strconv.Itoa(pid) + "/stat"
	// #nosec G304 -- path is strictly /proc/<validated integer pid>/stat.
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("proc: read %s: %w", path, err)
	}
	st, start, err := parseLinuxProcStat(data)
	if err != nil {
		return 0, err
	}
	if !isLinuxStateAlive(st) {
		return 0, fmt.Errorf("proc: pid %d in non-alive state %q", pid, st)
	}
	return start, nil
}

// IsSameProcessAlive reports whether pid exists in a non-zombie/non-dead state
// and matches expectedStartTime.
func IsSameProcessAlive(pid int, expectedStartTime uint64) bool {
	if pid <= 0 || expectedStartTime == 0 {
		return false
	}
	start, err := ProcessStartTime(pid)
	return err == nil && start == expectedStartTime
}

// ReapChild performs a non-blocking wait4(pid, WNOHANG) reap.
func ReapChild(pid int) error {
	return reapChild(pid)
}
