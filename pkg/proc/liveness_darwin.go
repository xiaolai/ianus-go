//go:build darwin

package proc

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

var errDarwinProcessDead = errors.New("proc: process not alive or zombie")

// ProcessStartTime returns the Unix start timestamp (seconds, UTC) of pid via
// /bin/ps using pure stdlib (zero CGO). Zombie processes return an error.
func ProcessStartTime(pid int) (uint64, error) {
	return processStartTime(context.Background(), pid)
}

func processStartTime(ctx context.Context, pid int) (uint64, error) {
	if pid <= 0 {
		return 0, ErrInvalidPID
	}
	tctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	// #nosec G204 -- constant /bin/ps binary with validated integer pid.
	cmd := exec.CommandContext(tctx, "/bin/ps", "-p", strconv.Itoa(pid), "-o", "stat=,lstart=")
	cmd.Env = []string{"LC_ALL=C", "TZ=UTC", "PATH=/bin:/usr/bin"}
	out, err := cmd.Output()
	if err != nil {
		return 0, fmt.Errorf("%w: pid %d: %w", errDarwinProcessDead, pid, err)
	}
	return parseDarwinPSStatAndStart(string(out))
}

func parseDarwinPSStatAndStart(out string) (uint64, error) {
	line := strings.TrimSpace(out)
	if line == "" {
		return 0, errDarwinProcessDead
	}
	idx := strings.IndexAny(line, " \t")
	if idx < 0 {
		return 0, fmt.Errorf("%w: missing lstart column", errDarwinProcessDead)
	}
	stat := line[:idx]
	if strings.HasPrefix(stat, "Z") {
		return 0, fmt.Errorf("%w: zombie state %q", errDarwinProcessDead, stat)
	}
	lstart := strings.TrimSpace(line[idx:])
	t, err := time.Parse(time.ANSIC, lstart)
	if err != nil {
		return 0, fmt.Errorf("proc: parse ps lstart %q: %w", lstart, err)
	}
	sec := t.Unix()
	if sec <= 0 {
		return 0, fmt.Errorf("proc: invalid ps lstart timestamp %d", sec)
	}
	return uint64(sec), nil
}

// IsSameProcessAlive reports whether pid is currently alive, non-zombie, and
// started at expectedStartTime.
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
