//go:build unix

package quota

import (
	"errors"
	"os/exec"
	"syscall"
	"time"
)

const groupPollInterval = 15 * time.Millisecond

func configureProcGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func isGroupAlive(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	err := syscall.Kill(-pgid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func terminateGroup(pgid int, grace time.Duration, _ <-chan struct{}) {
	if pgid <= 0 {
		return
	}
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	if grace <= 0 {
		grace = DefaultKillGracePeriod
	}
	deadline := time.Now().Add(grace)
	// Poll group liveness independently of leader exit so descendants that ignore
	// SIGTERM with redirected stdio still receive SIGKILL after grace.
	for {
		if !isGroupAlive(pgid) {
			return
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			break
		}
		sleep := groupPollInterval
		if rem < sleep {
			sleep = rem
		}
		time.Sleep(sleep)
	}
	if isGroupAlive(pgid) {
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
	}
}

func killGroupHard(pgid int) {
	if pgid <= 0 {
		return
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL)
}

func killGroupSoft(pgid int) {
	if pgid <= 0 {
		return
	}
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
}
