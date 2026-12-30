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

func terminateGroup(pgid int, grace time.Duration, stopCh <-chan struct{}) {
	if pgid <= 0 {
		return
	}
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	if grace <= 0 {
		grace = DefaultKillGracePeriod
	}
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) {
		if !isGroupAlive(pgid) {
			return
		}
		select {
		case <-stopCh:
			return
		case <-time.After(groupPollInterval):
		}
	}
	select {
	case <-stopCh:
		return
	default:
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL)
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
