//go:build unix

package proc

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

func configureProcGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func startAndAttach(cmd *exec.Cmd) error {
	return cmd.Start()
}

func releaseProcessJob(_ int) {}

func signalGroup(pgid int, sig syscall.Signal) error {
	if pgid <= 0 {
		return ErrInvalidPID
	}
	return syscall.Kill(-pgid, sig)
}

func isGroupAlive(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	err := syscall.Kill(-pgid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// reapGroup reaps exited children belonging to process group pgid without
// blocking. On Linux with subreaper enabled this also reaps reparented
// grandchildren in the same group (avoiding lingering zombies).
func reapGroup(pgid int) int {
	if pgid <= 0 {
		return 0
	}
	reaped := 0
	for {
		var ws syscall.WaitStatus
		wpid, err := syscall.Wait4(-pgid, &ws, syscall.WNOHANG, nil)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil || wpid <= 0 {
			return reaped
		}
		reaped++
	}
}

func reapChild(pid int) error {
	if pid <= 0 {
		return ErrInvalidPID
	}
	for {
		var ws syscall.WaitStatus
		_, err := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		return err
	}
}

func exitSignalName(ps *os.ProcessState) string {
	if ps == nil {
		return ""
	}
	ws, ok := ps.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() {
		return ""
	}
	return ws.Signal().String()
}
