//go:build !unix

package testserver

import (
	"os/exec"
	"syscall"
)

func configureProcGroup(_ *exec.Cmd) {}

func signalGroup(_ int, _ syscall.Signal) error {
	return nil
}

func sigTerm() syscall.Signal { return syscall.SIGTERM }
func sigKill() syscall.Signal { return syscall.SIGKILL }
