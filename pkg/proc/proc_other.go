//go:build !unix

package proc

import (
	"os"
	"os/exec"
	"syscall"
)

func configureProcGroup(_ *exec.Cmd) {}

func signalGroup(_ int, _ syscall.Signal) error {
	return ErrPlatformUnsupported
}

func isGroupAlive(_ int) bool {
	return false
}

func reapGroup(_ int) int {
	return 0
}

func reapChild(_ int) error {
	return ErrPlatformUnsupported
}

func exitSignalName(_ *os.ProcessState) string {
	return ""
}
