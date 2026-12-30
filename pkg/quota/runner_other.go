//go:build !unix

package quota

import (
	"os"
	"os/exec"
	"time"
)

func configureProcGroup(_ *exec.Cmd) {}

func terminateGroup(pid int, _ time.Duration, _ <-chan struct{}) {
	killGroupHard(pid)
}

func killGroupSoft(pid int) {
	killGroupHard(pid)
}

func killGroupHard(pid int) {
	if pid <= 0 {
		return
	}
	if p, err := os.FindProcess(pid); err == nil {
		defer func() { _ = p.Release() }()
		_ = p.Kill()
	}
}
