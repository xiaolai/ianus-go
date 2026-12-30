//go:build windows

package proc

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestWindowsJobGrandchildHelper(t *testing.T) {
	if os.Getenv("IANUS_TEST_GRANDCHILD") != "1" {
		t.Skip("helper process for TestWindowsJobObjectKillsTreeAndLiveness")
	}
	_, _ = fmt.Fprintf(os.Stdout, "PID=%d\n", os.Getpid())
	_ = os.Stdout.Sync()
	time.Sleep(60 * time.Second)
}

func windowsGrandchildSpec(t *testing.T) LaunchSpec {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	comspec := os.Getenv("COMSPEC")
	if comspec == "" {
		comspec = `C:\Windows\System32\cmd.exe`
	}
	sysRoot := os.Getenv("SystemRoot")
	if sysRoot == "" {
		sysRoot = `C:\Windows`
	}
	return LaunchSpec{
		Binary: comspec,
		Args:   []string{"/d", "/c", "call", exe, "-test.run=^TestWindowsJobGrandchildHelper$"},
		Env: []string{
			"SystemRoot=" + sysRoot,
			"COMSPEC=" + comspec,
			"IANUS_TEST_GRANDCHILD=1",
		},
	}
}

func readGrandchildPID(t *testing.T, r io.Reader) int {
	t.Helper()
	pidCh := make(chan int, 1)
	errCh := make(chan error, 1)
	go func() {
		sc := bufio.NewScanner(r)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if strings.HasPrefix(line, "PID=") {
				pid, err := strconv.Atoi(strings.TrimPrefix(line, "PID="))
				if err != nil {
					errCh <- fmt.Errorf("parse %q: %w", line, err)
					return
				}
				pidCh <- pid
				return
			}
		}
		if err := sc.Err(); err != nil {
			errCh <- err
			return
		}
		errCh <- io.EOF
	}()
	select {
	case pid := <-pidCh:
		return pid
	case err := <-errCh:
		t.Fatalf("failed reading grandchild PID: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for grandchild PID")
	}
	return 0
}

func waitProcessDead(t *testing.T, label string, pid int, startTime uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if !IsProcessAlive(pid, startTime) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s pid=%d still alive after Job teardown", label, pid)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestWindowsJobObjectKillsTreeAndLiveness(t *testing.T) {
	t.Run("server_close_kills_child_and_grandchild", func(t *testing.T) {
		ctx := context.Background()
		spec := windowsGrandchildSpec(t)
		srv, err := startServer(ctx, serverOptions{
			serverID:  "win-job-1",
			key:       ServerKey{Dialect: "test", Provider: "codex", AccountID: "a1", IsolationScope: "isolated:a1"},
			spec:      spec,
			killGrace: 500 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("startServer: %v", err)
		}
		childPID := srv.Identity().PID
		childStart := srv.Identity().OSStartTime
		if childPID <= 0 || childStart == 0 {
			t.Fatalf("invalid child identity: %+v", srv.Identity())
		}

		grandPID := readGrandchildPID(t, srv.Stdout())
		if grandPID <= 0 || grandPID == childPID {
			t.Fatalf("invalid grandPID=%d (childPID=%d)", grandPID, childPID)
		}

		gotChildStart, err := ProcessStartTime(childPID)
		if err != nil || gotChildStart != childStart {
			t.Fatalf("ProcessStartTime(child=%d) = (%d, %v), want %d", childPID, gotChildStart, err, childStart)
		}
		grandStart, err := ProcessStartTime(grandPID)
		if err != nil || grandStart == 0 {
			t.Fatalf("ProcessStartTime(grand=%d) = (%d, %v)", grandPID, grandStart, err)
		}
		if !IsProcessAlive(childPID, childStart) || !IsSameProcessAlive(childPID, childStart) {
			t.Fatalf("expected child pid=%d alive", childPID)
		}
		if IsSameProcessAlive(childPID, childStart+1) {
			t.Fatalf("expected mismatched startTime check false for pid=%d", childPID)
		}
		if !IsProcessAlive(grandPID, grandStart) {
			t.Fatalf("expected grandchild pid=%d alive", grandPID)
		}

		closeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := srv.Close(closeCtx); err != nil {
			t.Fatalf("srv.Close: %v", err)
		}
		waitProcessDead(t, "child", childPID, childStart)
		waitProcessDead(t, "grandchild", grandPID, grandStart)
		if _, ok := lookupWinJob(childPID); ok {
			t.Fatalf("expected job handle released for child pid=%d", childPID)
		}
	})

	t.Run("close_job_handle_triggers_kill_on_close", func(t *testing.T) {
		spec := windowsGrandchildSpec(t)
		cmd := exec.Command(spec.Binary, spec.Args...) //nolint:gosec // G204: test launches own executable via cmd.exe.
		cmd.Env = spec.Env
		stdout, stdoutW, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		defer func() { _ = stdout.Close() }()
		cmd.Stdout = stdoutW
		configureProcGroup(cmd)
		if err := startAndAttach(cmd); err != nil {
			_ = stdoutW.Close()
			t.Fatalf("startAndAttach: %v", err)
		}
		_ = stdoutW.Close()
		childPID := cmd.Process.Pid
		t.Cleanup(func() {
			releaseProcessJob(childPID)
			_ = cmd.Wait()
		})

		childStart, err := ProcessStartTime(childPID)
		if err != nil || childStart == 0 {
			t.Fatalf("ProcessStartTime(child=%d) = (%d, %v)", childPID, childStart, err)
		}
		grandPID := readGrandchildPID(t, stdout)
		grandStart, err := ProcessStartTime(grandPID)
		if err != nil || grandStart == 0 {
			t.Fatalf("ProcessStartTime(grand=%d) = (%d, %v)", grandPID, grandStart, err)
		}

		// Close ONLY the Job Object handle (no TerminateJobObject) to verify KILL_ON_JOB_CLOSE.
		releaseProcessJob(childPID)
		waitProcessDead(t, "child", childPID, childStart)
		waitProcessDead(t, "grandchild", grandPID, grandStart)
		_ = cmd.Wait()
	})
}
