//go:build windows

package proc

import (
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	winJobsMu sync.Mutex
	winJobs   = make(map[int]windows.Handle)
)

func configureProcGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: windows.CREATE_NEW_PROCESS_GROUP,
	}
}

// startAndAttach starts cmd in its own process group and binds it to a Win32
// Job Object configured with JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE so descendants
// terminate automatically if the job is killed or the parent process exits.
//
// NOTE: Go's os/exec.Cmd.Start does not expose CREATE_SUSPENDED/ResumeThread,
// so a tiny window exists between process creation and AssignProcessToJobObject.
// If job creation or assignment fails, startAndAttach kills and waits on cmd
// before returning the error (fail closed).
func startAndAttach(cmd *exec.Cmd) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	if cmd.Process == nil || cmd.Process.Pid <= 0 {
		return fmt.Errorf("proc: started process missing valid pid")
	}
	pid := cmd.Process.Pid
	job, err := createKillOnCloseJob()
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return err
	}
	procHandle, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(pid)) //nolint:gosec // pid validated > 0 above.
	if err != nil {
		_ = windows.CloseHandle(job)
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return fmt.Errorf("proc: OpenProcess(%d): %w", pid, err)
	}
	assignErr := windows.AssignProcessToJobObject(job, procHandle)
	_ = windows.CloseHandle(procHandle)
	if assignErr != nil {
		_ = windows.CloseHandle(job)
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return fmt.Errorf("proc: AssignProcessToJobObject(%d): %w", pid, assignErr)
	}
	winJobsMu.Lock()
	winJobs[pid] = job
	winJobsMu.Unlock()
	return nil
}

func createKillOnCloseJob() (windows.Handle, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return 0, fmt.Errorf("proc: CreateJobObject: %w", err)
	}
	var info windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	_, err = windows.SetInformationJobObject(
		job,
		windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)), //nolint:gosec // G103: Win32 SetInformationJobObject requires struct pointer.
		uint32(unsafe.Sizeof(info)),
	)
	if err != nil {
		_ = windows.CloseHandle(job)
		return 0, fmt.Errorf("proc: SetInformationJobObject: %w", err)
	}
	return job, nil
}

func lookupWinJob(pgid int) (windows.Handle, bool) {
	winJobsMu.Lock()
	defer winJobsMu.Unlock()
	job, ok := winJobs[pgid]
	return job, ok
}

func releaseProcessJob(pgid int) {
	if pgid <= 0 {
		return
	}
	winJobsMu.Lock()
	job, ok := winJobs[pgid]
	if ok {
		delete(winJobs, pgid)
	}
	winJobsMu.Unlock()
	if ok {
		_ = windows.CloseHandle(job)
	}
}

// jobObjectBasicAccountingInformation mirrors Win32 JOBOBJECT_BASIC_ACCOUNTING_INFORMATION
// (not exported by golang.org/x/sys/windows v0.44.0). Size is 48 bytes.
type jobObjectBasicAccountingInformation struct {
	TotalUserTime             int64
	TotalKernelTime           int64
	ThisPeriodTotalUserTime   int64
	ThisPeriodTotalKernelTime int64
	TotalPageFaultCount       uint32
	TotalProcesses            uint32
	ActiveProcesses           uint32
	TotalTerminatedProcesses  uint32
}

func isJobActive(job windows.Handle) bool {
	var acct jobObjectBasicAccountingInformation
	err := windows.QueryInformationJobObject(
		job,
		windows.JobObjectBasicAccountingInformation,
		uintptr(unsafe.Pointer(&acct)), //nolint:gosec // G103: Win32 QueryInformationJobObject requires struct pointer.
		uint32(unsafe.Sizeof(acct)),
		nil,
	)
	return err == nil && acct.ActiveProcesses > 0
}

// signalGroup terminates the Win32 Job Object associated with pgid.
// Because Windows has no POSIX SIGTERM delivery for headless non-console
// processes, SIGTERM and SIGKILL both call TerminateJobObject for deterministic
// process-tree teardown alongside JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE.
func signalGroup(pgid int, sig syscall.Signal) error {
	if pgid <= 0 {
		return ErrInvalidPID
	}
	job, ok := lookupWinJob(pgid)
	if !ok {
		return syscall.ESRCH
	}
	if sig == syscall.Signal(0) {
		if isJobActive(job) {
			return nil
		}
		return syscall.ESRCH
	}
	if err := windows.TerminateJobObject(job, 1); err != nil {
		return err
	}
	return nil
}

func isGroupAlive(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	job, ok := lookupWinJob(pgid)
	if !ok {
		return false
	}
	return isJobActive(job)
}

func reapGroup(_ int) int {
	return 0
}

func reapChild(pid int) error {
	if pid <= 0 {
		return ErrInvalidPID
	}
	return ErrPlatformUnsupported
}

func exitSignalName(_ *os.ProcessState) string {
	return ""
}
