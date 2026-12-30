//go:build windows

package proc

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"unicode/utf16"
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

// startAndAttach creates cmd suspended via Win32 CreateProcess, binds it to a
// Job Object configured with JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE before its
// first instruction executes, and only then resumes the primary thread.
// Pipe handles are duplicated strictly as inheritable entries in
// PROC_THREAD_ATTRIBUTE_HANDLE_LIST and closed on every exit path.
func startAndAttach(cmd *exec.Cmd) error {
	if cmd == nil {
		return fmt.Errorf("proc: nil command")
	}
	if cmd.Path == "" {
		return fmt.Errorf("proc: empty executable path")
	}
	args := cmd.Args
	if len(args) == 0 {
		args = []string{cmd.Path}
	}

	appName, err := windows.UTF16PtrFromString(cmd.Path)
	if err != nil {
		return fmt.Errorf("proc: encode executable path: %w", err)
	}
	cmdLine, err := windows.UTF16PtrFromString(windows.ComposeCommandLine(args))
	if err != nil {
		return fmt.Errorf("proc: encode command line: %w", err)
	}
	var dirPtr *uint16
	if cmd.Dir != "" {
		dirPtr, err = windows.UTF16PtrFromString(cmd.Dir)
		if err != nil {
			return fmt.Errorf("proc: encode working dir: %w", err)
		}
	}
	envBlock := buildWinEnvBlock(cmd.Env)

	stdinH, stdoutH, stderrH, inheritHandles, err := dupStdioHandles(cmd)
	if err != nil {
		return err
	}
	defer closeWinHandles(inheritHandles)

	job, err := createKillOnCloseJob()
	if err != nil {
		return err
	}
	keepJob := false
	defer func() {
		if !keepJob {
			_ = windows.CloseHandle(job)
		}
	}()

	si := windows.StartupInfoEx{
		StartupInfo: windows.StartupInfo{
			Cb:        uint32(unsafe.Sizeof(windows.StartupInfoEx{})),
			Flags:     windows.STARTF_USESTDHANDLES,
			StdInput:  stdinH,
			StdOutput: stdoutH,
			StdErr:    stderrH,
		},
	}
	flags := uint32(windows.CREATE_SUSPENDED | windows.CREATE_UNICODE_ENVIRONMENT | windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_DEFAULT_ERROR_MODE)
	if cmd.SysProcAttr != nil {
		flags |= cmd.SysProcAttr.CreationFlags
	}

	var al *windows.ProcThreadAttributeListContainer
	if len(inheritHandles) > 0 {
		al, err = windows.NewProcThreadAttributeList(1)
		if err != nil {
			return fmt.Errorf("proc: NewProcThreadAttributeList: %w", err)
		}
		defer al.Delete()
		if err := al.Update(
			windows.PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
			unsafe.Pointer(&inheritHandles[0]), //nolint:gosec // G103: Win32 handle list requires pointer.
			uintptr(len(inheritHandles))*unsafe.Sizeof(inheritHandles[0]),
		); err != nil {
			return fmt.Errorf("proc: UpdateProcThreadAttribute(HANDLE_LIST): %w", err)
		}
		si.ProcThreadAttributeList = al.List()
		flags |= windows.EXTENDED_STARTUPINFO_PRESENT
	}

	var pi windows.ProcessInformation
	err = windows.CreateProcess(
		appName,
		cmdLine,
		nil,
		nil,
		len(inheritHandles) > 0,
		flags,
		&envBlock[0],
		dirPtr,
		&si.StartupInfo,
		&pi,
	)
	runtime.KeepAlive(inheritHandles)
	runtime.KeepAlive(envBlock)
	if err != nil {
		return fmt.Errorf("proc: CreateProcess: %w", err)
	}
	defer func() { _ = windows.CloseHandle(pi.Thread) }()
	defer func() { _ = windows.CloseHandle(pi.Process) }()

	if err := windows.AssignProcessToJobObject(job, pi.Process); err != nil {
		terminateAndWaitWin(pi.Process)
		return fmt.Errorf("proc: AssignProcessToJobObject(%d): %w", pi.ProcessId, err)
	}
	pid := int(pi.ProcessId)
	proc, err := os.FindProcess(pid)
	if err != nil {
		terminateAndWaitWin(pi.Process)
		return fmt.Errorf("proc: FindProcess(%d): %w", pid, err)
	}
	if _, err := windows.ResumeThread(pi.Thread); err != nil {
		_ = proc.Release()
		terminateAndWaitWin(pi.Process)
		return fmt.Errorf("proc: ResumeThread(%d): %w", pid, err)
	}

	winJobsMu.Lock()
	winJobs[pid] = job
	winJobsMu.Unlock()
	keepJob = true
	cmd.Process = proc
	return nil
}

func dupStdioHandles(cmd *exec.Cmd) (stdinH, stdoutH, stderrH windows.Handle, list []windows.Handle, err error) {
	dup := func(stream any) (windows.Handle, error) {
		h, dErr := dupInheritableStream(stream)
		if dErr != nil {
			return 0, dErr
		}
		if h != 0 {
			list = append(list, h)
		}
		return h, nil
	}
	if stdinH, err = dup(cmd.Stdin); err != nil {
		closeWinHandles(list)
		return 0, 0, 0, nil, err
	}
	if stdoutH, err = dup(cmd.Stdout); err != nil {
		closeWinHandles(list)
		return 0, 0, 0, nil, err
	}
	if stderrH, err = dup(cmd.Stderr); err != nil {
		closeWinHandles(list)
		return 0, 0, 0, nil, err
	}
	return stdinH, stdoutH, stderrH, list, nil
}

func dupInheritableStream(stream any) (windows.Handle, error) {
	if stream == nil {
		return 0, nil
	}
	f, ok := stream.(*os.File)
	if !ok {
		return 0, fmt.Errorf("proc: windows start requires *os.File stdio stream, got %T", stream)
	}
	if f == nil {
		return 0, nil
	}
	rc, err := f.SyscallConn()
	if err != nil {
		return 0, fmt.Errorf("proc: stdio SyscallConn: %w", err)
	}
	var dup windows.Handle
	var dupErr error
	if err := rc.Control(func(fd uintptr) {
		self := windows.CurrentProcess()
		dupErr = windows.DuplicateHandle(self, windows.Handle(fd), self, &dup, 0, true, windows.DUPLICATE_SAME_ACCESS)
	}); err != nil {
		return 0, fmt.Errorf("proc: stdio Control: %w", err)
	}
	if dupErr != nil {
		return 0, fmt.Errorf("proc: DuplicateHandle: %w", dupErr)
	}
	return dup, nil
}

func closeWinHandles(handles []windows.Handle) {
	for _, h := range handles {
		if h != 0 && h != windows.InvalidHandle {
			_ = windows.CloseHandle(h)
		}
	}
}

func terminateAndWaitWin(proc windows.Handle) {
	_ = windows.TerminateProcess(proc, 1)
	_, _ = windows.WaitForSingleObject(proc, windows.INFINITE)
}

func buildWinEnvBlock(env []string) []uint16 {
	if env == nil {
		env = os.Environ()
	}
	type kv struct {
		keyLower string
		entry    string
	}
	seen := make(map[string]int, len(env))
	items := make([]kv, 0, len(env))
	for _, entry := range env {
		if entry == "" || strings.ContainsRune(entry, 0) {
			continue
		}
		eq := strings.IndexByte(entry, '=')
		if eq <= 0 && !(eq == 0 && strings.IndexByte(entry[1:], '=') > 0) {
			continue
		}
		key := entry[:eq]
		if eq == 0 {
			key = entry[:1+strings.IndexByte(entry[1:], '=')]
		}
		kl := strings.ToLower(key)
		if idx, exists := seen[kl]; exists {
			items[idx].entry = entry
			continue
		}
		seen[kl] = len(items)
		items = append(items, kv{keyLower: kl, entry: entry})
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].keyLower < items[j].keyLower
	})
	if len(items) == 0 {
		return []uint16{0, 0}
	}
	var out []uint16
	for _, item := range items {
		out = append(out, utf16.Encode([]rune(item.entry))...)
		out = append(out, 0)
	}
	out = append(out, 0)
	return out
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
