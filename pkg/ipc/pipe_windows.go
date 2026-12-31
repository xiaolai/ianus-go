//go:build windows

package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	windowsPipePrefix = `\\.\pipe\`
	// pipeAccessDuplexOverlapped enables full-duplex asynchronous overlapped I/O.
	pipeAccessDuplexOverlapped = windows.PIPE_ACCESS_DUPLEX | windows.FILE_FLAG_OVERLAPPED
	// pipeModeByteRejectRemote enforces byte-stream mode and refuses remote SMB clients.
	pipeModeByteRejectRemote = windows.PIPE_TYPE_BYTE | windows.PIPE_READMODE_BYTE | windows.PIPE_WAIT | windows.PIPE_REJECT_REMOTE_CLIENTS
	pipeBufferSize           = 64 << 10
)

var (
	modKernel32       = windows.NewLazySystemDLL("kernel32.dll")
	procWaitNamedPipe = modKernel32.NewProc("WaitNamedPipeW")
	procPeekNamedPipe = modKernel32.NewProc("PeekNamedPipe")
)

// CheckServerSocket validates a Windows Named Pipe path without creating it.
func CheckServerSocket(_ context.Context, sockPath string) error {
	_, err := normalizePipeName(sockPath)
	return err
}

// normalizePipeName validates a Windows local Named Pipe path (`\\.\pipe\<name>`).
func normalizePipeName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" {
		return "", fmt.Errorf("%w: empty pipe path", ErrInvalidSocketPath)
	}
	if strings.ContainsRune(name, '\x00') || strings.Contains(name, "..") {
		return "", fmt.Errorf("%w: unsafe pipe path %q", ErrInvalidSocketPath, raw)
	}
	if !strings.HasPrefix(strings.ToLower(name), windowsPipePrefix) {
		return "", fmt.Errorf("%w: windows pipe path must start with %s", ErrInvalidSocketPath, windowsPipePrefix)
	}
	leaf := name[len(windowsPipePrefix):]
	if leaf == "" || strings.ContainsAny(leaf, `\/`) {
		return "", fmt.Errorf("%w: invalid pipe leaf name %q", ErrInvalidSocketPath, leaf)
	}
	return windowsPipePrefix + leaf, nil
}

func currentOwnerSID() (*windows.SID, error) {
	var token windows.Token
	if err := windows.OpenProcessToken(windows.CurrentProcess(), windows.TOKEN_QUERY, &token); err != nil {
		return nil, fmt.Errorf("ipc: OpenProcessToken: %w", err)
	}
	defer func() { _ = token.Close() }()

	tu, err := token.GetTokenUser()
	if err != nil {
		return nil, fmt.Errorf("ipc: GetTokenUser: %w", err)
	}
	sid, err := windows.StringToSid(tu.User.Sid.String())
	if err != nil {
		return nil, fmt.Errorf("ipc: StringToSid: %w", err)
	}
	return sid, nil
}

// buildOwnerOnlyPipeSecurity constructs a SECURITY_ATTRIBUTES granting
// GENERIC_ALL exclusively to the current process owner SID (protected DACL).
func buildOwnerOnlyPipeSecurity() (*windows.SecurityAttributes, error) {
	ownerSID, err := currentOwnerSID()
	if err != nil {
		return nil, err
	}
	sddl := fmt.Sprintf("D:P(A;;GA;;;%s)", ownerSID.String())
	sd, err := windows.SecurityDescriptorFromString(sddl)
	if err != nil {
		return nil, fmt.Errorf("ipc: SecurityDescriptorFromString: %w", err)
	}
	return &windows.SecurityAttributes{
		Length:             uint32(unsafe.Sizeof(windows.SecurityAttributes{})), //nolint:gosec // G103: Win32 SECURITY_ATTRIBUTES.nLength requires struct size.
		SecurityDescriptor: sd,
	}, nil
}

// verifyPipeOwnerDACL verifies that h carries a protected DACL granting access
// exclusively to the current process user SID.
func verifyPipeOwnerDACL(h windows.Handle) error {
	ownerSID, err := currentOwnerSID()
	if err != nil {
		return err
	}
	sd, err := windows.GetSecurityInfo(h, windows.SE_KERNEL_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return fmt.Errorf("ipc: GetSecurityInfo: %w", err)
	}
	ctrl, _, err := sd.Control()
	if err != nil {
		return fmt.Errorf("ipc: sd.Control: %w", err)
	}
	if ctrl&windows.SE_DACL_PRESENT == 0 || ctrl&windows.SE_DACL_PROTECTED == 0 {
		return fmt.Errorf("%w: pipe DACL is not protected", ErrPeerUIDMismatch)
	}
	dacl, _, err := sd.DACL()
	if err != nil {
		return fmt.Errorf("ipc: sd.DACL: %w", err)
	}
	if dacl == nil || dacl.AceCount == 0 {
		return fmt.Errorf("%w: pipe DACL is empty", ErrPeerUIDMismatch)
	}
	for i := uint16(0); i < dacl.AceCount; i++ {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(dacl, uint32(i), &ace); err != nil {
			return fmt.Errorf("ipc: GetAce(%d): %w", i, err)
		}
		if ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE {
			return fmt.Errorf("%w: unexpected pipe ACE type %d", ErrPeerUIDMismatch, ace.Header.AceType)
		}
		sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart)) //nolint:gosec // G103: Win32 ACCESS_ALLOWED_ACE stores variable-length SID starting at SidStart.
		if !sid.Equals(ownerSID) {
			return fmt.Errorf("%w: pipe ACE grants access to %s (expected %s)", ErrPeerUIDMismatch, sid.String(), ownerSID.String())
		}
	}
	return nil
}

// createOwnerNamedPipe creates an overlapped, owner-SID-only duplex Named Pipe
// via CreateNamedPipeW. Only the initial listener instance sets
// FILE_FLAG_FIRST_PIPE_INSTANCE so duplicate servers fail closed.
func createOwnerNamedPipe(pipeName string, firstInstance bool) (windows.Handle, error) {
	canon, err := normalizePipeName(pipeName)
	if err != nil {
		return windows.InvalidHandle, err
	}
	sa, err := buildOwnerOnlyPipeSecurity()
	if err != nil {
		return windows.InvalidHandle, err
	}
	ptr, err := windows.UTF16PtrFromString(canon)
	if err != nil {
		return windows.InvalidHandle, fmt.Errorf("%w: %w", ErrInvalidSocketPath, err)
	}
	flags := uint32(pipeAccessDuplexOverlapped)
	if firstInstance {
		flags |= windows.FILE_FLAG_FIRST_PIPE_INSTANCE
	}
	h, err := windows.CreateNamedPipe(
		ptr,
		flags,
		pipeModeByteRejectRemote,
		windows.PIPE_UNLIMITED_INSTANCES,
		pipeBufferSize,
		pipeBufferSize,
		0,
		sa,
	)
	if err != nil {
		if firstInstance && errors.Is(err, windows.ERROR_ACCESS_DENIED) {
			return windows.InvalidHandle, fmt.Errorf("%w: %s", ErrSocketInUse, canon)
		}
		return windows.InvalidHandle, fmt.Errorf("ipc: CreateNamedPipeW %s: %w", canon, err)
	}
	return h, nil
}

func waitNamedPipe(ptr *uint16, timeoutMs uint32) error {
	r1, _, callErr := procWaitNamedPipe.Call(uintptr(unsafe.Pointer(ptr)), uintptr(timeoutMs)) //nolint:gosec // G103: Win32 WaitNamedPipeW requires UTF-16 pipe name pointer.
	if r1 == 0 {
		return callErr
	}
	return nil
}

func peekNamedPipe(h windows.Handle) error {
	var avail uint32
	r1, _, callErr := procPeekNamedPipe.Call(
		uintptr(h),
		0,
		0,
		0,
		uintptr(unsafe.Pointer(&avail)), //nolint:gosec // G103: Win32 PeekNamedPipe writes available byte count.
		0,
	)
	if r1 == 0 {
		return callErr
	}
	return nil
}

func closeWinHandle(h windows.Handle) {
	if h != 0 && h != windows.InvalidHandle {
		_ = windows.CloseHandle(h)
	}
}

func unmarshalOptionalParams(raw json.RawMessage, dst any) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidParams, err)
	}
	return nil
}

func marshalResult(id string, v any, err error) Response {
	if err != nil {
		return Response{ID: id, Error: toRPCError("handler_error", err)}
	}
	raw, mErr := marshalJSONNoEscape(v)
	if mErr != nil {
		return Response{ID: id, Error: toRPCError("internal_error", mErr)}
	}
	return Response{ID: id, Result: raw}
}

func toRPCError(code string, err error) *RPCError {
	if err == nil {
		return nil
	}
	var rpcErr *RPCError
	if errors.As(err, &rpcErr) {
		return rpcErr
	}
	return &RPCError{Code: code, Message: err.Error()}
}
