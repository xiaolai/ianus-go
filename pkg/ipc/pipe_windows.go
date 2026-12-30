//go:build windows

package ipc

import (
	"context"
	"fmt"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	windowsPipePrefix = `\\.\pipe\`
	// pipeAccessDuplexFirst mirrors Win32 PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE.
	pipeAccessDuplexFirst = windows.PIPE_ACCESS_DUPLEX | windows.FILE_FLAG_FIRST_PIPE_INSTANCE
	pipeModeByteWait      = windows.PIPE_TYPE_BYTE | windows.PIPE_READMODE_BYTE | windows.PIPE_WAIT
)

// Server is an owner-SID Windows Named Pipe IPC seam.
//
// NOTE: The owner-only SDDL CreateNamedPipeW helper below compiles and vets on
// Windows, but the asynchronous overlapped NDJSON accept/read/write loop has
// not yet been live-verified on a Windows host. All constructors and RPC entry
// points therefore fail closed with ErrUnsupportedPlatform until Windows CI
// verifies end-to-end framing and cancellation.
type Server struct {
	addr string
}

// CheckServerSocket validates a Windows pipe path without creating it.
func CheckServerSocket(_ context.Context, sockPath string) error {
	if _, err := normalizePipeName(sockPath); err != nil {
		return err
	}
	return fmt.Errorf("%w: windows named pipe server loop not yet live-verified", ErrUnsupportedPlatform)
}

// NewServer fails closed with ErrUnsupportedPlatform on Windows until the
// Named Pipe framing loop is live-verified on Windows CI.
func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.Handler == nil {
		return nil, fmt.Errorf("%w: handler is required", ErrInvalidParams)
	}
	if _, err := normalizePipeName(cfg.SocketPath); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("%w: windows named pipe server loop not yet live-verified", ErrUnsupportedPlatform)
}

// Addr returns the configured pipe path.
func (s *Server) Addr() string { return s.addr }

// Listen returns ErrUnsupportedPlatform on Windows.
func (s *Server) Listen(context.Context) error { return ErrUnsupportedPlatform }

// ListenAndServe returns ErrUnsupportedPlatform on Windows.
func (s *Server) ListenAndServe(context.Context) error { return ErrUnsupportedPlatform }

// Serve returns ErrUnsupportedPlatform on Windows.
func (s *Server) Serve(context.Context) error { return ErrUnsupportedPlatform }

// Close is a no-op on Windows.
func (s *Server) Close() error { return nil }

// Client is a fail-closed Windows Named Pipe client seam.
type Client struct{}

// Subscription is a fail-closed Windows Named Pipe subscription seam.
type Subscription struct{}

// Dial fails closed with ErrUnsupportedPlatform on Windows until the Named Pipe
// transport is live-verified on Windows CI.
func Dial(context.Context, string, ...ClientOption) (*Client, error) {
	return nil, fmt.Errorf("%w: windows named pipe client not yet live-verified", ErrUnsupportedPlatform)
}

// Ping returns ErrUnsupportedPlatform on Windows.
func (c *Client) Ping(context.Context) (PingResult, error) {
	return PingResult{}, ErrUnsupportedPlatform
}

// PS returns ErrUnsupportedPlatform on Windows.
func (c *Client) PS(context.Context) (PSResult, error) {
	return PSResult{}, ErrUnsupportedPlatform
}

// Probe returns ErrUnsupportedPlatform on Windows.
func (c *Client) Probe(context.Context, ProbeRequest) (ProbeResult, error) {
	return ProbeResult{}, ErrUnsupportedPlatform
}

// CancelTurn returns ErrUnsupportedPlatform on Windows.
func (c *Client) CancelTurn(context.Context, string) (CancelTurnResult, error) {
	return CancelTurnResult{}, ErrUnsupportedPlatform
}

// RunTurn returns ErrUnsupportedPlatform on Windows.
func (c *Client) RunTurn(context.Context, RunTurnRequest) (RunTurnResult, error) {
	return RunTurnResult{}, ErrUnsupportedPlatform
}

// Subscribe returns ErrUnsupportedPlatform on Windows.
func (c *Client) Subscribe(context.Context, SubscribeRequest) (*Subscription, error) {
	return nil, ErrUnsupportedPlatform
}

// Close returns nil on Windows.
func (c *Client) Close() error { return nil }

// Messages returns nil on Windows.
func (s *Subscription) Messages() <-chan StreamMessage { return nil }

// Err returns ErrUnsupportedPlatform on Windows.
func (s *Subscription) Err() error { return ErrUnsupportedPlatform }

// Close returns nil on Windows.
func (s *Subscription) Close() error { return nil }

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

// buildOwnerOnlyPipeSecurity constructs a SECURITY_ATTRIBUTES granting
// GENERIC_ALL exclusively to the current process owner SID (protected DACL).
func buildOwnerOnlyPipeSecurity() (*windows.SecurityAttributes, error) {
	var token windows.Token
	if err := windows.OpenProcessToken(windows.CurrentProcess(), windows.TOKEN_QUERY, &token); err != nil {
		return nil, fmt.Errorf("ipc: OpenProcessToken: %w", err)
	}
	defer func() { _ = token.Close() }()

	tu, err := token.GetTokenUser()
	if err != nil {
		return nil, fmt.Errorf("ipc: GetTokenUser: %w", err)
	}
	sddl := fmt.Sprintf("D:P(A;;GA;;;%s)", tu.User.Sid.String())
	sd, err := windows.SecurityDescriptorFromString(sddl)
	if err != nil {
		return nil, fmt.Errorf("ipc: SecurityDescriptorFromString: %w", err)
	}
	return &windows.SecurityAttributes{
		Length:             uint32(unsafe.Sizeof(windows.SecurityAttributes{})), //nolint:gosec // G103: Win32 SECURITY_ATTRIBUTES.nLength requires struct size.
		SecurityDescriptor: sd,
	}, nil
}

// createOwnerNamedPipe creates a first-instance, owner-SID-only duplex Named
// Pipe via CreateNamedPipeW. Kept ready for future live-verified Windows wiring.
func createOwnerNamedPipe(pipeName string) (windows.Handle, error) {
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
	h, err := windows.CreateNamedPipe(
		ptr,
		pipeAccessDuplexFirst,
		pipeModeByteWait,
		windows.PIPE_UNLIMITED_INSTANCES,
		DefaultMaxFrameBytes,
		DefaultMaxFrameBytes,
		0,
		sa,
	)
	if err != nil {
		return windows.InvalidHandle, fmt.Errorf("ipc: CreateNamedPipeW %s: %w", canon, err)
	}
	return h, nil
}
