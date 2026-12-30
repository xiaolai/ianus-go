package rpc

import "errors"

// MaxUnixSunPathLen enforces macOS sockaddr_un.sun_path safety (104 bytes incl. NUL).
const MaxUnixSunPathLen = 103

var (
	// ErrInvalidSocketPath is returned when a Unix socket path is empty, contains NUL, or is not a socket.
	ErrInvalidSocketPath = errors.New("rpc: invalid unix socket path")
	// ErrSocketPathTooLong is returned when a Unix socket path exceeds MaxUnixSunPathLen bytes.
	ErrSocketPathTooLong = errors.New("rpc: unix socket path exceeds 103-byte sun_path limit")
	// ErrSymlinkRefused is returned when a Unix socket path is a symlink.
	ErrSymlinkRefused = errors.New("rpc: symlink unix socket path refused")
	// ErrPeerUIDMismatch is returned when the Unix socket peer effective UID differs from os.Geteuid().
	ErrPeerUIDMismatch = errors.New("rpc: unix socket peer uid mismatch")
	// ErrUnsupportedPlatform is returned when Unix domain socket transport or peer credential checks are unsupported.
	ErrUnsupportedPlatform = errors.New("rpc: unix socket transport unsupported on this platform")
)
