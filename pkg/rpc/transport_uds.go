//go:build unix

package rpc

import (
	"context"
	"fmt"
	"math"
	"net"
	"os"
	"strings"
)

// DialUnixSocket connects to a local Unix domain socket after validating the
// 103-byte sun_path limit, refusing symlinks and non-socket files, verifying
// peer effective UID matches os.Geteuid(), and re-checking leaf identity to
// guard against path swaps during connect. Frames use stdio NDJSON rules
// (4 MiB default cap and JSON depth guard).
func DialUnixSocket(ctx context.Context, sockPath string, opts ConnOptions) (*Conn, error) {
	if sockPath == "" || strings.ContainsRune(sockPath, 0) {
		return nil, fmt.Errorf("%w: empty or contains NUL", ErrInvalidSocketPath)
	}
	if len(sockPath) > MaxUnixSunPathLen {
		return nil, fmt.Errorf("%w: len=%d > %d", ErrSocketPathTooLong, len(sockPath), MaxUnixSunPathLen)
	}
	fi, err := lstatSocketNoFollow(sockPath)
	if err != nil {
		return nil, err
	}

	euid := os.Geteuid()
	if euid < 0 || uint64(euid) > math.MaxUint32 {
		return nil, fmt.Errorf("%w: invalid process euid %d", ErrPeerUIDMismatch, euid)
	}
	wantUID := uint32(euid)

	var d net.Dialer
	nc, err := d.DialContext(ctx, "unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("rpc: dial unix socket: %w", err)
	}

	if err := verifyPeerUID(nc, wantUID); err != nil {
		_ = nc.Close()
		return nil, err
	}

	fiAfter, err := lstatSocketNoFollow(sockPath)
	if err != nil {
		_ = nc.Close()
		return nil, err
	}
	if !os.SameFile(fi, fiAfter) {
		_ = nc.Close()
		return nil, fmt.Errorf("%w: socket path changed during connect", ErrSymlinkRefused)
	}

	return NewConn(nc, opts), nil
}

func lstatSocketNoFollow(sockPath string) (os.FileInfo, error) {
	fi, err := os.Lstat(sockPath) //nolint:gosec // G703: leaf symlink check required before unix socket dial
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSocketPath, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %q", ErrSymlinkRefused, sockPath)
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return nil, fmt.Errorf("%w: %q is not a unix socket", ErrInvalidSocketPath, sockPath)
	}
	return fi, nil
}
