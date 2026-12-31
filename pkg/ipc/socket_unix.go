//go:build unix

package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func validateSocketPath(sockPath string) (string, error) {
	if strings.TrimSpace(sockPath) == "" {
		return "", fmt.Errorf("%w: empty socket path", ErrInvalidSocketPath)
	}
	absPath, err := filepath.Abs(filepath.Clean(sockPath))
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidSocketPath, err)
	}
	if len(absPath) > MaxSocketPathBytes {
		return "", fmt.Errorf("%w (%d > %d)", ErrSocketPathTooLong, len(absPath), MaxSocketPathBytes)
	}
	return absPath, nil
}

// CheckServerSocket validates a server socket path (length, symlink, existing
// directory permissions, and existing socket state) strictly read-only without
// creating directories or modifying filesystem permissions.
func CheckServerSocket(ctx context.Context, sockPath string) error {
	absPath, err := validateSocketPath(sockPath)
	if err != nil {
		return err
	}
	return checkSocketEndpoint(ctx, absPath, false)
}

func prepareSocketEndpoint(ctx context.Context, absPath string) error {
	return checkSocketEndpoint(ctx, absPath, true)
}

func checkSocketEndpoint(ctx context.Context, absPath string, mutate bool) error {
	dir := filepath.Dir(absPath)
	dirInfo, err := os.Lstat(dir)
	switch {
	case os.IsNotExist(err):
		if !mutate {
			return nil
		}
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return fmt.Errorf("ipc: mkdir socket dir %s: %w", dir, mkErr)
		}
		if chErr := os.Chmod(dir, 0o700); chErr != nil { //nolint:gosec // Socket directory requires 0o700 owner search bit.
			return fmt.Errorf("ipc: chmod socket dir %s: %w", dir, chErr)
		}
	case err != nil:
		return fmt.Errorf("ipc: lstat socket dir %s: %w", dir, err)
	default:
		if dirInfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink parent directory %s (use a non-symlink path such as under $HOME/.codices/run/ or /private/tmp/...)", ErrSymlinkSocket, dir)
		}
		if !dirInfo.IsDir() {
			return fmt.Errorf("%w: parent %s is not a directory", ErrNotSocket, dir)
		}
		if st, ok := dirInfo.Sys().(*syscall.Stat_t); ok && int64(st.Uid) != int64(os.Geteuid()) {
			return fmt.Errorf("%w: directory owner %d != %d", ErrPeerUIDMismatch, st.Uid, os.Geteuid())
		}
		if perm := dirInfo.Mode().Perm(); perm != 0o700 {
			return fmt.Errorf("%w: parent directory %s has mode %04o (expected 0700)", ErrInvalidSocketPath, dir, perm)
		}
	}

	info, err := os.Lstat(absPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("ipc: lstat socket %s: %w", absPath, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s (use a non-symlink path such as under $HOME/.codices/run/ or /private/tmp/...)", ErrSymlinkSocket, absPath)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("%w: %s", ErrNotSocket, absPath)
	}

	probeCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	probeConn, dialErr := (&net.Dialer{}).DialContext(probeCtx, "unix", absPath)
	if dialErr == nil {
		_ = probeConn.Close()
		return fmt.Errorf("%w: %s", ErrSocketInUse, absPath)
	}
	if errors.Is(dialErr, syscall.ECONNREFUSED) || errors.Is(dialErr, syscall.ENOENT) {
		if !mutate {
			return nil
		}
		if rmErr := os.Remove(absPath); rmErr != nil && !os.IsNotExist(rmErr) {
			return fmt.Errorf("ipc: remove stale socket %s: %w", absPath, rmErr)
		}
		return nil
	}
	return fmt.Errorf("ipc: probe existing socket %s: %w", absPath, dialErr)
}

func verifyPeerConn(conn *net.UnixConn) error {
	rawConn, err := conn.SyscallConn()
	if err != nil {
		return fmt.Errorf("ipc: syscall conn: %w", err)
	}
	var (
		peerUID uint32
		peerErr error
	)
	if ctrlErr := rawConn.Control(func(fd uintptr) {
		peerUID, peerErr = peerUIDFromFD(fd)
	}); ctrlErr != nil {
		return fmt.Errorf("ipc: control fd: %w", ctrlErr)
	}
	if peerErr != nil {
		return peerErr
	}
	return checkPeerUID(peerUID)
}

func checkPeerUID(uid uint32) error {
	if int64(uid) != int64(os.Geteuid()) {
		return fmt.Errorf("%w: peer=%d owner=%d", ErrPeerUIDMismatch, uid, os.Geteuid())
	}
	return nil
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
