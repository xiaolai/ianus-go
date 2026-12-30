//go:build darwin || linux

package rpc

import (
	"errors"
	"math"
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestVerifyPeerUIDMismatch(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "ig-peer-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	sock := filepath.Join(dir, "peer.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		c, aErr := ln.Accept()
		if aErr == nil {
			_ = c.Close()
		}
	}()

	nc, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = nc.Close() }()

	rawEUID := os.Geteuid()
	if rawEUID < 0 || uint64(rawEUID) > math.MaxUint32 {
		t.Fatalf("unexpected euid %d", rawEUID)
	}
	euid := uint32(rawEUID) //nolint:gosec // G115: bounds-checked above against [0, math.MaxUint32]
	if err := verifyPeerUID(nc, euid); err != nil {
		t.Fatalf("verifyPeerUID(same euid=%d): %v", euid, err)
	}
	wrongUID := euid + 1
	if err := verifyPeerUID(nc, wrongUID); !errors.Is(err, ErrPeerUIDMismatch) {
		t.Fatalf("verifyPeerUID(wrong=%d) err = %v, want ErrPeerUIDMismatch", wrongUID, err)
	}
}
