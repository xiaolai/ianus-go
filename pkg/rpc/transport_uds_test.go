//go:build unix

package rpc_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "ig-uds-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func startUDSServer(t *testing.T, sockPath string, handler func(net.Conn)) {
	t.Helper()
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("net.Listen unix %q: %v", sockPath, err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				handler(c)
			}(nc)
		}
	}()
}

func TestDialUnixSocketRoundTripAndOversized(t *testing.T) {
	sock := filepath.Join(shortTempDir(t), "rpc.sock")
	startUDSServer(t, sock, func(nc net.Conn) {
		sc := bufio.NewScanner(nc)
		for sc.Scan() {
			var req struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
				return
			}
			switch req.Method {
			case "ping":
				_, _ = io.WriteString(nc, `{"jsonrpc":"2.0","method":"event/ping"}`+"\n")
				_, _ = fmt.Fprintf(nc, `{"jsonrpc":"2.0","id":%s,"result":{"pong":true}}`+"\n", req.ID.String())
			case "oversize":
				big := `{"jsonrpc":"2.0","id":` + req.ID.String() + `,"result":{"blob":"` + strings.Repeat("a", 256) + `"}}` + "\n"
				_, _ = io.WriteString(nc, big)
				_, _ = fmt.Fprintf(nc, `{"jsonrpc":"2.0","id":%s,"result":{"recovered":true}}`+"\n", req.ID.String())
			}
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var (
		mu       sync.Mutex
		sawLarge bool
	)
	notifCh := make(chan string, 1)
	conn, err := rpc.DialUnixSocket(ctx, sock, rpc.ConnOptions{
		MaxFrameBytes: 128,
		MaxJSONDepth:  8,
		OnNotification: func(n rpc.IncomingNotification) {
			notifCh <- n.Method
		},
		OnMalformed: func(mErr error, _ json.RawMessage) {
			if errors.Is(mErr, rpc.ErrFrameTooLarge) {
				mu.Lock()
				sawLarge = true
				mu.Unlock()
			}
		},
	})
	if err != nil {
		t.Fatalf("DialUnixSocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	var pong struct {
		Pong bool `json:"pong"`
	}
	if err := conn.Call(ctx, "ping", nil, &pong); err != nil || !pong.Pong {
		t.Fatalf("ping failed: pong=%+v err=%v", pong, err)
	}
	if err := conn.DrainNotifications(ctx); err != nil {
		t.Fatalf("DrainNotifications: %v", err)
	}
	select {
	case m := <-notifCh:
		if m != "event/ping" {
			t.Fatalf("notif = %q, want event/ping", m)
		}
	default:
		t.Fatal("expected event/ping notification")
	}

	// Oversized response triggers ErrFrameTooLarge; subsequent frame on same stream stays aligned.
	var rec struct {
		Recovered bool `json:"recovered"`
	}
	if err := conn.Call(ctx, "oversize", nil, &rec); err != nil || !rec.Recovered {
		t.Fatalf("oversize recovery failed: rec=%+v err=%v", rec, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !sawLarge {
		t.Fatal("expected ErrFrameTooLarge reported via OnMalformed")
	}
}

func TestDialUnixSocketRejectsBadPathsAndSymlink(t *testing.T) {
	ctx := context.Background()
	dir := shortTempDir(t)

	if _, err := rpc.DialUnixSocket(ctx, "", rpc.ConnOptions{}); !errors.Is(err, rpc.ErrInvalidSocketPath) {
		t.Fatalf("empty path err = %v, want ErrInvalidSocketPath", err)
	}
	if _, err := rpc.DialUnixSocket(ctx, "/tmp/bad\x00.sock", rpc.ConnOptions{}); !errors.Is(err, rpc.ErrInvalidSocketPath) {
		t.Fatalf("NUL path err = %v, want ErrInvalidSocketPath", err)
	}

	tooLong := filepath.Join(dir, strings.Repeat("a", rpc.MaxUnixSunPathLen)+".sock")
	if _, err := rpc.DialUnixSocket(ctx, tooLong, rpc.ConnOptions{}); !errors.Is(err, rpc.ErrSocketPathTooLong) {
		t.Fatalf("long path err = %v, want ErrSocketPathTooLong", err)
	}

	regular := filepath.Join(dir, "not-a-socket")
	if err := os.WriteFile(regular, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := rpc.DialUnixSocket(ctx, regular, rpc.ConnOptions{}); !errors.Is(err, rpc.ErrInvalidSocketPath) {
		t.Fatalf("regular file err = %v, want ErrInvalidSocketPath", err)
	}

	realSock := filepath.Join(dir, "real.sock")
	startUDSServer(t, realSock, func(nc net.Conn) { _, _ = io.Copy(io.Discard, nc) })
	linkSock := filepath.Join(dir, "link.sock")
	if err := os.Symlink(realSock, linkSock); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if _, err := rpc.DialUnixSocket(ctx, linkSock, rpc.ConnOptions{}); !errors.Is(err, rpc.ErrSymlinkRefused) {
		t.Fatalf("symlink err = %v, want ErrSymlinkRefused", err)
	}
}
