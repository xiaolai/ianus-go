package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/ipc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const windowsPipePrefix = `\\.\pipe\`

func isWindowsPipePath(p string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(p)), windowsPipePrefix)
}

func defaultDaemonSocketForOS(goos, home string) string {
	if goos == "windows" {
		sum := sha256.Sum256([]byte(filepath.Clean(home)))
		return windowsPipePrefix + "ianus-" + hex.EncodeToString(sum[:4])
	}
	return filepath.Join(home, "run", "ianus.sock")
}

func resolveDaemonSocketForOS(goos, socketFlag, home string) (string, error) {
	if s := strings.TrimSpace(socketFlag); s != "" {
		if goos == "windows" && isWindowsPipePath(s) {
			return s, nil
		}
		return filepath.Abs(filepath.Clean(s))
	}
	def := defaultDaemonSocketForOS(goos, home)
	if goos == "windows" {
		return def, nil
	}
	return filepath.Abs(filepath.Clean(def))
}

func defaultDaemonSocket(home string) string {
	return defaultDaemonSocketForOS(goruntime.GOOS, home)
}

func resolveDaemonSocket(socketFlag, home string) (string, error) {
	return resolveDaemonSocketForOS(goruntime.GOOS, socketFlag, home)
}

func cmdDaemon(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	fs.Usage = func() {
		_, _ = fmt.Fprintln(fs.Output(), "usage: ianus daemon [--socket <path>] [--db <path>] [--home <dir>] [--mode isolated|native] [--inherit-proxy] [--proxy <url>] [--json]")
		_, _ = fmt.Fprintln(fs.Output(), "serves owner-only local IPC (AF_UNIX on Unix; owner-SID Named Pipe on Windows; fail-closed elsewhere) until SIGINT/SIGTERM")
		fs.PrintDefaults()
	}
	socketFlag := fs.String("socket", "", `IPC socket/pipe path (default <home>/run/ianus.sock on Unix max 103 bytes, \\.\pipe\ianus-<hash> on Windows)`)
	dbFlag := fs.String("db", "", "SQLite journal path override (default <home>/runtime.db)")
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	mode := fs.String("mode", "isolated", "default isolation mode: isolated|native")
	asJSON := fs.Bool("json", false, "emit JSON readiness output")
	var pf proxyFlags
	pf.register(fs)
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("daemon accepts no positional arguments")}
	}
	proxyCfg, err := pf.validatedConfig()
	if err != nil {
		return &exitCodeError{code: 2, err: err}
	}
	isoMode, err := parseIsolationMode(*mode)
	if err != nil {
		return &exitCodeError{code: 2, err: err}
	}
	resolvedHome, err := resolveRuntimeHome(*home)
	if err != nil {
		return err
	}
	dbPath := strings.TrimSpace(*dbFlag)
	if dbPath == "" {
		dbPath = filepath.Join(resolvedHome, "runtime.db")
	} else {
		dbPath, err = filepath.Abs(filepath.Clean(dbPath))
		if err != nil {
			return err
		}
	}
	sockPath, err := resolveDaemonSocket(*socketFlag, resolvedHome)
	if err != nil {
		return err
	}
	if goruntime.GOOS != "windows" && len(sockPath) > ipc.MaxSocketPathBytes {
		return fmt.Errorf("daemon socket path %q (%d bytes) exceeds %d-byte limit; pass --socket <short-path>", sockPath, len(sockPath), ipc.MaxSocketPathBytes)
	}
	if err := ipc.CheckServerSocket(ctx, sockPath); err != nil {
		return err
	}

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = resolvedHome
	cfg.DBPath = dbPath
	cfg.Proxy = proxyCfg
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	return serveDaemon(ctx, rt, sockPath, dbPath, resolvedHome, isoMode, *asJSON, stdout)
}

func serveDaemon(ctx context.Context, rt *runtime.Runtime, sockPath, dbPath, home string, mode state.IsolationMode, asJSON bool, stdout io.Writer) error {
	handler := &runtimeIPCHandler{rt: rt, defaultMode: mode}
	srv, err := ipc.NewServer(ipc.ServerConfig{
		SocketPath: sockPath,
		Handler:    handler,
	})
	if err != nil {
		return err
	}
	if err := srv.Listen(ctx); err != nil {
		return err
	}
	defer func() { _ = srv.Close() }()

	if asJSON {
		ready := struct {
			OK      bool   `json:"ok"`
			Socket  string `json:"socket"`
			DB      string `json:"db"`
			Home    string `json:"home"`
			Mode    string `json:"mode"`
			PID     int    `json:"pid"`
			Version string `json:"version"`
		}{
			OK:      true,
			Socket:  srv.Addr(),
			DB:      dbPath,
			Home:    home,
			Mode:    mode.String(),
			PID:     os.Getpid(),
			Version: runtime.Version,
		}
		if err := writeJSON(stdout, ready); err != nil {
			return err
		}
	} else {
		_, _ = fmt.Fprintf(stdout, "ianus daemon listening socket=%s db=%s mode=%s pid=%d version=%s\n",
			srv.Addr(), dbPath, mode.String(), os.Getpid(), runtime.Version)
	}
	return srv.Serve(ctx)
}

func parseIsolationMode(raw string) (state.IsolationMode, error) {
	switch strings.TrimSpace(raw) {
	case "isolated":
		return state.IsolationIsolated, nil
	case "native":
		return state.IsolationNative, nil
	default:
		return 0, fmt.Errorf("invalid mode %q (expected isolated|native)", raw)
	}
}
