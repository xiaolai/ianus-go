package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestCLIProxyInvalidRejectedWithoutCreatingDB(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		args []string
	}{
		{"probe bad scheme", []string{"--proxy", "ftp://bad:123"}},
		{"probe missing host", []string{"--proxy", "http://"}},
		{"probe ctrl char", []string{"--proxy", "http://127.0.0.1:7890\n"}},
		{"run bad scheme", []string{"--proxy", "ftp://bad:123", "hello"}},
		{"run missing host", []string{"--proxy", "https://", "hello"}},
		{"run ctrl char", []string{"--proxy", "http://127.0.0.1:7890\r", "hello"}},
		{"daemon bad scheme", []string{"--proxy", "ftp://bad:123"}},
		{"daemon missing host", []string{"--proxy", "socks5://"}},
		{"daemon ctrl char", []string{"--proxy", "socks5h://127.0.0.1:1080\x00"}},
	}

	for _, tc := range cases {
		home := t.TempDir()
		args := append([]string{"--home", home}, tc.args...)
		var out, errBuf bytes.Buffer
		var err error
		switch {
		case tc.name[:5] == "probe":
			err = cmdProbeWithRunner(ctx, args, nil, &out, &errBuf)
		case tc.name[:3] == "run":
			err = cmdRun(ctx, args, &out, &errBuf)
		default:
			err = cmdDaemon(ctx, args, &out, &errBuf)
		}
		var ec *exitCodeError
		if !errors.As(err, &ec) || ec.code != 2 || !errors.Is(err, account.ErrInvalidProxyConfig) {
			t.Fatalf("%s: expected exitCodeError(2, ErrInvalidProxyConfig), got %v", tc.name, err)
		}
		if _, statErr := os.Stat(filepath.Join(home, "runtime.db")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("%s: created runtime.db (stat err=%v)", tc.name, statErr)
		}
	}
}

func TestCLIProbeAndDaemonAndRunProxyFlags(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "claude-cli-proxy",
			Provider:  account.ProviderClaude,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthUnknown,
		},
	}); err != nil {
		t.Fatal(err)
	}
	_ = rt.Close(ctx)

	var seenEnv []string
	runner := cliFakeRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		seenEnv = append([]string(nil), spec.Env...)
		return quota.RunResult{ExitCode: 1, Stdout: []byte(`{"loggedIn":false,"authMethod":"none"}`)}, nil
	}}

	// probe --proxy
	var out, errBuf bytes.Buffer
	const explicitURL = "http://127.0.0.1:7890"
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--account", "claude-cli-proxy", "--proxy", explicitURL, "--no-persist"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("cmdProbe --proxy: %v (stderr=%s)", err, errBuf.String())
	}
	for _, want := range []string{"HTTP_PROXY=" + explicitURL, "HTTPS_PROXY=" + explicitURL, "ALL_PROXY=" + explicitURL, "http_proxy=" + explicitURL, "https_proxy=" + explicitURL, "all_proxy=" + explicitURL} {
		if !slices.Contains(seenEnv, want) {
			t.Fatalf("probe --proxy missing %q in env %v", want, seenEnv)
		}
	}

	// probe --inherit-proxy
	t.Setenv("HTTPS_PROXY", "https://inherited.example:8443")
	t.Setenv("NO_PROXY", "localhost")
	seenEnv = nil
	out.Reset()
	errBuf.Reset()
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--account", "claude-cli-proxy", "--inherit-proxy", "--no-persist"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("cmdProbe --inherit-proxy: %v (stderr=%s)", err, errBuf.String())
	}
	for _, want := range []string{"HTTPS_PROXY=https://inherited.example:8443", "https_proxy=https://inherited.example:8443", "NO_PROXY=localhost", "no_proxy=localhost"} {
		if !slices.Contains(seenEnv, want) {
			t.Fatalf("probe --inherit-proxy missing %q in env %v", want, seenEnv)
		}
	}

	// run refuses combining --proxy with --socket.
	out.Reset()
	errBuf.Reset()
	err = cmdRun(ctx, []string{"--home", home, "--socket", filepath.Join(home, "x.sock"), "--proxy", explicitURL, "hi"}, &out, &errBuf)
	var ec *exitCodeError
	if !errors.As(err, &ec) || ec.code != 2 {
		t.Fatalf("run --proxy --socket expected exitCodeError(2), got %v", err)
	}

	// daemon accepts --proxy and --inherit-proxy and reports v1.1.1 readiness.
	runHome := t.TempDir()
	sockDir, sErr := os.MkdirTemp("/tmp", "ipx-*")
	if sErr == nil {
		t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
		sock := filepath.Join(sockDir, "d.sock")
		dCtx, dCancel := context.WithCancel(ctx)
		pr, pw := io.Pipe()
		dDone := make(chan error, 1)
		go func() {
			defer func() { _ = pw.Close() }()
			dDone <- cmdDaemon(dCtx, []string{"--home", runHome, "--socket", sock, "--proxy", explicitURL, "--inherit-proxy", "--json"}, pw, &errBuf)
		}()
		readyLine, rErr := bufio.NewReader(pr).ReadString('\n')
		if rErr != nil {
			dCancel()
			t.Fatalf("read daemon ready line: %v (stderr=%s)", rErr, errBuf.String())
		}
		var ready struct {
			OK      bool   `json:"ok"`
			Version string `json:"version"`
		}
		if err := json.Unmarshal([]byte(readyLine), &ready); err != nil || !ready.OK || ready.Version != "1.1.1" {
			dCancel()
			t.Fatalf("unexpected daemon ready JSON %q err=%v", readyLine, err)
		}
		dCancel()
		select {
		case dErr := <-dDone:
			if dErr != nil && !errors.Is(dErr, context.Canceled) {
				t.Fatalf("cmdDaemon returned %v", dErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("cmdDaemon did not exit on cancel")
		}
	}

	// Verify cmdRun accepts --proxy and --inherit-proxy and proceeds cleanly past flag validation.
	out.Reset()
	errBuf.Reset()
	missingBin := filepath.Join(t.TempDir(), "no-such-binary")
	err = cmdRun(ctx, []string{"--home", t.TempDir(), "--provider", "codex", "--binary", missingBin, "--proxy", explicitURL, "--inherit-proxy", "hello"}, &out, &errBuf)
	if err == nil {
		t.Fatal("expected missing binary error from cmdRun")
	}
	if errors.As(err, &ec) && ec.code == 2 {
		t.Fatalf("cmdRun unexpectedly rejected valid proxy flags: %v", err)
	}
}
