package runtime_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestOpenRejectsInvalidProxyBeforeCreatingDB(t *testing.T) {
	ctx := context.Background()
	cases := []account.ProxyConfig{
		{HTTPProxy: "ftp://user:secret@127.0.0.1:21"}, //nolint:gosec // G101: synthetic test URL
		{HTTPSProxy: "https://"},
		{ALLProxy: "socks5://127.0.0.1:1080\n"},
		{NoProxy: "localhost\x00"},
	}
	for _, proxyCfg := range cases {
		home := t.TempDir()
		cfg := runtime.DefaultConfig()
		cfg.HomeDir = home
		cfg.Proxy = proxyCfg
		rt, err := runtime.Open(ctx, cfg)
		if !errors.Is(err, account.ErrInvalidProxyConfig) || rt != nil {
			t.Fatalf("runtime.Open(%+v) = (%v, %v), want ErrInvalidProxyConfig", proxyCfg, rt, err)
		}
		if _, statErr := os.Stat(filepath.Join(home, "runtime.db")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("runtime.Open(%+v) created runtime.db (stat err=%v)", proxyCfg, statErr)
		}
	}
	t.Setenv("HTTPS_PROXY", "ftp://proxy.invalid:8080")
	home := t.TempDir()
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.Proxy = account.ProxyConfig{InheritHost: true}
	if rt, err := runtime.Open(ctx, cfg); !errors.Is(err, account.ErrInvalidProxyConfig) || rt != nil {
		t.Fatalf("runtime.Open(invalid inherited) = (%v, %v), want ErrInvalidProxyConfig", rt, err)
	}
	if _, statErr := os.Stat(filepath.Join(home, "runtime.db")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("runtime.Open(invalid inherited) created runtime.db (stat err=%v)", statErr)
	}
}

func TestProbeAccountIsolatedProxyAndCredentialRedaction(t *testing.T) {
	const (
		proxyCredUserPass = "puser:ppass9911"                       //nolint:gosec // G101: synthetic test credential
		proxyCredPass     = "ppass9911"                             //nolint:gosec // G101: synthetic test credential
		proxyURL          = "http://puser:ppass9911@127.0.0.1:7890" //nolint:gosec // G101: synthetic test URL
	)

	t.Setenv("HTTPS_PROXY", "https://host-leak.example:8443")

	var gotEnv []string
	runner := funcQuotaRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		gotEnv = append([]string(nil), spec.Env...)
		return quota.RunResult{
			ExitCode: 1,
			Stderr:   []byte("dial failed via " + proxyURL + " rejected " + proxyCredPass),
		}, nil
	}}

	ctx := context.Background()

	// 1. Explicit proxy flows into ProbeAccount env and credentials are redacted from obs.Error and activity logs.
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = t.TempDir()
	cfg.GOOS = "darwin"
	cfg.QuotaRunner = runner
	cfg.Proxy = account.ProxyConfig{
		HTTPProxy:  proxyURL,
		HTTPSProxy: proxyURL,
		ALLProxy:   proxyURL,
	}
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	t.Cleanup(func() {
		cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(cCtx)
	})

	sub := rt.Subscribe(activity.Filter{})
	defer sub.Close()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "claude-proxy-1",
			Provider:  account.ProviderClaude,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthUnknown,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	obs, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{})
	if err != nil {
		t.Fatalf("ProbeAccount: %v", err)
	}
	for _, want := range []string{
		"ALL_PROXY=" + proxyURL,
		"HTTPS_PROXY=" + proxyURL,
		"HTTP_PROXY=" + proxyURL,
		"all_proxy=" + proxyURL,
		"https_proxy=" + proxyURL,
		"http_proxy=" + proxyURL,
	} {
		if !slices.Contains(gotEnv, want) {
			t.Fatalf("isolated probe env missing %q: %v", want, gotEnv)
		}
	}
	if strings.Contains(obs.Error, proxyCredUserPass) || strings.Contains(obs.Error, proxyCredPass) {
		t.Fatalf("obs.Error leaked proxy credentials: %q", obs.Error)
	}
	if !strings.Contains(obs.Error, activity.RedactedPlaceholder) {
		t.Fatalf("expected [REDACTED] in obs.Error, got %q", obs.Error)
	}

	// Verify committed activity log entries also contain zero proxy credential literals.
	history, _, err := rt.SubscribeFrom(ctx, 0, activity.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	for _, env := range history {
		blob := string(env.Payload) + string(env.Raw)
		if strings.Contains(blob, proxyCredUserPass) || strings.Contains(blob, proxyCredPass) {
			t.Fatalf("activity envelope seq=%d leaked proxy credentials: %s", env.Seq, blob)
		}
	}

	// 2. Zero ProxyConfig still strips host HTTPS_PROXY in isolated ProbeAccount.
	gotEnv = nil
	zeroRT := openProbeTestRuntime(t, nil, runner, nil)
	zeroAcct, err := zeroRT.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "claude-zero-proxy",
			Provider:  account.ProviderClaude,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthUnknown,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := zeroRT.ProbeAccount(ctx, zeroAcct.AccountID, runtime.ProbeOptions{NoPersist: true}); err != nil {
		t.Fatalf("zero ProbeAccount: %v", err)
	}
	for _, entry := range gotEnv {
		if strings.HasPrefix(entry, "HTTPS_PROXY=") || strings.HasPrefix(entry, "https_proxy=") {
			t.Fatalf("zero ProxyConfig leaked host proxy into ProbeAccount: %s", entry)
		}
	}
}
