package account_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestProxyResolveEnvDefaultAndInheritAndOverride(t *testing.T) {
	// Zero config returns nil, nil, nil.
	env, secrets, err := account.ResolveProxyEnv(account.ProxyConfig{}, []string{"HTTPS_PROXY=http://ignored:1"})
	if err != nil || env != nil || secrets != nil {
		t.Fatalf("zero ResolveProxyEnv = (%v, %v, %v), want (nil, nil, nil)", env, secrets, err)
	}

	hostEnv := []string{
		"HTTP_PROXY=http://upper-http:8080",
		"http_proxy=http://lower-http:8081",
		"https_proxy=https://lower-https:8443",
		"ALL_PROXY=socks5h://127.0.0.1:1080",
		"all_proxy=socks5://127.0.0.1:1081",
		"NO_PROXY=localhost,127.0.0.1",
		"no_proxy=ignored.local",
		"UNRELATED=dropme",
	}

	// InheritHost: uppercase wins over lowercase, both cases emitted sorted.
	env, secrets, err = account.ResolveProxyEnv(account.ProxyConfig{InheritHost: true}, hostEnv)
	if err != nil {
		t.Fatalf("InheritHost ResolveProxyEnv: %v", err)
	}
	if len(secrets) != 0 {
		t.Fatalf("unexpected secrets: %v", secrets)
	}
	want := []string{
		"ALL_PROXY=socks5h://127.0.0.1:1080",
		"HTTPS_PROXY=https://lower-https:8443",
		"HTTP_PROXY=http://upper-http:8080",
		"NO_PROXY=localhost,127.0.0.1",
		"all_proxy=socks5h://127.0.0.1:1080",
		"http_proxy=http://upper-http:8080",
		"https_proxy=https://lower-https:8443",
		"no_proxy=localhost,127.0.0.1",
	}
	if !slices.Equal(env, want) {
		t.Fatalf("env = %v\nwant %v", env, want)
	}

	// Explicit fields override host values.
	env, _, err = account.ResolveProxyEnv(account.ProxyConfig{
		InheritHost: true,
		HTTPSProxy:  "socks5://override:9090",
		NoProxy:     ".internal",
	}, hostEnv)
	if err != nil {
		t.Fatalf("override ResolveProxyEnv: %v", err)
	}
	kv := envToMap(env)
	if kv["HTTP_PROXY"] != "http://upper-http:8080" || kv["http_proxy"] != "http://upper-http:8080" {
		t.Fatalf("expected inherited HTTP_PROXY, got %+v", kv)
	}
	if kv["HTTPS_PROXY"] != "socks5://override:9090" || kv["https_proxy"] != "socks5://override:9090" {
		t.Fatalf("expected overridden HTTPS_PROXY, got %+v", kv)
	}
	if kv["NO_PROXY"] != ".internal" || kv["no_proxy"] != ".internal" {
		t.Fatalf("expected overridden NO_PROXY, got %+v", kv)
	}
	if _, leaked := kv["UNRELATED"]; leaked {
		t.Fatal("unrelated host env leaked into proxy env")
	}

	// InheritHost with empty host env returns nil, nil, nil.
	env, secrets, err = account.ResolveProxyEnv(account.ProxyConfig{InheritHost: true}, []string{"PATH=/usr/bin"})
	if err != nil || env != nil || secrets != nil {
		t.Fatalf("empty host ResolveProxyEnv = (%v, %v, %v)", env, secrets, err)
	}

	// Percent-encoded credentials register raw, canonical, and decoded forms.
	_, encSecrets, err := account.ResolveProxyEnv(account.ProxyConfig{
		HTTPSProxy: "http://alice:pa%2fss@127.0.0.1:7890", //nolint:gosec // G101: synthetic test URL
	}, nil)
	if err != nil {
		t.Fatalf("encoded ResolveProxyEnv err: %v", err)
	}
	wantEnc := map[string]bool{"alice:pa%2fss": false, "pa%2fss": false, "alice:pa%2Fss": false, "pa/ss": false}
	for _, s := range encSecrets {
		if _, ok := wantEnc[s]; ok {
			wantEnc[s] = true
		}
	}
	for k, seen := range wantEnc {
		if !seen {
			t.Fatalf("missing secret form %q in %v", k, encSecrets)
		}
	}
}

func TestProxyValidationFailClosed(t *testing.T) {
	badCases := []struct {
		name string
		cfg  account.ProxyConfig
	}{
		{"ftp scheme", account.ProxyConfig{HTTPProxy: "ftp://user:supersecret@127.0.0.1:21"}}, //nolint:gosec // G101: synthetic test URL
		{"uppercase scheme", account.ProxyConfig{HTTPSProxy: "HTTP://127.0.0.1:7890"}},
		{"missing host", account.ProxyConfig{ALLProxy: "socks5://"}},
		{"port only host", account.ProxyConfig{HTTPProxy: "http://:7890"}},
		{"newline in url", account.ProxyConfig{HTTPSProxy: "https://127.0.0.1:7890\n"}},
		{"nul in url", account.ProxyConfig{ALLProxy: "socks5h://127.0.0.1:1080\x00"}},
		{"del in noproxy", account.ProxyConfig{NoProxy: "localhost\x7f"}},
		{"crlf in noproxy", account.ProxyConfig{NoProxy: "localhost\r\nfoo"}},
	}
	for _, tc := range badCases {
		err := account.ValidateProxyConfig(tc.cfg)
		if !errors.Is(err, account.ErrInvalidProxyConfig) {
			t.Fatalf("%s: ValidateProxyConfig err = %v, want ErrInvalidProxyConfig", tc.name, err)
		}
		if strings.Contains(err.Error(), "supersecret") {
			t.Fatalf("%s: error leaked credential: %v", tc.name, err)
		}
		if _, _, rErr := account.ResolveProxyEnv(tc.cfg, nil); !errors.Is(rErr, account.ErrInvalidProxyConfig) {
			t.Fatalf("%s: ResolveProxyEnv err = %v, want ErrInvalidProxyConfig", tc.name, rErr)
		}
	}

	// Resolve and ResolveReadOnly fail closed before creating dirs on disk.
	ctx := context.Background()
	homeRoot := filepath.Join(t.TempDir(), "codices")
	_, store := openTestStore(t)
	mgr := account.NewManager(account.Config{
		HomeRoot: homeRoot,
		GOOS:     "darwin",
		Proxy:    account.ProxyConfig{HTTPSProxy: "ftp://bad:123"},
	}, store, activity.NewRedactor())

	acct := account.Account{
		AccountID:  "codex-bad-proxy",
		Provider:   account.ProviderCodex,
		Mode:       state.IsolationIsolated,
		ProfileDir: filepath.Join(homeRoot, "engines", "codex", "codex-bad-proxy"),
		Generation: 1,
		AuthState:  state.AuthLoggedIn,
	}
	if _, err := mgr.ResolveReadOnly(ctx, acct); !errors.Is(err, account.ErrInvalidProxyConfig) {
		t.Fatalf("ResolveReadOnly err = %v, want ErrInvalidProxyConfig", err)
	}
	if _, err := os.Lstat(acct.ProfileDir); !os.IsNotExist(err) {
		t.Fatalf("ResolveReadOnly created dir on invalid proxy: %v", err)
	}
	if _, err := store.RegisterAccountTx(ctx, account.RegisterRequest{
		AccountID:  acct.AccountID,
		Provider:   acct.Provider,
		Mode:       acct.Mode,
		ProfileDir: acct.ProfileDir,
		AuthState:  acct.AuthState,
	}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Resolve(ctx, acct.AccountID, acct.Generation); !errors.Is(err, account.ErrInvalidProxyConfig) {
		t.Fatalf("Resolve err = %v, want ErrInvalidProxyConfig", err)
	}

	// InheritHost fails closed when host env holds an invalid scheme.
	t.Setenv("HTTPS_PROXY", "ftp://evil:21")
	mgrInherit := account.NewManager(account.Config{
		HomeRoot: homeRoot,
		GOOS:     "darwin",
		Proxy:    account.ProxyConfig{InheritHost: true},
	}, store, nil)
	if _, err := mgrInherit.ResolveReadOnly(ctx, acct); !errors.Is(err, account.ErrInvalidProxyConfig) {
		t.Fatalf("ResolveReadOnly invalid inherited host err = %v, want ErrInvalidProxyConfig", err)
	}
}

func TestProxyManagerIsolatedZeroStripsAndSecretsRedacted(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HTTPS_PROXY", "https://host-proxy.example:8443")
	t.Setenv("HTTP_PROXY", "http://host-proxy.example:8080")
	t.Setenv("ALL_PROXY", "socks5://host-proxy.example:1080")
	t.Setenv("NO_PROXY", "host.local")

	homeRoot := t.TempDir()
	_, store := openTestStore(t)

	// Zero ProxyConfig still strips host proxy vars in isolated mode.
	zeroMgr := account.NewManager(account.Config{HomeRoot: homeRoot, GOOS: "darwin"}, store, activity.NewRedactor())
	acct, err := zeroMgr.Register(ctx, account.RegisterRequest{
		AccountID: "codex-zero",
		Provider:  account.ProviderCodex,
		Mode:      state.IsolationIsolated,
		AuthState: state.AuthLoggedIn,
	})
	if err != nil {
		t.Fatal(err)
	}
	rpZero, err := zeroMgr.Resolve(ctx, acct.AccountID, acct.Generation)
	if err != nil {
		t.Fatal(err)
	}
	kvZero := envToMap(rpZero.Env)
	for _, k := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy", "NO_PROXY", "no_proxy"} {
		if _, exists := kvZero[k]; exists {
			t.Fatalf("zero ProxyConfig leaked %s in isolated mode", k)
		}
	}

	// Explicit proxy with credentials registers both user:pass and pass immediately in NewManager and Resolve*.
	const proxyURL = "http://user:pass@127.0.0.1:7890" //nolint:gosec // G101: synthetic test credential
	redactor := activity.NewRedactor()
	authMgr := account.NewManager(account.Config{
		HomeRoot: homeRoot,
		GOOS:     "darwin",
		Proxy: account.ProxyConfig{
			HTTPProxy:  proxyURL,
			HTTPSProxy: proxyURL,
			ALLProxy:   proxyURL,
		},
	}, store, redactor)

	for _, lit := range []string{"user:pass", "pass"} {
		if got := redactor.RedactText("proxy auth=" + lit); strings.Contains(got, lit) || !strings.Contains(got, activity.RedactedPlaceholder) {
			t.Fatalf("NewManager did not register proxy secret %q: %q", lit, got)
		}
	}

	roRP, err := authMgr.ResolveReadOnly(ctx, acct)
	if err != nil {
		t.Fatalf("ResolveReadOnly: %v", err)
	}
	if want := []string{"user:pass", "pass"}; !slices.Equal(roRP.Secrets(), want) {
		t.Fatalf("ResolveReadOnly Secrets() = %v, want %v", roRP.Secrets(), want)
	}
	rp, err := authMgr.Resolve(ctx, acct.AccountID, acct.Generation)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if want := []string{"user:pass", "pass"}; !slices.Equal(rp.Secrets(), want) {
		t.Fatalf("Resolve Secrets() = %v, want %v", rp.Secrets(), want)
	}
	kv := envToMap(rp.Env)
	for _, k := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"} {
		if kv[k] != proxyURL {
			t.Fatalf("%s = %q, want %q", k, kv[k], proxyURL)
		}
	}
}
