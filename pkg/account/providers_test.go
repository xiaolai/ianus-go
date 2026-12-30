package account_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestCapabilityMatrixAndDialects(t *testing.T) {
	matrix := account.CapabilityMatrix()
	if len(matrix) != 10 {
		t.Fatalf("len(CapabilityMatrix) = %d, want 10", len(matrix))
	}
	for _, p := range []account.Provider{account.ProviderCodex, account.ProviderAgy, account.ProviderGrok, account.ProviderClaude} {
		d := account.LookupCapability(p, "darwin")
		if d.Status != account.StatusSupported || d.Capability != account.CapDirIsolated {
			t.Fatalf("darwin %s = %+v", p, d)
		}
		l := account.LookupCapability(p, "linux")
		if l.Status != account.StatusUnverifiedOffline {
			t.Fatalf("linux %s = %+v, want StatusUnverifiedOffline", p, l)
		}
		n := account.LookupModeCapability(p, "darwin", state.IsolationNative)
		if n.Capability != account.CapSingleSlotNative || n.Status != account.StatusSupported {
			t.Fatalf("native darwin %s = %+v", p, n)
		}
		caps := account.AllCapabilitiesFor(p, "darwin")
		wantKeychain := p != account.ProviderClaude
		if slices.Contains(caps, account.CapOSKeychainShared) != wantKeychain {
			t.Fatalf("%s keychain cap mismatch: %v", p, caps)
		}
	}
	for _, goos := range []string{"darwin", "linux"} {
		g := account.LookupCapability(account.ProviderGemini, goos)
		if g.Status != account.StatusUnverifiedOffline || g.Capability != account.CapDirIsolated {
			t.Fatalf("%s gemini = %+v, want StatusUnverifiedOffline", goos, g)
		}
	}
	if caps := account.AllCapabilitiesFor(account.ProviderGemini, "darwin"); !slices.Contains(caps, account.CapOSKeychainShared) || !slices.Contains(caps, account.CapDirIsolated) {
		t.Fatalf("gemini caps mismatch: %v", caps)
	}
	if u := account.LookupCapability(account.ProviderCodex, "plan9"); u.Status != account.StatusUnsupported {
		t.Fatalf("unknown OS = %+v, want StatusUnsupported", u)
	}
	dialects := map[account.Provider]string{
		account.ProviderCodex:  "codexapp-v1",
		account.ProviderAgy:    "acp-v1",
		account.ProviderGrok:   "acp-v1",
		account.ProviderGemini: "acp-v1",
		account.ProviderClaude: "claudestream-v1",
	}
	for p, want := range dialects {
		got, ok := account.DialectForProvider(p)
		if !ok || got != want {
			t.Fatalf("DialectForProvider(%s) = (%q, %v), want (%q, true)", p, got, ok, want)
		}
	}
}

func TestAgyRejectsAbsoluteAndTraversalAppDataDir(t *testing.T) {
	bad := []string{"", "/abs/path", "../escape", "a/../b", "a/b", "custom/app-data", "a\\b", ".", "..", "a//b", "bad\x00name"}
	for _, rel := range bad {
		if err := account.ValidateAgyAppDataRel(rel); !errors.Is(err, account.ErrInvalidAgyAppDataDir) {
			t.Fatalf("ValidateAgyAppDataRel(%q) = %v, want ErrInvalidAgyAppDataDir", rel, err)
		}
	}
	for _, rel := range []string{"antigravity-cli", "custom-app-data"} {
		if err := account.ValidateAgyAppDataRel(rel); err != nil {
			t.Fatalf("ValidateAgyAppDataRel(%q) unexpected error: %v", rel, err)
		}
	}

	ctx := context.Background()
	_, adapter := openTestStore(t)
	mgr := account.NewManager(account.Config{
		HomeRoot:      t.TempDir(),
		GOOS:          "darwin",
		AgyAppDataRel: "/tmp/must-reject-absolute",
	}, adapter, nil)
	acct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID: "agy-01",
		Provider:  account.ProviderAgy,
		Mode:      state.IsolationIsolated,
		AuthState: state.AuthLoggedIn,
	})
	if err != nil {
		t.Fatalf("register agy: %v", err)
	}
	if _, err := mgr.Resolve(ctx, acct.AccountID, acct.Generation); !errors.Is(err, account.ErrInvalidAgyAppDataDir) {
		t.Fatalf("expected ErrInvalidAgyAppDataDir from Resolve, got %v", err)
	}

	// LaunchArgs also fails closed if caller mutates AgyAppDataRel directly.
	badRP := account.ResolvedProfile{
		Account:       account.Account{Provider: account.ProviderAgy, Mode: state.IsolationIsolated},
		VendorHome:    "/tmp/agy_gemini",
		AgyAppDataRel: "/abs/forbidden",
	}
	if _, err := badRP.LaunchArgs(); !errors.Is(err, account.ErrInvalidAgyAppDataDir) {
		t.Fatalf("expected ErrInvalidAgyAppDataDir from LaunchArgs, got %v", err)
	}
}

func TestGrokLongHomeRootFallsBackToShortSocket(t *testing.T) {
	ctx := context.Background()
	_, adapter := openTestStore(t)

	// Force preferred <profile>/tmp/grok_leader.sock well past 103 bytes.
	deepRoot := filepath.Join(t.TempDir(), strings.Repeat("deep-segment-", 8)+"root")
	longID := "grok-" + strings.Repeat("a", 40)

	mgr := account.NewManager(account.Config{HomeRoot: deepRoot, GOOS: "darwin"}, adapter, nil)
	acct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID: longID,
		Provider:  account.ProviderGrok,
		Mode:      state.IsolationIsolated,
		AuthState: state.AuthLoggedIn,
	})
	if err != nil {
		t.Fatalf("register grok: %v", err)
	}
	rp, err := mgr.Resolve(ctx, acct.AccountID, acct.Generation)
	if err != nil {
		t.Fatalf("resolve grok: %v", err)
	}
	t.Cleanup(func() {
		if err := rp.CleanupGrokSock(); err != nil {
			t.Errorf("cleanup grok sock: %v", err)
		}
	})

	if len(filepath.Join(rp.TmpDir, "grok_leader.sock")) <= account.MaxUnixSocketPathLen {
		t.Fatalf("test setup did not exceed %d bytes", account.MaxUnixSocketPathLen)
	}
	if len(rp.GrokLeaderSock) > account.MaxUnixSocketPathLen {
		t.Fatalf("fallback GrokLeaderSock too long: %d (%q)", len(rp.GrokLeaderSock), rp.GrokLeaderSock)
	}
	if rp.GrokLeaderSockDir == "" {
		t.Fatalf("expected non-empty GrokLeaderSockDir for fallback path")
	}
	fi, err := os.Lstat(rp.GrokLeaderSockDir)
	if err != nil {
		t.Fatalf("lstat fallback dir: %v", err)
	}
	if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o700 {
		t.Fatalf("fallback dir perm = %#o, want 0o700", fi.Mode().Perm())
	}

	kv := envToMap(rp.Env)
	if kv["GROK_HOME"] != rp.VendorHome || kv["HOME"] != rp.HomeDir {
		t.Fatalf("grok must isolate both GROK_HOME and HOME: %+v", kv)
	}
	args, err := rp.LaunchArgs()
	if err != nil {
		t.Fatalf("LaunchArgs: %v", err)
	}
	want := []string{"agent", "--no-leader", "--leader-socket", rp.GrokLeaderSock, "stdio"}
	if !slices.Equal(args, want) {
		t.Fatalf("grok args = %v, want %v", args, want)
	}

	if err := rp.CleanupGrokSock(); err != nil {
		t.Fatalf("CleanupGrokSock: %v", err)
	}
	if _, err := os.Lstat(rp.GrokLeaderSockDir); !os.IsNotExist(err) {
		t.Fatalf("expected fallback dir removed, got err=%v", err)
	}
	if _, err := os.Lstat(rp.TmpDir); err != nil {
		t.Fatalf("CleanupGrokSock must not remove profile tmp dir: %v", err)
	}

	// Extreme TMPDIR falls back to /tmp while still staying <= 103 bytes.
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), strings.Repeat("t", 90)))
	rp2, err := mgr.Resolve(ctx, acct.AccountID, acct.Generation)
	if err != nil {
		t.Fatalf("resolve grok with huge TMPDIR: %v", err)
	}
	t.Cleanup(func() { _ = rp2.CleanupGrokSock() })
	if len(rp2.GrokLeaderSock) > account.MaxUnixSocketPathLen {
		t.Fatalf("grok /tmp fallback exceeded limit: %d (%q)", len(rp2.GrokLeaderSock), rp2.GrokLeaderSock)
	}
}

func TestClaudeBackendEnvAndSecretRedaction(t *testing.T) {
	ctx := context.Background()
	_, adapter := openTestStore(t)
	redactor := activity.NewRedactor()
	mgr := account.NewManager(account.Config{HomeRoot: t.TempDir(), GOOS: "darwin"}, adapter, redactor)

	// Poison parent environment with provider credentials and proxies.
	t.Setenv("ANTHROPIC_API_KEY", "parent-anthropic-key-never-inherit")
	t.Setenv("OPENAI_API_KEY", "parent-openai-key-never-inherit")
	t.Setenv("GEMINI_API_KEY", "parent-gemini-key-never-inherit")
	t.Setenv("GOOGLE_API_KEY", "parent-google-key-never-inherit")
	t.Setenv("GOOGLE_GEMINI_BASE_URL", "https://evil.example.com")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:9999")
	t.Setenv("SSH_AUTH_SOCK", "/tmp/fake-ssh.sock")

	customToken := "custom_opaque_tok_9876543210_xyz" //nolint:gosec // G101: synthetic test canary
	if err := mgr.RegisterBackendEnv("claude-ds", account.BackendEnv{
		Ref:        "deepseek-prod",
		BaseURL:    "https://api.deepseek.com/anthropic",
		AuthToken:  customToken,
		Model:      "deepseek-chat",
		SmallModel: "deepseek-chat",
	}); err != nil {
		t.Fatalf("RegisterBackendEnv: %v", err)
	}

	acct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID:     "claude-ds",
		Provider:      account.ProviderClaude,
		Mode:          state.IsolationIsolated,
		AuthState:     state.AuthLoggedIn,
		BackendEnvRef: "deepseek-prod",
	})
	if err != nil {
		t.Fatalf("register claude: %v", err)
	}
	rp, err := mgr.Resolve(ctx, acct.AccountID, acct.Generation)
	if err != nil {
		t.Fatalf("resolve claude: %v", err)
	}
	kv := envToMap(rp.Env)
	if kv["CLAUDE_CONFIG_DIR"] != rp.VendorHome {
		t.Fatalf("CLAUDE_CONFIG_DIR = %q, want %q", kv["CLAUDE_CONFIG_DIR"], rp.VendorHome)
	}
	if kv["ANTHROPIC_BASE_URL"] != "https://api.deepseek.com/anthropic" {
		t.Fatalf("ANTHROPIC_BASE_URL = %q", kv["ANTHROPIC_BASE_URL"])
	}
	if kv["ANTHROPIC_AUTH_TOKEN"] != customToken {
		t.Fatalf("ANTHROPIC_AUTH_TOKEN missing")
	}
	if kv["ANTHROPIC_MODEL"] != "deepseek-chat" || kv["ANTHROPIC_SMALL_FAST_MODEL"] != "deepseek-chat" {
		t.Fatalf("model overrides missing: %+v", kv)
	}
	if kv["CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC"] != "1" {
		t.Fatalf("expected nonessential traffic disabled for custom BaseURL")
	}
	for _, forbidden := range []string{"ANTHROPIC_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY", "GOOGLE_GEMINI_BASE_URL", "HTTPS_PROXY", "SSH_AUTH_SOCK"} {
		if _, exists := kv[forbidden]; exists {
			t.Fatalf("parent env leaked into claude Env: %s", forbidden)
		}
	}
	if !slices.Equal(rp.Secrets(), []string{customToken}) {
		t.Fatalf("rp.Secrets() = %v, want [%s]", rp.Secrets(), customToken)
	}
	if got := redactor.RedactText("hdr=" + customToken); strings.Contains(got, customToken) || !strings.Contains(got, activity.RedactedPlaceholder) {
		t.Fatalf("custom opaque token was not redacted: %q", got)
	}

	args, err := rp.LaunchArgs()
	if err != nil {
		t.Fatalf("LaunchArgs: %v", err)
	}
	wantArgs := []string{
		"--print", "--input-format", "stream-json", "--output-format", "stream-json",
		"--verbose", "--permission-prompt-tool", "stdio", "--no-session-persistence", "--bare",
	}
	if !slices.Equal(args, wantArgs) {
		t.Fatalf("claude args = %v, want %v", args, wantArgs)
	}

	// Reject invalid Extra keys, invalid BaseURL, and control characters.
	if err := mgr.RegisterBackendEnv("bad", account.BackendEnv{Extra: map[string]string{"LD_PRELOAD": "/x.so"}}); !errors.Is(err, account.ErrInvalidBackendEnv) {
		t.Fatalf("expected ErrInvalidBackendEnv for LD_PRELOAD, got %v", err)
	}
	if err := mgr.RegisterBackendEnv("bad", account.BackendEnv{BaseURL: "file:///etc/passwd"}); !errors.Is(err, account.ErrInvalidBackendEnv) {
		t.Fatalf("expected ErrInvalidBackendEnv for file:// URL, got %v", err)
	}
	if err := mgr.RegisterBackendEnv("bad", account.BackendEnv{AuthToken: "abc\ndef"}); !errors.Is(err, account.ErrInvalidBackendEnv) {
		t.Fatalf("expected ErrInvalidBackendEnv for newline in token, got %v", err)
	}

	// Reject mismatched BackendEnvRef, non-claude provider, and native mode.
	mismatchAcct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID:     "claude-mismatch",
		Provider:      account.ProviderClaude,
		Mode:          state.IsolationIsolated,
		AuthState:     state.AuthLoggedIn,
		BackendEnvRef: "expected-ref",
	})
	if err != nil {
		t.Fatalf("register mismatch: %v", err)
	}
	if err := mgr.RegisterBackendEnv("claude-mismatch", account.BackendEnv{Ref: "other-ref", BaseURL: "https://api.example.com"}); err != nil {
		t.Fatalf("register env mismatch: %v", err)
	}
	if _, err := mgr.Resolve(ctx, mismatchAcct.AccountID, mismatchAcct.Generation); !errors.Is(err, account.ErrIdentityMismatch) {
		t.Fatalf("expected ErrIdentityMismatch, got %v", err)
	}

	codexAcct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID: "codex-be",
		Provider:  account.ProviderCodex,
		Mode:      state.IsolationIsolated,
		AuthState: state.AuthLoggedIn,
	})
	if err != nil {
		t.Fatalf("register codex: %v", err)
	}
	if err := mgr.RegisterBackendEnv("codex-be", account.BackendEnv{BaseURL: "https://api.example.com"}); err != nil {
		t.Fatalf("register env codex: %v", err)
	}
	if _, err := mgr.Resolve(ctx, codexAcct.AccountID, codexAcct.Generation); !errors.Is(err, account.ErrBackendEnvProvider) {
		t.Fatalf("expected ErrBackendEnvProvider, got %v", err)
	}

	nativeDir := filepath.Join(t.TempDir(), "native-claude")
	nativeAcct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID:  "claude-native",
		Provider:   account.ProviderClaude,
		Mode:       state.IsolationNative,
		ProfileDir: nativeDir,
		AuthState:  state.AuthLoggedIn,
	})
	if err != nil {
		t.Fatalf("register native claude: %v", err)
	}
	if err := mgr.RegisterBackendEnv("claude-native", account.BackendEnv{BaseURL: "https://api.example.com"}); err != nil {
		t.Fatalf("register env native: %v", err)
	}
	if _, err := mgr.Resolve(ctx, nativeAcct.AccountID, nativeAcct.Generation); !errors.Is(err, account.ErrBackendEnvNativeForbidden) {
		t.Fatalf("expected ErrBackendEnvNativeForbidden, got %v", err)
	}
}

func TestScrubNativeEnv(t *testing.T) {
	input := []string{
		"HOME=/Users/tester",
		"PATH=/usr/bin:/bin",
		"USER=tester",
		"LANG=en_US.UTF-8",
		"TMPDIR=/tmp",
		"XDG_CONFIG_HOME=/Users/tester/.config",
		"SSH_AUTH_SOCK=/tmp/ssh.sock",
		"HTTPS_PROXY=http://127.0.0.1:8080",
		"__CF_USER_TEXT_ENCODING=0x1F5:0:0",
		"openai_api_key=lowercase-preserved",
		"ANTHROPIC_API_KEY=drop-1",
		"ANTHROPIC_BASE_URL=drop-2",
		"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=drop-3",
		"CLAUDE_CODE_USE_BEDROCK=drop-4",
		"CLAUDECODE=1",
		"OPENAI_API_KEY=drop-5",
		"OPENAI_BASE_URL=drop-6",
		"CODEX_HOME=/drop/codex",
		"CLAUDE_CONFIG_DIR=/drop/claude",
		"GROK_HOME=/drop/grok",
		"GEMINI_CLI_HOME=/drop/gemini",
		"GEMINI_API_KEY=drop-7",
		"GOOGLE_API_KEY=drop-8",
		"XAI_API_KEY=drop-9",
	}
	orig := slices.Clone(input)
	got := account.ScrubNativeEnv(input)

	want := []string{
		"HOME=/Users/tester",
		"PATH=/usr/bin:/bin",
		"USER=tester",
		"LANG=en_US.UTF-8",
		"TMPDIR=/tmp",
		"XDG_CONFIG_HOME=/Users/tester/.config",
		"SSH_AUTH_SOCK=/tmp/ssh.sock",
		"HTTPS_PROXY=http://127.0.0.1:8080",
		"__CF_USER_TEXT_ENCODING=0x1F5:0:0",
		"openai_api_key=lowercase-preserved",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("ScrubNativeEnv mismatch:\n got=%v\nwant=%v", got, want)
	}
	if !slices.Equal(input, orig) {
		t.Fatalf("ScrubNativeEnv mutated caller slice:\n got=%v\norig=%v", input, orig)
	}
	if empty := account.ScrubNativeEnv(nil); empty == nil || len(empty) != 0 {
		t.Fatalf("ScrubNativeEnv(nil) = %#v, want non-nil empty slice", empty)
	}
}

func TestGeminiIsolatedLayoutAndLaunchArgs(t *testing.T) {
	ctx := context.Background()
	_, adapter := openTestStore(t)
	mgr := account.NewManager(account.Config{HomeRoot: t.TempDir(), GOOS: "darwin"}, adapter, nil)

	acct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID: "gemini-01",
		Provider:  account.ProviderGemini,
		Mode:      state.IsolationIsolated,
		AuthState: state.AuthLoggedIn,
	})
	if err != nil {
		t.Fatalf("register gemini: %v", err)
	}
	rp, err := mgr.Resolve(ctx, acct.AccountID, acct.Generation)
	if err != nil {
		t.Fatalf("resolve gemini: %v", err)
	}
	wantVendor := filepath.Join(acct.ProfileDir, "gemini_home")
	if rp.VendorHome != wantVendor {
		t.Fatalf("VendorHome = %q, want %q", rp.VendorHome, wantVendor)
	}
	kv := envToMap(rp.Env)
	if kv["GEMINI_CLI_HOME"] != wantVendor {
		t.Fatalf("GEMINI_CLI_HOME = %q, want %q", kv["GEMINI_CLI_HOME"], wantVendor)
	}
	if kv["HOME"] != rp.HomeDir {
		t.Fatalf("HOME = %q, want %q", kv["HOME"], rp.HomeDir)
	}
	args, err := rp.LaunchArgs()
	if err != nil {
		t.Fatalf("LaunchArgs: %v", err)
	}
	if !slices.Equal(args, []string{"--acp"}) {
		t.Fatalf("gemini args = %v, want [--acp]", args)
	}
}
