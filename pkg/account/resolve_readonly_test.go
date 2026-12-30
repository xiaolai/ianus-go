package account_test

import (
	"context"
	"encoding/json"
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

func TestAccountEnumTextAndJSONRoundTrip(t *testing.T) {
	capCases := []struct {
		val  account.IsolationCapability
		text string
	}{
		{account.CapDirIsolated, "dir_isolated"},
		{account.CapOSKeychainShared, "os_keychain_shared"},
		{account.CapSingleSlotNative, "single_slot_native"},
	}
	for _, tc := range capCases {
		if got := tc.val.String(); got != tc.text {
			t.Fatalf("IsolationCapability(%d).String() = %q, want %q", tc.val, got, tc.text)
		}
		b, err := tc.val.MarshalText()
		if err != nil || string(b) != tc.text {
			t.Fatalf("IsolationCapability(%d).MarshalText = (%q, %v)", tc.val, b, err)
		}
		var fromText account.IsolationCapability
		if err := fromText.UnmarshalText(b); err != nil || fromText != tc.val {
			t.Fatalf("IsolationCapability.UnmarshalText(%q) = (%d, %v)", b, fromText, err)
		}
		jb, err := json.Marshal(tc.val)
		if err != nil || string(jb) != `"`+tc.text+`"` {
			t.Fatalf("IsolationCapability json.Marshal = (%s, %v)", jb, err)
		}
		var fromStr account.IsolationCapability
		if err := json.Unmarshal(jb, &fromStr); err != nil || fromStr != tc.val {
			t.Fatalf("IsolationCapability json.Unmarshal(%s) = (%d, %v)", jb, fromStr, err)
		}
		legacyInt, _ := json.Marshal(uint8(tc.val))
		var fromInt account.IsolationCapability
		if err := json.Unmarshal(legacyInt, &fromInt); err != nil || fromInt != tc.val {
			t.Fatalf("IsolationCapability legacy int Unmarshal(%s) = (%d, %v)", legacyInt, fromInt, err)
		}
	}
	if _, err := account.IsolationCapability(99).MarshalText(); err == nil {
		t.Fatal("expected error for invalid IsolationCapability.MarshalText")
	}
	for _, bad := range []string{`"bogus"`, `"0"`, `-1`, `99`, `true`} {
		var c account.IsolationCapability
		if err := json.Unmarshal([]byte(bad), &c); err == nil {
			t.Fatalf("IsolationCapability.UnmarshalJSON(%s) expected error", bad)
		}
	}

	statusCases := []struct {
		val  account.SupportStatus
		text string
	}{
		{account.StatusSupported, "supported"},
		{account.StatusUnverifiedOffline, "unverified_offline"},
		{account.StatusUnsupported, "unsupported"},
	}
	for _, tc := range statusCases {
		if got := tc.val.String(); got != tc.text {
			t.Fatalf("SupportStatus(%d).String() = %q, want %q", tc.val, got, tc.text)
		}
		b, err := tc.val.MarshalText()
		if err != nil || string(b) != tc.text {
			t.Fatalf("SupportStatus(%d).MarshalText = (%q, %v)", tc.val, b, err)
		}
		var fromText account.SupportStatus
		if err := fromText.UnmarshalText(b); err != nil || fromText != tc.val {
			t.Fatalf("SupportStatus.UnmarshalText(%q) = (%d, %v)", b, fromText, err)
		}
		jb, err := json.Marshal(tc.val)
		if err != nil || string(jb) != `"`+tc.text+`"` {
			t.Fatalf("SupportStatus json.Marshal = (%s, %v)", jb, err)
		}
		var fromStr account.SupportStatus
		if err := json.Unmarshal(jb, &fromStr); err != nil || fromStr != tc.val {
			t.Fatalf("SupportStatus json.Unmarshal(%s) = (%d, %v)", jb, fromStr, err)
		}
		legacyInt, _ := json.Marshal(uint8(tc.val))
		var fromInt account.SupportStatus
		if err := json.Unmarshal(legacyInt, &fromInt); err != nil || fromInt != tc.val {
			t.Fatalf("SupportStatus legacy int Unmarshal(%s) = (%d, %v)", legacyInt, fromInt, err)
		}
	}
	if _, err := account.SupportStatus(99).MarshalText(); err == nil {
		t.Fatal("expected error for invalid SupportStatus.MarshalText")
	}
	for _, bad := range []string{`"bogus"`, `"0"`, `-1`, `99`, `true`} {
		var s account.SupportStatus
		if err := json.Unmarshal([]byte(bad), &s); err == nil {
			t.Fatalf("SupportStatus.UnmarshalJSON(%s) expected error", bad)
		}
	}

	agyEntry := account.LookupCapability(account.ProviderAgy, "darwin")
	if !strings.Contains(agyEntry.Notes, "verified live: HOME+XDG isolates agy usage/login --status") {
		t.Fatalf("unexpected agy/darwin notes: %q", agyEntry.Notes)
	}
	grokEntry := account.LookupCapability(account.ProviderGrok, "darwin")
	if !strings.Contains(grokEntry.Notes, "verified live: GROK_HOME + HOME isolation") {
		t.Fatalf("unexpected grok/darwin notes: %q", grokEntry.Notes)
	}
}

func TestResolveReadOnlyZeroDiskMutation(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	homeRoot := filepath.Join(base, "nonexistent-codices")
	redactor := activity.NewRedactor()

	mgr := account.NewManager(account.Config{
		HomeRoot: homeRoot,
		GOOS:     "darwin",
		PathEnv:  "/usr/bin:/bin",
	}, nil, redactor)

	cases := []struct {
		id         string
		provider   account.Provider
		envKey     string
		vendorBase string
	}{
		{"ro-codex", account.ProviderCodex, "CODEX_HOME", "codex_home"},
		{"ro-grok", account.ProviderGrok, "GROK_HOME", "grok_home"},
		{"ro-claude", account.ProviderClaude, "CLAUDE_CONFIG_DIR", "claude_config"},
		{"ro-agy", account.ProviderAgy, "", "agy_gemini"},
	}

	const tok = "ro_secret_token_987654321" //nolint:gosec // G101: synthetic test token
	if err := mgr.RegisterBackendEnv("ro-claude", account.BackendEnv{
		Ref:       "ds-ro",
		BaseURL:   "https://api.deepseek.com/anthropic",
		AuthToken: tok,
	}); err != nil {
		t.Fatalf("RegisterBackendEnv: %v", err)
	}

	for _, tc := range cases {
		profileDir := filepath.Join(homeRoot, "engines", string(tc.provider), tc.id)
		acct := account.Account{
			AccountID:  tc.id,
			Provider:   tc.provider,
			Mode:       state.IsolationIsolated,
			ProfileDir: profileDir,
			Generation: 1,
			AuthState:  state.AuthLoggedIn,
		}
		if tc.provider == account.ProviderClaude {
			acct.BackendEnvRef = "ds-ro"
		}
		rp, err := mgr.ResolveReadOnly(ctx, acct)
		if err != nil {
			t.Fatalf("ResolveReadOnly(%s): %v", tc.id, err)
		}
		if rp.IsolationScope != "isolated:"+tc.id {
			t.Fatalf("%s IsolationScope = %q", tc.id, rp.IsolationScope)
		}
		if filepath.Base(rp.VendorHome) != tc.vendorBase {
			t.Fatalf("%s VendorHome = %q, want base %q", tc.id, rp.VendorHome, tc.vendorBase)
		}
		kv := envToMap(rp.Env)
		if tc.envKey != "" && kv[tc.envKey] != rp.VendorHome {
			t.Fatalf("%s env[%s] = %q, want %q", tc.id, tc.envKey, kv[tc.envKey], rp.VendorHome)
		}
		if kv["HOME"] != rp.HomeDir || kv["TMPDIR"] != rp.TmpDir {
			t.Fatalf("%s HOME/TMPDIR mismatch: %+v", tc.id, kv)
		}
		if tc.provider == account.ProviderAgy && rp.AgyAppDataRel != account.DefaultAgyAppDataRel {
			t.Fatalf("agy AgyAppDataRel = %q", rp.AgyAppDataRel)
		}
		if tc.provider == account.ProviderGrok && (rp.GrokLeaderSock == "" || len(rp.GrokLeaderSock) > account.MaxUnixSocketPathLen) {
			t.Fatalf("grok sock invalid: %q", rp.GrokLeaderSock)
		}
		if tc.provider == account.ProviderClaude {
			if kv["ANTHROPIC_AUTH_TOKEN"] != tok || !slices.Contains(rp.Secrets(), tok) {
				t.Fatalf("claude BackendEnv/secrets missing")
			}
			if got := redactor.RedactText("tok=" + tok); !strings.Contains(got, activity.RedactedPlaceholder) {
				t.Fatalf("redactor did not register secret in ResolveReadOnly: %q", got)
			}
		}
		if _, err := os.Lstat(profileDir); !os.IsNotExist(err) {
			t.Fatalf("ResolveReadOnly(%s) created %s on disk (err=%v)", tc.id, profileDir, err)
		}
	}
	if _, err := os.Lstat(homeRoot); !os.IsNotExist(err) {
		t.Fatalf("ResolveReadOnly created homeRoot %s on disk (err=%v)", homeRoot, err)
	}

	// Long Grok path must NOT create fallback socket dir on disk.
	deepDir := filepath.Join(base, strings.Repeat("longseg-", 12), "grok-deep")
	grokDeepRP, err := mgr.ResolveReadOnly(ctx, account.Account{
		AccountID:  "grok-deep",
		Provider:   account.ProviderGrok,
		Mode:       state.IsolationIsolated,
		ProfileDir: deepDir,
	})
	if err != nil {
		t.Fatalf("ResolveReadOnly(grok-deep): %v", err)
	}
	if len(grokDeepRP.GrokLeaderSock) > account.MaxUnixSocketPathLen {
		t.Fatalf("grok-deep sock too long: %d", len(grokDeepRP.GrokLeaderSock))
	}
	if grokDeepRP.GrokLeaderSockDir != "" {
		t.Fatalf("ResolveReadOnly must not report created fallback dir, got %q", grokDeepRP.GrokLeaderSockDir)
	}
	if _, err := os.Lstat(filepath.Dir(grokDeepRP.GrokLeaderSock)); !os.IsNotExist(err) {
		t.Fatalf("ResolveReadOnly created fallback socket dir on disk: %v", err)
	}

	// Native mode returns Env: nil and canonical VendorHome without creating dir.
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	t.Setenv("USERPROFILE", fakeHome)
	nativeRP, err := mgr.ResolveReadOnly(ctx, account.Account{
		AccountID: "codex-native-ro",
		Provider:  account.ProviderCodex,
		Mode:      state.IsolationNative,
	})
	if err != nil {
		t.Fatalf("ResolveReadOnly(native): %v", err)
	}
	if nativeRP.Env != nil || nativeRP.IsolationScope != "native:codex" {
		t.Fatalf("unexpected native ResolveReadOnly: %+v", nativeRP)
	}
	if _, err := os.Lstat(filepath.Join(fakeHome, ".codex")); !os.IsNotExist(err) {
		t.Fatalf("ResolveReadOnly(native) created .codex on disk: %v", err)
	}

	// Invalid account ID fails closed.
	if _, err := mgr.ResolveReadOnly(ctx, account.Account{AccountID: "../bad", Provider: account.ProviderCodex}); !errors.Is(err, account.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
}
