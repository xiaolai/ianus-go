package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type rewriteHostTransport struct {
	target *url.URL
	base   http.RoundTripper
	seen   func(host, path, auth string)
}

func (rt rewriteHostTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if rt.seen != nil {
		rt.seen(req.URL.Host, req.URL.Path, req.Header.Get("Authorization"))
	}
	clone := req.Clone(req.Context())
	clone.URL.Scheme = rt.target.Scheme
	clone.URL.Host = rt.target.Host
	return rt.base.RoundTrip(clone)
}

func TestProbeAccountResolveReadOnlyNoDiskMutationAndEnvWiring(t *testing.T) {
	ctx := context.Background()
	clk := state.NewFakeClock(time.Unix(1767200000, 0).UTC())
	home := t.TempDir()
	ghostProfile := filepath.Join(home, "ghost-codex-profile")

	var gotCodexHome string
	runner := r1FakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{ExitCode: 1, Stdout: []byte(`{"loggedIn":false}`)}, nil
	}}
	rt := openR1Runtime(t, clk, runner)

	// Insert isolated codex account directly without creating ghostProfile on disk.
	if _, err := rt.store.RegisterAccountTx(ctx, accountToTestJournal(account.Account{
		AccountID:  "iso-codex-ro",
		Provider:   account.ProviderCodex,
		Mode:       state.IsolationIsolated,
		ProfileDir: ghostProfile,
		Generation: 1,
		AuthState:  state.AuthLoggedIn,
	}), nil); err != nil {
		t.Fatalf("seed codex account: %v", err)
	}
	// Verify via ResolveReadOnly + direct runner capture on claude (which uses runner).
	claudeProfile := filepath.Join(home, "ghost-claude-profile")
	if _, err := rt.store.RegisterAccountTx(ctx, accountToTestJournal(account.Account{
		AccountID:  "iso-claude-ro",
		Provider:   account.ProviderClaude,
		Mode:       state.IsolationIsolated,
		ProfileDir: claudeProfile,
		Generation: 1,
		AuthState:  state.AuthLoggedIn,
	}), nil); err != nil {
		t.Fatalf("seed claude account: %v", err)
	}

	rt.prober.Runner = r1FakeRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		for _, kv := range spec.Env {
			if strings.HasPrefix(kv, "CLAUDE_CONFIG_DIR=") {
				gotCodexHome = strings.TrimPrefix(kv, "CLAUDE_CONFIG_DIR=")
			}
		}
		return quota.RunResult{ExitCode: 1, Stdout: []byte(`{"loggedIn":false,"authMethod":"none"}`)}, nil
	}}

	obs, err := rt.ProbeAccount(ctx, "iso-claude-ro", ProbeOptions{TTL: 2 * time.Minute, NoPersist: true})
	if err != nil {
		t.Fatalf("ProbeAccount iso-claude-ro: %v", err)
	}
	if !strings.HasSuffix(gotCodexHome, string(filepath.Separator)+"claude_config") {
		t.Fatalf("CLAUDE_CONFIG_DIR = %q, expected resolved claude_config path", gotCodexHome)
	}
	if obs.Mode != state.IsolationIsolated || obs.TTLSeconds != 120 {
		t.Fatalf("obs mode/ttl_seconds = (%s, %d), want (isolated, 120)", obs.Mode.String(), obs.TTLSeconds)
	}
	if _, err := os.Lstat(claudeProfile); !os.IsNotExist(err) {
		t.Fatalf("ProbeAccount mutated disk and created %s (err=%v)", claudeProfile, err)
	}

	// Symlink profile leaf fails closed via ResolveReadOnly.
	realDir := t.TempDir()
	linkDir := filepath.Join(home, "symlink-profile")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := rt.store.RegisterAccountTx(ctx, accountToTestJournal(account.Account{
		AccountID:  "iso-symlink",
		Provider:   account.ProviderClaude,
		Mode:       state.IsolationIsolated,
		ProfileDir: linkDir,
		Generation: 1,
		AuthState:  state.AuthLoggedIn,
	}), nil); err != nil {
		t.Fatalf("seed symlink account: %v", err)
	}
	if _, err := rt.ProbeAccount(ctx, "iso-symlink", ProbeOptions{NoPersist: true}); !errors.Is(err, account.ErrSymlinkRefused) {
		t.Fatalf("expected ErrSymlinkRefused, got %v", err)
	}

	// Passive signal and GetQuotaSnapshot populate Mode and TTLSeconds consistently.
	rt.applyCodexRateLimitsSignal(ctx, passiveQuotaSignal{
		accountID:  "iso-codex-ro",
		provider:   account.ProviderCodex,
		generation: 1,
		method:     "account/rateLimits/updated",
		raw:        json.RawMessage(`{"ordinaryUsageAllowed":true,"rateLimits":{"primary":{"usedPercent":30,"windowDurationMins":300}}}`),
		receivedAt: clk.Now(),
	})
	snaps, err := rt.GetQuotaSnapshot(ctx, "iso-codex-ro")
	if err != nil || len(snaps) != 1 {
		t.Fatalf("GetQuotaSnapshot = (%+v, %v)", snaps, err)
	}
	if snaps[0].Mode != state.IsolationIsolated || snaps[0].TTLSeconds != 300 {
		t.Fatalf("snapshot mode/ttl_seconds = (%s, %d), want (isolated, 300)", snaps[0].Mode.String(), snaps[0].TTLSeconds)
	}
}

func TestProbeAccountDeepSeekAutoWire(t *testing.T) {
	ctx := context.Background()
	clk := state.NewFakeClock(time.Unix(1767200100, 0).UTC())
	const dsKey = "sk-deepseek-canary-999999" //nolint:gosec // G101: synthetic test secret

	var (
		dsHits int
		lastH  string
		lastP  string
		lastA  string
		status = http.StatusOK
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		if status != http.StatusOK {
			_, _ = w.Write([]byte(`{"error":{"message":"invalid key ` + dsKey + `"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"is_available":true,"balance_infos":[{"currency":"USD","total_balance":"12.50","granted_balance":"0.00","topped_up_balance":"12.50"}]}`))
	}))
	defer srv.Close()
	targetURL, _ := url.Parse(srv.URL)

	runner := r1FakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{ExitCode: 1, Stdout: []byte(`{"loggedIn":false,"authMethod":"none"}`)}, nil
	}}
	rt := openR1Runtime(t, clk, runner)
	rt.deepSeekClient = &http.Client{
		Transport: rewriteHostTransport{
			target: targetURL,
			base:   srv.Client().Transport,
			seen: func(host, path, auth string) {
				dsHits++
				lastH, lastP, lastA = host, path, auth
			},
		},
	}

	// 1. Official api.deepseek.com/anthropic auto-wires to /user/balance.
	if _, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "claude-ds", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn,
		},
		BackendEnv: &account.BackendEnv{
			Ref: "ds", BaseURL: "https://api.deepseek.com/anthropic", AuthToken: dsKey,
		},
	}); err != nil {
		t.Fatalf("RegisterAccount claude-ds: %v", err)
	}
	obs, err := rt.ProbeAccount(ctx, "claude-ds", ProbeOptions{TTL: 5 * time.Minute})
	if err != nil {
		t.Fatalf("ProbeAccount claude-ds: %v", err)
	}
	if dsHits != 1 || lastH != "api.deepseek.com" || lastP != "/user/balance" || lastA != "Bearer "+dsKey {
		t.Fatalf("unexpected DeepSeek call: hits=%d host=%q path=%q auth=%q", dsHits, lastH, lastP, lastA)
	}
	if obs.Source != quota.SourcePluginHTTP || obs.Availability != quota.AvailabilityObserved || obs.Mode != state.IsolationIsolated || obs.TTLSeconds != 300 {
		t.Fatalf("unexpected DeepSeek obs: %+v", obs)
	}
	if obs.Balance == nil || obs.Balance.Available == nil || !*obs.Balance.Available || len(obs.Balance.Balances) != 1 || *obs.Balance.Balances[0].Total != 12.5 {
		t.Fatalf("unexpected DeepSeek balance: %+v", obs.Balance)
	}

	// 2. Subdomain *.deepseek.com with APIKey also triggers.
	if _, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "claude-ds-eu", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn,
		},
		BackendEnv: &account.BackendEnv{
			Ref: "ds-eu", BaseURL: "https://eu.api.deepseek.com/anthropic", APIKey: dsKey,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.ProbeAccount(ctx, "claude-ds-eu", ProbeOptions{NoPersist: true}); err != nil {
		t.Fatal(err)
	}
	if dsHits != 2 || lastH != "eu.api.deepseek.com" || lastP != "/user/balance" {
		t.Fatalf("expected subdomain DeepSeek hit, got hits=%d host=%q path=%q", dsHits, lastH, lastP)
	}

	// 3. Non-DeepSeek lookalike host MUST NOT trigger.
	if _, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "claude-other", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn,
		},
		BackendEnv: &account.BackendEnv{
			Ref: "other", BaseURL: "https://evil-deepseek.com/anthropic", AuthToken: dsKey,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.ProbeAccount(ctx, "claude-other", ProbeOptions{NoPersist: true}); err != nil {
		t.Fatal(err)
	}
	if dsHits != 2 {
		t.Fatalf("non-DeepSeek host triggered DeepSeek plugin: hits=%d", dsHits)
	}

	// 3b. Plaintext http://api.deepseek.com MUST NOT trigger bearer-token auto-wire.
	if _, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "claude-ds-http", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn,
		},
		BackendEnv: &account.BackendEnv{
			Ref: "ds-http", BaseURL: "http://api.deepseek.com/anthropic", AuthToken: dsKey,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.ProbeAccount(ctx, "claude-ds-http", ProbeOptions{NoPersist: true}); err != nil {
		t.Fatal(err)
	}
	if dsHits != 2 {
		t.Fatalf("plaintext http:// DeepSeek unexpectedly triggered auto-wire: hits=%d", dsHits)
	}

	// Legacy v0.1.0 numeric WindowStatus values in windows_json must decode without loss.
	legacyWins := decodeWindowsJSON([]byte(`[{"id":"7d","label":"7d","remaining_pct":0,"used_pct":100,"status":3},{"id":"5h","label":"5h","remaining_pct":10,"used_pct":90,"status":2}]`))
	if len(legacyWins) != 2 || legacyWins[0].Status != model.WindowExhausted || legacyWins[1].Status != model.WindowLow {
		t.Fatalf("legacy numeric WindowStatus decode failed: %+v", legacyWins)
	}

	// 4. HTTP 401 marks AuthExpired and scrubs the key.
	status = http.StatusUnauthorized
	expObs, err := rt.ProbeAccount(ctx, "claude-ds", ProbeOptions{NoPersist: true})
	if err != nil {
		t.Fatalf("401 probe err: %v", err)
	}
	if expObs.AccountStatus == nil || expObs.AccountStatus.AuthState != state.AuthExpired {
		t.Fatalf("expected AuthExpired on 401, got %+v", expObs.AccountStatus)
	}
	if strings.Contains(expObs.Error, dsKey) {
		t.Fatalf("DeepSeek key leaked in error: %q", expObs.Error)
	}

	// 5. Custom registered Claude plugin takes precedence over DeepSeek auto-wire.
	status = http.StatusOK
	var customCalled bool
	rt.RegisterQuotaPlugin(account.ProviderClaude, &funcQuotaPlugin{
		name: "custom-claude",
		fn: func(_ context.Context, req quota.ProbeRequest) (quota.Observation, error) {
			customCalled = true
			return quota.Observation{
				AccountID: req.Account.AccountID, Provider: req.Account.Provider,
				Source: quota.SourcePluginHTTP, Scope: quota.ScopeAccount,
				Availability: quota.AvailabilityObserved, FetchedAt: clk.Now(),
				Windows: []quota.QuotaWindow{},
			}, nil
		},
	})
	if _, err := rt.ProbeAccount(ctx, "claude-ds", ProbeOptions{NoPersist: true}); err != nil {
		t.Fatal(err)
	}
	if !customCalled || dsHits != 3 {
		t.Fatalf("expected custom plugin precedence: customCalled=%v dsHits=%d (want 3)", customCalled, dsHits)
	}
}

type funcQuotaPlugin struct {
	name string
	fn   func(ctx context.Context, req quota.ProbeRequest) (quota.Observation, error)
}

func (f *funcQuotaPlugin) Name() string { return f.name }
func (f *funcQuotaPlugin) Probe(ctx context.Context, req quota.ProbeRequest) (quota.Observation, error) {
	return f.fn(ctx, req)
}

func accountToTestJournal(a account.Account) journal.AccountRecord {
	return journal.AccountRecord{
		AccountID:      a.AccountID,
		Provider:       string(a.Provider),
		IsolationMode:  uint8(a.Mode),
		ProfileDir:     a.ProfileDir,
		Generation:     a.Generation,
		AuthState:      uint8(a.AuthState),
		IdentityDigest: a.IdentityDigest,
		Quarantined:    a.Quarantined,
		BackendEnvRef:  a.BackendEnvRef,
	}
}
