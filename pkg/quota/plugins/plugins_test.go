package plugins

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestHTTPSafety_RedirectInBandErrorAndSizeCap(t *testing.T) {
	var hitTarget atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitTarget.Store(true)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer target.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirector.Close()

	ds := &DeepSeekPlugin{BaseURL: redirector.URL, APIKey: "sk-secret-test"}
	obs, err := ds.Probe(context.Background(), quota.ProbeRequest{
		Account: account.Account{AccountID: "ds1", Provider: account.ProviderClaude, Generation: 1},
	})
	if !errors.Is(err, ErrRedirectRefused) || obs.Availability != quota.AvailabilityError {
		t.Fatalf("redirect probe = (%+v, %v), want ErrRedirectRefused", obs, err)
	}
	if hitTarget.Load() {
		t.Fatal("redirect target was contacted (Bearer leak risk)")
	}
	if strings.Contains(obs.Error, "sk-secret-test") {
		t.Fatalf("API key leaked in error: %s", obs.Error)
	}

	if err := CheckInBandError([]byte(`{"error":{"message":"boom"}}`)); !errors.Is(err, ErrInBandError) {
		t.Fatalf("object in-band error = %v", err)
	}
	if err := CheckInBandError([]byte(`[{"error":{"message":"boom"}}]`)); !errors.Is(err, ErrInBandError) {
		t.Fatalf("array in-band error = %v", err)
	}
	if err := CheckInBandError([]byte(`{"is_available":true}`)); err != nil {
		t.Fatalf("clean payload flagged as error: %v", err)
	}

	big := strings.NewReader(strings.Repeat("x", int(DefaultMaxResponseBytes)+10))
	if _, err := ReadLimitedBody(big, DefaultMaxResponseBytes); !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("ReadLimitedBody err = %v, want ErrResponseTooLarge", err)
	}
}

func TestDeepSeekPlugin_BalanceParsing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/user/balance" || r.Header.Get("Authorization") != "Bearer sk-ds-123" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"is_available":true,"balance_infos":[{"currency":"CNY","total_balance":"42.50","granted_balance":"2.50","topped_up_balance":"40.00"}]}`))
	}))
	defer srv.Close()

	ds := &DeepSeekPlugin{BaseURL: srv.URL, APIKey: "sk-ds-123"}
	obs, err := ds.Probe(context.Background(), quota.ProbeRequest{
		Account: account.Account{AccountID: "ds", Provider: account.ProviderClaude, Generation: 1},
	})
	if err != nil {
		t.Fatalf("DeepSeek Probe failed: %v", err)
	}
	if obs.Availability != quota.AvailabilityObserved || obs.Source != quota.SourcePluginHTTP {
		t.Fatalf("unexpected obs meta: %+v", obs)
	}
	if obs.Balance == nil || obs.Balance.Available == nil || !*obs.Balance.Available || len(obs.Balance.Balances) != 1 {
		t.Fatalf("unexpected balance: %+v", obs.Balance)
	}
	b := obs.Balance.Balances[0]
	if b.Currency != "CNY" || b.Total == nil || *b.Total != 42.5 || b.ToppedUp == nil || *b.ToppedUp != 40 || b.Granted == nil || *b.Granted != 2.5 {
		t.Fatalf("unexpected balance info: %+v", b)
	}
	if len(obs.Windows) != 0 {
		t.Fatalf("balance must not fabricate percentage windows: %+v", obs.Windows)
	}
}

func TestClaudeOAuthPlugin_UsageProfileAnd401(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("anthropic-beta") != ClaudeOAuthBetaHeader {
			http.Error(w, "missing beta header", http.StatusBadRequest)
			return
		}
		if code.Load() == http.StatusUnauthorized {
			http.Error(w, "expired", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/oauth/usage":
			_, _ = w.Write([]byte(`{"five_hour":{"utilization":30,"resets_at":"2026-12-31T00:00:00Z"}}`))
		case "/api/oauth/profile":
			_, _ = w.Write([]byte(`{"account":{"email":"claude-user@example.com","has_claude_max":true},"organization":{"organization_type":"claude_max","rate_limit_tier":"default_claude_max_20x"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	plugin := &ClaudeOAuthPlugin{
		BaseURL:     srv.URL,
		AccessToken: func(_ context.Context) (string, error) { return "tok-claude-secret", nil },
	}
	obs, err := plugin.Probe(context.Background(), quota.ProbeRequest{
		Account: account.Account{AccountID: "cl1", Provider: account.ProviderClaude, Generation: 1},
	})
	if err != nil {
		t.Fatalf("ClaudeOAuth Probe failed: %v", err)
	}
	if obs.Availability != quota.AvailabilityObserved || len(obs.Windows) != 1 || *obs.Windows[0].RemainingPct != 70 {
		t.Fatalf("unexpected claude obs: %+v", obs)
	}
	raw, _ := json.Marshal(obs)
	if strings.Contains(string(raw), "claude-user@example.com") || strings.Contains(string(raw), "tok-claude-secret") {
		t.Fatalf("secret/email leaked in claude obs: %s", raw)
	}

	code.Store(http.StatusUnauthorized)
	obs, err = plugin.Probe(context.Background(), quota.ProbeRequest{
		Account: account.Account{AccountID: "cl1", Provider: account.ProviderClaude, Generation: 1},
	})
	if err == nil || obs.AccountStatus == nil || obs.AccountStatus.AuthState != state.AuthExpired {
		t.Fatalf("401 obs = (%+v, %v), want AuthExpired", obs, err)
	}
}

func TestGravitasAgyPlugin_LoopbackGuardAndMultiAccountNormalization(t *testing.T) {
	// Reject non-loopback hosts fail-closed before connecting.
	nonLoop := &GravitasAgyPlugin{BaseURL: "https://example.com:8787"}
	if _, err := nonLoop.ProbeAllAccounts(context.Background()); !errors.Is(err, ErrNonLoopbackURL) {
		t.Fatalf("non-loopback err = %v, want ErrNonLoopbackURL", err)
	}

	// Reject hostname localhost (only literal loopback IP 127.0.0.1 / ::1).
	hostLocal := &GravitasAgyPlugin{BaseURL: "http://localhost:8787"}
	if _, err := hostLocal.ProbeAllAccounts(context.Background()); !errors.Is(err, ErrNonLoopbackURL) {
		t.Fatalf("localhost err = %v, want ErrNonLoopbackURL", err)
	}

	dir := t.TempDir()
	tokPath := filepath.Join(dir, "gravitas.tok")
	if err := os.WriteFile(tokPath, []byte("grav-tok-999\n"), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}

	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/accounts/agy" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer grav-tok-999" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{
			"activeAccountId":"acct-1",
			"accounts":[
				{
					"id":"acct-1","label":"Main","email":"one@example.com","tier":"Google AI Ultra",
					"active":true,"status":"active","freshness":"live","checkedAt":"2026-12-30T11:59:00Z",
					"groups":[{"name":"Gemini Models","slug":"gemini","buckets":[
						{"id":"gemini-5h","name":"Gemini 5h","window":"5h","remaining_pct":67,"reset_time":"2026-12-30T16:00:00Z"},
						{"id":"gemini-missing","name":"Missing","window":"7d","remaining_pct":null,"reset_time":"2026-12-31T00:00:00Z"}
					]}]
				},
				{
					"id":"acct-2","label":"Backup","email":"two@example.com","tier":"",
					"active":false,"status":"ready","freshness":"stale","checkedAt":"2026-12-30T10:00:00Z",
					"groups":[{"name":"3P","slug":"3p","buckets":[
						{"id":"3p-5h","name":"3P 5h","window":"5h","remaining_pct":true,"reset_time":"1970-01-01T00:00:00Z"}
					]}]
				}
			]
		}`))
	}))
	defer srv.Close()

	gp := &GravitasAgyPlugin{
		BaseURL:   srv.URL,
		TokenFile: tokPath,
		Clock:     func() time.Time { return now },
	}
	list, err := gp.ProbeAllAccounts(context.Background())
	if err != nil {
		t.Fatalf("ProbeAllAccounts failed: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("len(list) = %d, want 2", len(list))
	}
	if list[0].AccountID != "acct-1" || list[0].Source != quota.SourcePluginHTTP || list[0].Provider != account.ProviderAgy {
		t.Fatalf("unexpected acct-1 meta: %+v", list[0])
	}
	if len(list[0].Windows) != 2 || list[0].Windows[0].RemainingPct == nil || *list[0].Windows[0].RemainingPct != 67 {
		t.Fatalf("acct-1 windows = %+v", list[0].Windows)
	}
	if list[0].Windows[1].RemainingPct != nil || list[0].Windows[1].Status != quota.WindowUnknown {
		t.Fatalf("null remaining_pct collapsed: %+v", list[0].Windows[1])
	}
	if list[1].Windows[0].RemainingPct != nil || list[1].Windows[0].Status != quota.WindowUnknown || list[1].Windows[0].ResetsAt != nil {
		t.Fatalf("bool remaining_pct / epoch reset collapsed: %+v", list[1].Windows[0])
	}
	if !list[1].Stale || list[1].AccountStatus.PlanType != nil || list[1].AccountStatus.AuthState != state.AuthLoggedIn {
		t.Fatalf("acct-2 stale/planType/auth = (%v, %v, %v)", list[1].Stale, list[1].AccountStatus.PlanType, list[1].AccountStatus.AuthState)
	}
	if list[0].AccountStatus.IdentityDigest == list[1].AccountStatus.IdentityDigest {
		t.Fatal("distinct emails produced identical digests")
	}
	raw, _ := json.Marshal(list)
	if strings.Contains(string(raw), "one@example.com") || strings.Contains(string(raw), "two@example.com") || strings.Contains(string(raw), "grav-tok-999") {
		t.Fatalf("PII/token leaked in gravitas observations: %s", raw)
	}

	// Single-account Probe refuses to misattribute an unknown ID.
	miss, err := gp.Probe(context.Background(), quota.ProbeRequest{
		Account: account.Account{AccountID: "acct-unknown", Provider: account.ProviderAgy},
	})
	if err != nil || miss.Availability != quota.AvailabilityUnconfigured {
		t.Fatalf("unknown acct Probe = (%+v, %v), want unconfigured", miss, err)
	}
}
