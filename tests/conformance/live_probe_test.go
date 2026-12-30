//go:build live

package conformance_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/plugins"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

var (
	liveEmailRe       = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)
	liveSecretValueRe = regexp.MustCompile(`"(?:access_token|refresh_token|id_token|api_key)"\s*:\s*"[^"]+"`)
)

func assertNoLiveLeak(t *testing.T, label string, raw []byte) {
	t.Helper()
	s := string(raw)
	if match := liveEmailRe.FindString(s); match != "" {
		t.Fatalf("%s leaked raw email pattern (len=%d)", label, len(match))
	}
	if liveSecretValueRe.MatchString(s) {
		t.Fatalf("%s leaked string-valued token field", label)
	}
	for _, needle := range []string{"ya29.", "sk-", "Bearer ey", "1//", "AIza", "ghp_", "AKIA"} {
		if strings.Contains(s, needle) {
			t.Fatalf("%s leaked secret marker %q", label, needle)
		}
	}
}

func summarizeObs(o quota.Observation) string {
	plan := "unknown"
	auth := "unknown"
	dig := "-"
	if o.AccountStatus != nil {
		auth = o.AccountStatus.AuthState.String()
		if o.AccountStatus.PlanType != nil && *o.AccountStatus.PlanType != "" {
			plan = *o.AccountStatus.PlanType
		}
		if len(o.AccountStatus.IdentityDigest) >= 12 {
			dig = o.AccountStatus.IdentityDigest[:12]
		}
	}
	var wins []string
	for _, w := range o.Windows {
		if w.RemainingPct == nil {
			wins = append(wins, w.ID+"=unknown")
		} else {
			wins = append(wins, w.ID+"="+formatPct(*w.RemainingPct))
		}
	}
	winStr := "unknown"
	if len(wins) > 0 {
		winStr = strings.Join(wins, ",")
	}
	return "acct=" + o.AccountID +
		" prov=" + string(o.Provider) +
		" src=" + string(o.Source) +
		" avail=" + string(o.Availability) +
		" auth=" + auth +
		" plan=" + plan +
		" digest=" + dig +
		" windows=[" + winStr + "]"
}

func formatPct(v float64) string {
	b, _ := json.Marshal(v)
	return string(b) + "%"
}

func TestLiveProbeMultiAccount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	userHome, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("UserHomeDir: %v", err)
	}

	tmpDir := t.TempDir()
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = tmpDir
	cfg.DBPath = filepath.Join(tmpDir, "live.db")
	cfg.GOOS = "darwin"
	cfg.PathEnv = os.Getenv("PATH")
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer func() {
		cCtx, cCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cCancel()
		_ = rt.Close(cCtx)
	}()

	sub := rt.Subscribe(activity.Filter{MaxLevel: activity.LevelL2})
	defer sub.Close()

	// Helper to register & probe native accounts inside temp live.db only.
	registerAndProbeNative := func(id string, p account.Provider) quota.Observation {
		t.Helper()
		if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
			RegisterRequest: account.RegisterRequest{
				AccountID: id, Provider: p, Mode: state.IsolationNative, AuthState: state.AuthUnknown,
			},
		}); err != nil {
			t.Fatalf("RegisterAccount(%s): %v", id, err)
		}
		obs, err := rt.ProbeAccount(ctx, id, runtime.ProbeOptions{})
		if err != nil {
			t.Fatalf("ProbeAccount(%s): %v", id, err)
		}
		raw, _ := json.Marshal(obs)
		assertNoLiveLeak(t, id, raw)
		t.Logf("LIVE %s", summarizeObs(obs))
		return obs
	}

	// Read-only prober for existing ~/.codices/engines/* directories (never mutates dirs/auth files).
	roProber := quota.NewProber(nil)
	roProber.HomeRoot = tmpDir

	// 1. Codex (native + existing isolated slots).
	codexNative := registerAndProbeNative("live-codex-native", account.ProviderCodex)
	if codexNative.Availability != quota.AvailabilityObserved {
		t.Fatalf("codex native avail = %s (err=%q), want observed", codexNative.Availability, codexNative.Error)
	}

	codexFileDir := filepath.Join(userHome, ".codices", "engines", "codex", "qa-codex-file-01")
	if fi, sErr := os.Stat(codexFileDir); sErr == nil && fi.IsDir() {
		obs := roProber.Probe(ctx, quota.ProbeRequest{
			Account: account.Account{AccountID: "qa-codex-file-01", Provider: account.ProviderCodex, Mode: state.IsolationIsolated, ProfileDir: codexFileDir, Generation: 1},
		})
		raw, _ := json.Marshal(obs)
		assertNoLiveLeak(t, "qa-codex-file-01", raw)
		t.Logf("LIVE %s", summarizeObs(obs))
		if obs.Availability != quota.AvailabilityObserved {
			t.Fatalf("qa-codex-file-01 avail = %s (err=%q), want observed", obs.Availability, obs.Error)
		}
		if len(obs.Windows) == 0 && obs.Balance == nil {
			t.Fatalf("qa-codex-file-01 expected windows or credits, got %+v", obs)
		}
		if obs.AccountStatus == nil || len(obs.AccountStatus.IdentityDigest) != 64 {
			t.Fatalf("qa-codex-file-01 expected 64-hex IdentityDigest, got %+v", obs.AccountStatus)
		}
	} else {
		t.Logf("SKIP qa-codex-file-01: dir absent")
	}

	codexEmptyDir := filepath.Join(userHome, ".codices", "engines", "codex", "qa-codex-01")
	if fi, sErr := os.Stat(codexEmptyDir); sErr == nil && fi.IsDir() {
		obs := roProber.Probe(ctx, quota.ProbeRequest{
			Account: account.Account{AccountID: "qa-codex-01", Provider: account.ProviderCodex, Mode: state.IsolationIsolated, ProfileDir: codexEmptyDir, Generation: 1},
		})
		raw, _ := json.Marshal(obs)
		assertNoLiveLeak(t, "qa-codex-01", raw)
		t.Logf("LIVE %s", summarizeObs(obs))
		if obs.Availability != quota.AvailabilityUnconfigured || obs.AccountStatus == nil || obs.AccountStatus.AuthState != state.AuthLoggedOut {
			t.Fatalf("qa-codex-01 = %+v, want unconfigured/logged_out", obs)
		}
	} else {
		t.Logf("SKIP qa-codex-01: dir absent")
	}

	// 2. Grok (native + existing isolated slot).
	grokNative := registerAndProbeNative("live-grok-native", account.ProviderGrok)
	if grokNative.Availability != quota.AvailabilityObserved {
		t.Fatalf("grok native avail = %s (err=%q), want observed", grokNative.Availability, grokNative.Error)
	}
	if grokNative.AccountStatus == nil || len(grokNative.AccountStatus.IdentityDigest) != 64 {
		t.Fatalf("grok native expected 64-hex IdentityDigest, got %+v", grokNative.AccountStatus)
	}

	grokIsoDir := filepath.Join(userHome, ".codices", "engines", "grok", "qa-grok-01")
	if fi, sErr := os.Stat(grokIsoDir); sErr == nil && fi.IsDir() {
		obs := roProber.Probe(ctx, quota.ProbeRequest{
			Account: account.Account{AccountID: "qa-grok-01", Provider: account.ProviderGrok, Mode: state.IsolationIsolated, ProfileDir: grokIsoDir, Generation: 1},
		})
		raw, _ := json.Marshal(obs)
		assertNoLiveLeak(t, "qa-grok-01", raw)
		t.Logf("LIVE %s", summarizeObs(obs))
		if obs.Availability != quota.AvailabilityObserved {
			t.Fatalf("qa-grok-01 avail = %s (err=%q), want observed", obs.Availability, obs.Error)
		}
		if obs.AccountStatus == nil || len(obs.AccountStatus.IdentityDigest) != 64 {
			t.Fatalf("qa-grok-01 expected 64-hex IdentityDigest, got %+v", obs.AccountStatus)
		}
	} else {
		t.Logf("SKIP qa-grok-01: dir absent")
	}

	// 3. Antigravity (native w/ flock + isolated empty temp HOME + opt-in Gravitas plugin).
	agyNative := registerAndProbeNative("live-agy-native", account.ProviderAgy)
	switch agyNative.Availability {
	case quota.AvailabilityObserved:
		if len(agyNative.Windows) == 0 {
			t.Fatalf("agy native expected windows, got empty")
		}
	case quota.AvailabilityError:
		if !strings.Contains(agyNative.Error, "Eligibility check failed") {
			t.Fatalf("agy native avail = error (err=%q), want observed or upstream eligibility error", agyNative.Error)
		}
		if len(agyNative.Windows) != 0 {
			t.Fatalf("agy native error must not fabricate windows: %+v", agyNative.Windows)
		}
		t.Logf("NOTE live-agy-native returned upstream eligibility refusal honestly (err=%q, windows=empty)", agyNative.Error)
	default:
		t.Fatalf("agy native avail = %s (err=%q), want observed", agyNative.Availability, agyNative.Error)
	}

	emptyAgyDir := t.TempDir()
	if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "live-agy-iso-empty", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, ProfileDir: emptyAgyDir, AuthState: state.AuthUnknown,
		},
	}); err != nil {
		t.Fatalf("RegisterAccount(agy empty): %v", err)
	}
	agyIso, err := rt.ProbeAccount(ctx, "live-agy-iso-empty", runtime.ProbeOptions{})
	if err != nil {
		t.Fatalf("ProbeAccount(agy empty): %v", err)
	}
	rawAgyIso, _ := json.Marshal(agyIso)
	assertNoLiveLeak(t, "live-agy-iso-empty", rawAgyIso)
	t.Logf("LIVE %s", summarizeObs(agyIso))
	if agyIso.Availability != quota.AvailabilityUnconfigured || agyIso.AccountStatus == nil || agyIso.AccountStatus.AuthState != state.AuthLoggedOut {
		t.Fatalf("isolated empty agy = %+v, want unconfigured/logged_out (zero Keychain leak!)", agyIso)
	}

	tokPath := filepath.Join(userHome, ".mochie-dev", "token")
	if _, sErr := os.Stat(tokPath); sErr == nil {
		hc := &http.Client{
			Timeout:   5 * time.Second,
			Transport: &http.Transport{DisableKeepAlives: true},
		}
		defer hc.CloseIdleConnections()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, plugins.DefaultGravitasBaseURL+"/health", nil)
		if resp, rErr := hc.Do(req); rErr == nil {
			_ = resp.Body.Close()
			pl := &plugins.GravitasAgyPlugin{
				BaseURL:    plugins.DefaultGravitasBaseURL,
				TokenFile:  tokPath,
				HTTPClient: hc,
			}
			all, pErr := pl.ProbeAllAccounts(ctx)
			if pErr != nil {
				t.Logf("SKIP GravitasAgyPlugin: %v", pErr)
			} else {
				if len(all) < 2 {
					t.Fatalf("GravitasAgyPlugin returned %d accounts, want >= 2", len(all))
				}
				for _, o := range all {
					raw, _ := json.Marshal(o)
					assertNoLiveLeak(t, "gravitas:"+o.AccountID, raw)
					if o.AccountStatus == nil || len(o.AccountStatus.IdentityDigest) != 64 {
						t.Fatalf("gravitas %s missing 64-hex IdentityDigest", o.AccountID)
					}
					t.Logf("LIVE %s", summarizeObs(o))
				}
			}
		} else {
			t.Logf("SKIP GravitasAgyPlugin: daemon unreachable on loopback")
		}
	} else {
		t.Logf("SKIP GravitasAgyPlugin: token file absent")
	}

	// 4. Claude (native rc=1 decoded cleanly + isolated empty CLAUDE_CONFIG_DIR).
	claudeNative := registerAndProbeNative("live-claude-native", account.ProviderClaude)
	if claudeNative.Availability != quota.AvailabilityObserved {
		t.Fatalf("claude native avail = %s (err=%q), want observed", claudeNative.Availability, claudeNative.Error)
	}
	if claudeNative.AccountStatus != nil && claudeNative.AccountStatus.AuthState == state.AuthLoggedOut && claudeNative.AccountStatus.PlanType != nil {
		t.Fatalf("claude logged-out must have nil PlanType, got %q", *claudeNative.AccountStatus.PlanType)
	}

	emptyClaudeDir := t.TempDir()
	if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "live-claude-iso-empty", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, ProfileDir: emptyClaudeDir, AuthState: state.AuthUnknown,
		},
	}); err != nil {
		t.Fatalf("RegisterAccount(claude empty): %v", err)
	}
	claudeIso, err := rt.ProbeAccount(ctx, "live-claude-iso-empty", runtime.ProbeOptions{})
	if err != nil {
		t.Fatalf("ProbeAccount(claude empty): %v", err)
	}
	rawClaudeIso, _ := json.Marshal(claudeIso)
	assertNoLiveLeak(t, "live-claude-iso-empty", rawClaudeIso)
	t.Logf("LIVE %s", summarizeObs(claudeIso))

	// 5. Verify zero raw emails/tokens in persisted activities & Bus.
	hist, hSub, err := rt.SubscribeFrom(ctx, 0, activity.Filter{MaxLevel: activity.LevelL2})
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	hSub.Close()
	for _, env := range hist {
		b, _ := json.Marshal(env)
		assertNoLiveLeak(t, "activity", b)
	}
drainBus:
	for {
		select {
		case env := <-sub.Events():
			b, _ := json.Marshal(env)
			assertNoLiveLeak(t, "bus", b)
		default:
			break drainBus
		}
	}
}
