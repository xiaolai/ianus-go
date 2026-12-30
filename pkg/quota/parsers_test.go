package quota_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func findWindow(windows []quota.QuotaWindow, id string) (quota.QuotaWindow, bool) {
	for _, w := range windows {
		if w.ID == id {
			return w, true
		}
	}
	return quota.QuotaWindow{}, false
}

func TestParseCodexAccountAndRateLimits(t *testing.T) {
	// account == null -> logged out, plan nil.
	acc, err := quota.ParseCodexAccountRead([]byte(`{"account":null}`))
	if err != nil {
		t.Fatalf("null account err: %v", err)
	}
	if acc.AccountPresent || acc.Status == nil || acc.Status.AuthState != state.AuthLoggedOut || acc.Status.PlanType != nil {
		t.Fatalf("unexpected null account result: %+v", acc)
	}

	// chatgpt account hashes email and discards raw email; "unknown" plan -> nil.
	rawEmail := "alice@example.com"
	acc, err = quota.ParseCodexAccountRead([]byte(`{"account":{"type":"chatgpt","email":"alice@example.com","planType":"unknown"},"requiresOpenaiAuth":true}`))
	if err != nil {
		t.Fatalf("chatgpt account err: %v", err)
	}
	if !acc.AccountPresent || acc.AccountType != "chatgpt" || acc.Status.AuthState != state.AuthLoggedIn {
		t.Fatalf("unexpected chatgpt account: %+v", acc)
	}
	wantDigest := account.IdentityDigest(account.ProviderCodex, rawEmail)
	if acc.Status.IdentityDigest != wantDigest || strings.Contains(acc.Status.IdentityDigest, rawEmail) {
		t.Fatalf("bad digest: %q want %q", acc.Status.IdentityDigest, wantDigest)
	}
	if acc.Status.PlanType != nil {
		t.Fatalf("unknown planType must be nil, got %v", *acc.Status.PlanType)
	}

	// rateLimitsByLimitId with 300m->5h, 10080m->7d, spendControlReached: null, bad reset credit ignored.
	rl, err := quota.ParseCodexRateLimits([]byte(`{
		"ordinaryUsageAllowed": true,
		"rateLimitResetCredits": {"broken": [1,2,3]},
		"rateLimitsByLimitId": {
			"codex": {
				"primary": {"usedPercent": 25, "windowDurationMins": 300, "resetsAt": 1798643045},
				"secondary": {"usedPercent": 85, "windowDurationMins": 10080, "resetsAt": 1798700000},
				"spendControlReached": null,
				"credits": {"hasCredits": true, "unlimited": false, "balance": "12.50"}
			},
			"codex_bengalfox": {
				"primary": {"usedPercent": 10, "windowDurationMins": 300, "resetsAt": 1798643045}
			}
		}
	}`), quota.DefaultLowThresholdBP)
	if err != nil {
		t.Fatalf("rate limits err: %v", err)
	}
	if rl.SpendControlReached != nil {
		t.Fatalf("spendControlReached null must stay nil, got %v", *rl.SpendControlReached)
	}
	w5, ok := findWindow(rl.Windows, "5h")
	if !ok || w5.RemainingPct == nil || *w5.RemainingPct != 75 || w5.Status != model.WindowAvailable {
		t.Fatalf("bad 5h window: %+v", w5)
	}
	w7, ok := findWindow(rl.Windows, "7d")
	if !ok || w7.RemainingPct == nil || *w7.RemainingPct != 15 || w7.Status != model.WindowLow {
		t.Fatalf("bad 7d window: %+v", w7)
	}
	wb, ok := findWindow(rl.Windows, "codex_bengalfox:5h")
	if !ok || wb.RemainingPct == nil || *wb.RemainingPct != 90 {
		t.Fatalf("bad scoped window: %+v", wb)
	}
	if rl.Balance == nil || rl.Balance.Credits == nil || *rl.Balance.Credits != 12.5 {
		t.Fatalf("bad balance: %+v", rl.Balance)
	}

	// Fallback to rateLimits + over-quota without usedPercent -> 0% exhausted.
	rlEx, err := quota.ParseCodexRateLimits([]byte(`{
		"ordinaryUsageAllowed": false,
		"rateLimits": {
			"rateLimitReachedType": "rate_limit_reached",
			"primary": {"windowDurationMins": 300}
		}
	}`), quota.DefaultLowThresholdBP)
	if err != nil {
		t.Fatalf("exhausted fallback err: %v", err)
	}
	wEx, ok := findWindow(rlEx.Windows, "5h")
	if !ok || wEx.RemainingPct == nil || *wEx.RemainingPct != 0 || wEx.Status != model.WindowExhausted {
		t.Fatalf("over-quota must map to 0%% exhausted, got %+v", wEx)
	}

	// Missing/malformed usedPercent without billing exhaustion -> Unknown (nil), never 0%.
	for _, payload := range []string{
		`{"rateLimits":{"primary":{"windowDurationMins":300}}}`,
		`{"rateLimits":{"primary":{"usedPercent":null,"windowDurationMins":300}}}`,
		`{"rateLimits":{"primary":{"usedPercent":"bad","windowDurationMins":300}}}`,
		`{"rateLimits":{"primary":{"usedPercent":true,"windowDurationMins":300}}}`,
		`{"rateLimits":{"primary":{"usedPercent":-5,"windowDurationMins":300}}}`,
		`{"rateLimits":{"primary":{"usedPercent":105,"windowDurationMins":300}}}`,
	} {
		got, err := quota.ParseCodexRateLimits([]byte(payload), quota.DefaultLowThresholdBP)
		if err != nil {
			t.Fatalf("payload %s err: %v", payload, err)
		}
		if len(got.Windows) != 1 || got.Windows[0].RemainingPct != nil || got.Windows[0].Status != model.WindowUnknown {
			t.Fatalf("payload %s collapsed to non-unknown: %+v", payload, got.Windows)
		}
	}

	// Empty object returns empty windows without error.
	empty, err := quota.ParseCodexRateLimits([]byte(`{}`), quota.DefaultLowThresholdBP)
	if err != nil || len(empty.Windows) != 0 {
		t.Fatalf("empty payload = (%+v, %v)", empty, err)
	}

	// ordinaryUsageAllowed:false or rateLimitReachedType != nil with zero buckets emits synthetic exhausted codex window.
	for _, payload := range []string{
		`{"ordinaryUsageAllowed":false,"rateLimits":null,"rateLimitsByLimitId":{}}`,
		`{"rateLimitReachedType":"rate_limit_reached","rateLimitsByLimitId":{}}`,
		`{"ordinaryUsageAllowed":false,"rateLimitsByLimitId":{"codex":null}}`,
	} {
		syn, err := quota.ParseCodexRateLimits([]byte(payload), quota.DefaultLowThresholdBP)
		if err != nil {
			t.Fatalf("synthetic exhausted payload %s err: %v", payload, err)
		}
		if !syn.Exhausted || len(syn.Windows) != 1 {
			t.Fatalf("payload %s = %+v, want 1 synthetic exhausted window", payload, syn)
		}
		w := syn.Windows[0]
		if w.ID != "codex" || w.Label != "codex" || w.RemainingPct == nil || *w.RemainingPct != 0 || w.UsedPct == nil || *w.UsedPct != 100 || w.Status != model.WindowExhausted {
			t.Fatalf("payload %s bad synthetic window: %+v", payload, w)
		}
	}

	// Codex models list.
	models, err := quota.ParseCodexModels([]byte(`{"data":[{"id":"gpt-5.4","displayName":"GPT-5.4","isDefault":true,"supportedReasoningEfforts":[{"reasoningEffort":"low"},{"reasoningEffort":"high"}],"defaultReasoningEffort":"high"}]}`))
	if err != nil || len(models) != 1 || models[0].ID != "gpt-5.4" || len(models[0].SupportsEffort) != 2 {
		t.Fatalf("ParseCodexModels = (%+v, %v)", models, err)
	}
}

func TestParseAgyUsageLoginModels(t *testing.T) {
	windows, err := quota.ParseAgyUsage([]byte(`{
		"command": {
			"data": {
				"groups": [
					{
						"name": "Gemini",
						"slug": "gemini",
						"buckets": [
							{"id": "5h", "label": "5h", "remaining_pct": 80, "reset_time": "2026-12-30T15:00:00Z"},
							{"id": "weekly", "label": "Weekly", "remaining_fraction": 0.15, "reset_time": "1970-01-01T00:00:00Z"}
						]
					},
					{
						"name": "3P Models",
						"buckets": [
							{"id": "missing"},
							{"id": "boolval", "remaining_pct": true},
							{"id": "badstr", "remaining_fraction": "bad"},
							{"id": "neg", "remaining_pct": -5},
							{"id": "over", "remaining_pct": 105}
						]
					}
				]
			}
		}
	}`), quota.DefaultLowThresholdBP)
	if err != nil {
		t.Fatalf("ParseAgyUsage err: %v", err)
	}
	if len(windows) != 7 {
		t.Fatalf("got %d windows, want 7: %+v", len(windows), windows)
	}
	g5, ok := findWindow(windows, "gemini:5h")
	if !ok || g5.RemainingPct == nil || *g5.RemainingPct != 80 || g5.ResetsAt == nil {
		t.Fatalf("bad gemini:5h: %+v", g5)
	}
	gw, ok := findWindow(windows, "gemini:weekly")
	if !ok || gw.RemainingPct == nil || *gw.RemainingPct != 15 || gw.Status != model.WindowLow || gw.ResetsAt != nil {
		t.Fatalf("bad gemini:weekly (epoch sentinel must be nil): %+v", gw)
	}
	for _, id := range []string{"3p:missing", "3p:boolval", "3p:badstr", "3p:neg", "3p:over"} {
		w, ok := findWindow(windows, id)
		if !ok || w.RemainingPct != nil || w.UsedPct != nil || w.Status != model.WindowUnknown {
			t.Fatalf("bucket %s collapsed to non-unknown: %+v", id, w)
		}
	}

	// Empty usage payload never invents 0%.
	empty, err := quota.ParseAgyUsage([]byte(`{}`), quota.DefaultLowThresholdBP)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty agy usage = (%+v, %v)", empty, err)
	}

	// Login status hashes email and discards raw email.
	st, err := quota.ParseAgyLoginStatus([]byte(`{"loggedIn":true,"email":"bob@example.com","authMethod":"oauth-personal"}`))
	if err != nil {
		t.Fatalf("ParseAgyLoginStatus err: %v", err)
	}
	if st.AuthState != state.AuthLoggedIn || st.IdentityDigest != account.IdentityDigest(account.ProviderAgy, "bob@example.com") {
		t.Fatalf("bad agy login status: %+v", st)
	}

	// Agy models.
	models, err := quota.ParseAgyModels([]byte(`{"models":[{"id":"gemini-4-neon-high","displayName":"Gemini Neon"}]}`))
	if err != nil || len(models) != 1 || models[0].ID != "gemini-4-neon-high" {
		t.Fatalf("ParseAgyModels = (%+v, %v)", models, err)
	}
}

func TestParseGrokUsageAndWhoami(t *testing.T) {
	// CamelCase.
	camel, err := quota.ParseGrokUsage([]byte(`{
		"status": "ok",
		"plan": "",
		"period": "weekly",
		"usedPercent": 42,
		"resetsAt": "2026-12-31T00:00:00Z",
		"resetText": "Resets tomorrow",
		"payAsYouGo": {"mode": "off", "usedCents": 250}
	}`), quota.DefaultLowThresholdBP)
	if err != nil {
		t.Fatalf("camelCase grok err: %v", err)
	}
	if camel.PlanType != nil {
		t.Fatalf("empty plan must be nil, got %v", *camel.PlanType)
	}
	if len(camel.Windows) != 1 || camel.Windows[0].ID != "weekly" || camel.Windows[0].RemainingPct == nil || *camel.Windows[0].RemainingPct != 58 {
		t.Fatalf("bad camelCase window: %+v", camel.Windows)
	}
	if camel.PayAsYouGo == nil || camel.PayAsYouGo.Mode != "off" || camel.PayAsYouGo.UsedCents == nil || *camel.PayAsYouGo.UsedCents != 250 {
		t.Fatalf("bad payAsYouGo: %+v", camel.PayAsYouGo)
	}

	// Snake_case produces identical normalized window.
	snake, err := quota.ParseGrokUsage([]byte(`{
		"status": "ok",
		"plan": "SuperGrok",
		"period": "weekly",
		"used_percent": 42,
		"resets_at": "2026-12-31T00:00:00Z",
		"reset_text": "Resets tomorrow",
		"partialFailure": "ignored when pct valid"
	}`), quota.DefaultLowThresholdBP)
	if err != nil {
		t.Fatalf("snake_case grok err: %v", err)
	}
	if snake.PlanType == nil || *snake.PlanType != "SuperGrok" {
		t.Fatalf("bad plan: %+v", snake.PlanType)
	}
	if snake.PartialFailure != nil {
		t.Fatalf("partialFailure must be ignored when pct valid, got %v", *snake.PartialFailure)
	}
	if len(snake.Windows) != 1 || *snake.Windows[0].RemainingPct != *camel.Windows[0].RemainingPct || !snake.Windows[0].ResetsAt.Equal(*camel.Windows[0].ResetsAt) {
		t.Fatalf("dual casing mismatch: camel=%+v snake=%+v", camel.Windows, snake.Windows)
	}

	// Malformed pct values stay Unknown and surface sanitized partialFailure if present.
	for _, payload := range []string{
		`{}`,
		`{"usedPercent":null}`,
		`{"usedPercent":"bad"}`,
		`{"usedPercent":true}`,
		`{"usedPercent":-5}`,
		`{"usedPercent":105}`,
	} {
		got, err := quota.ParseGrokUsage([]byte(payload), quota.DefaultLowThresholdBP)
		if err != nil {
			t.Fatalf("grok payload %s err: %v", payload, err)
		}
		if len(got.Windows) != 1 || got.Windows[0].RemainingPct != nil || got.Windows[0].Status != model.WindowUnknown {
			t.Fatalf("grok payload %s collapsed: %+v", payload, got.Windows)
		}
	}
	pf, err := quota.ParseGrokUsage([]byte(`{"partialFailure":"Bearer sk-1234567890abcdefghij boom"}`), quota.DefaultLowThresholdBP)
	if err != nil || pf.PartialFailure == nil || strings.Contains(*pf.PartialFailure, "sk-1234567890abcdefghij") {
		t.Fatalf("partialFailure leaked or missing: %+v err=%v", pf, err)
	}
	for _, payload := range []string{
		`{"partialFailure":{"userId":"user-123","message":"usage unavailable"}}`,
		`{"partialFailure":["userId:user-123","secret"]}`,
		`{"partialFailure":true}`,
	} {
		pfObj, err := quota.ParseGrokUsage([]byte(payload), quota.DefaultLowThresholdBP)
		if err != nil || pfObj.PartialFailure == nil {
			t.Fatalf("structured partialFailure %s missing summary: %+v err=%v", payload, pfObj, err)
		}
		if *pfObj.PartialFailure != "grok usage partial failure" || strings.Contains(*pfObj.PartialFailure, "user-123") || strings.Contains(*pfObj.PartialFailure, "{") {
			t.Fatalf("structured partialFailure %s leaked raw JSON: %q", payload, *pfObj.PartialFailure)
		}
	}
	pfEmpty, err := quota.ParseGrokUsage([]byte(`{"partialFailure":""}`), quota.DefaultLowThresholdBP)
	if err != nil || pfEmpty.PartialFailure != nil {
		t.Fatalf("empty string partialFailure must be nil: %+v err=%v", pfEmpty, err)
	}

	// Whoami prefers userId over email and discards raw PII.
	who, err := quota.ParseGrokWhoami([]byte(`{
		"status":"ok",
		"isAuthenticated":true,
		"hasAccessToken":true,
		"hasRefreshToken":false,
		"userInfo":{"email":"carol@example.com","userId":"usr_999"}
	}`))
	if err != nil {
		t.Fatalf("ParseGrokWhoami err: %v", err)
	}
	if who.AuthState != state.AuthLoggedIn || who.IdentityDigest != account.IdentityDigest(account.ProviderGrok, "usr_999") {
		t.Fatalf("whoami must hash userId: %+v", who)
	}
}

func TestParseClaudeAuthUsageAndProfile(t *testing.T) {
	// Logged-out auth status (rc=1 JSON body) must decode cleanly with PlanType == nil.
	st, err := quota.ParseClaudeAuthStatus([]byte(`{
		"loggedIn": false,
		"authMethod": "none",
		"apiProvider": "firstParty",
		"projectsDirectory": "/Users/secretuser/projects",
		"configDirectory": "/Users/secretuser/.claude",
		"loginExpiresAt": null
	}`))
	if err != nil {
		t.Fatalf("ParseClaudeAuthStatus err: %v", err)
	}
	if st.AuthState != state.AuthLoggedOut || st.PlanType != nil {
		t.Fatalf("logged out claude status wrong: %+v", st)
	}

	// OAuth usage: five_hour, seven_day*, extra_usage (cents), dollarWindows (whole dollars), nullableBoolean.
	usage, err := quota.ParseClaudeOAuthUsage([]byte(`{
		"five_hour": {"utilization": 30, "resets_at": "2026-12-30T17:00:00Z"},
		"seven_day": {"utilization": 82.5, "resets_at": "2026-01-05T00:00:00Z"},
		"seven_day_sonnet": {"utilization": "bad", "resets_at": "1970-01-01T00:00:00Z"},
		"extra_usage": {
			"is_enabled": true,
			"monthly_limit": 20000,
			"used_credits": 450,
			"utilization": 2.25,
			"currency": "USD",
			"user_disabled": null,
			"spend_limit_reached": false
		},
		"cloud_credits": {
			"limit_dollars": 100,
			"used_dollars": 25.5,
			"remaining_dollars": 74.5,
			"utilization": 25.5,
			"resets_at": "2026-12-31T00:00:00Z"
		}
	}`), quota.DefaultLowThresholdBP)
	if err != nil {
		t.Fatalf("ParseClaudeOAuthUsage err: %v", err)
	}
	w5, ok := findWindow(usage.Windows, "5h")
	if !ok || w5.RemainingPct == nil || *w5.RemainingPct != 70 {
		t.Fatalf("bad five_hour: %+v", w5)
	}
	w7, ok := findWindow(usage.Windows, "7d")
	if !ok || w7.RemainingPct == nil || *w7.RemainingPct != 17.5 || w7.Status != model.WindowLow {
		t.Fatalf("bad seven_day: %+v", w7)
	}
	ws, ok := findWindow(usage.Windows, "7d:sonnet")
	if !ok || ws.RemainingPct != nil || ws.Status != model.WindowUnknown || ws.ResetsAt != nil {
		t.Fatalf("bad seven_day_sonnet must stay unknown: %+v", ws)
	}
	if usage.ExtraUsage == nil || usage.ExtraUsage.MonthlyLimitCents == nil || *usage.ExtraUsage.MonthlyLimitCents != 20000 {
		t.Fatalf("extra_usage cents wrong: %+v", usage.ExtraUsage)
	}
	if usage.ExtraUsage.UserDisabled != nil || usage.ExtraUsage.SpendLimitReached == nil || *usage.ExtraUsage.SpendLimitReached {
		t.Fatalf("nullableBoolean collapsed: %+v", usage.ExtraUsage)
	}
	if len(usage.DollarWindows) != 1 || usage.DollarWindows[0].LimitDollars == nil || *usage.DollarWindows[0].LimitDollars != 100 {
		t.Fatalf("dollarWindows whole dollars wrong: %+v", usage.DollarWindows)
	}

	// Profile org change clears stale RateLimitTier!
	orgA := "claude_pro"
	tierA := "default_claude_max_20x"
	prev := &accountStatusAlias{
		AuthState:     state.AuthLoggedIn,
		OrgType:       &orgA,
		RateLimitTier: &tierA,
	}
	merged, err := quota.ParseClaudeOAuthProfile([]byte(`{
		"account": {"email": "dave@example.com", "has_claude_max": false, "has_claude_pro": false},
		"organization": {"organization_type": "claude_team", "subscription_status": "active"}
	}`), prev)
	if err != nil {
		t.Fatalf("ParseClaudeOAuthProfile err: %v", err)
	}
	if merged.RateLimitTier != nil {
		t.Fatalf("org change must clear stale RateLimitTier, got %v", *merged.RateLimitTier)
	}
	if merged.OrgType == nil || *merged.OrgType != "claude_team" {
		t.Fatalf("bad orgType: %+v", merged.OrgType)
	}
	if merged.PlanType == nil || *merged.PlanType != "plan_team" {
		t.Fatalf("active claude_team must map to plan_team, got %+v", merged.PlanType)
	}
	if merged.IdentityDigest != account.IdentityDigest(account.ProviderClaude, "dave@example.com") {
		t.Fatalf("claude profile email must be hashed, got %q", merged.IdentityDigest)
	}

	// Empty profile never defaults PlanType to "free".
	emptyProf, err := quota.ParseClaudeOAuthProfile([]byte(`{}`), nil)
	if err != nil || emptyProf.PlanType != nil {
		t.Fatalf("empty profile must keep PlanType nil: %+v err=%v", emptyProf, err)
	}
}

type accountStatusAlias = quota.AccountStatusSnapshot

func TestParseAgyLoginStatusAndModelsPlaintext(t *testing.T) {
	st, err := quota.ParseAgyLoginStatus([]byte("Signed in as alice@example.com (Google OAuth).\n"))
	if err != nil {
		t.Fatalf("ParseAgyLoginStatus plaintext err: %v", err)
	}
	if st.AuthState != state.AuthLoggedIn {
		t.Fatalf("AuthState = %v, want logged_in", st.AuthState)
	}
	wantDigest := account.IdentityDigest(account.ProviderAgy, "alice@example.com")
	if st.IdentityDigest != wantDigest {
		t.Fatalf("IdentityDigest = %q, want %q", st.IdentityDigest, wantDigest)
	}
	if st.AuthMethod == nil || *st.AuthMethod != "Google OAuth" {
		t.Fatalf("AuthMethod = %v, want Google OAuth", st.AuthMethod)
	}
	if raw, _ := json.Marshal(st); strings.Contains(string(raw), "alice@example.com") {
		t.Fatalf("raw email leaked: %s", raw)
	}

	out, err := quota.ParseAgyLoginStatus([]byte("Error: not signed in; run 'agy login' to sign in\n"))
	if err != nil || out.AuthState != state.AuthLoggedOut {
		t.Fatalf("signed-out plaintext = (%+v, %v)", out, err)
	}

	if _, err := quota.ParseAgyLoginStatus([]byte("garbled status")); err == nil {
		t.Fatal("expected error on unrecognized plaintext")
	}

	models, err := quota.ParseAgyModels([]byte("Fetching available models...\ngemini-4-neon-high\tGemini Neon (High)\nclaude-sonnet-5-5-high\tClaude Sonnet 5.5 (High)\n"))
	if err != nil {
		t.Fatalf("ParseAgyModels TSV err: %v", err)
	}
	if len(models) != 2 || models[0].ID != "gemini-4-neon-high" || models[0].DisplayName != "Gemini Neon (High)" || models[1].ID != "claude-sonnet-5-5-high" {
		t.Fatalf("unexpected TSV models: %+v", models)
	}
}
