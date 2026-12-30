package quota

import (
	"bufio"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestProberTimeoutsAndHelpers(t *testing.T) {
	for _, prov := range []account.Provider{
		account.ProviderCodex,
		account.ProviderAgy,
		account.ProviderGrok,
		account.ProviderClaude,
		account.ProviderGemini,
		account.Provider("other"),
	} {
		if d := DefaultTimeout(prov); d <= 0 {
			t.Fatalf("DefaultTimeout(%s) = %v", prov, d)
		}
	}
}

func TestClaudeOAuthUsageFableAndPlanTiers(t *testing.T) {
	raw := []byte(`{
		"five_hour":{"utilization":20,"resets_at":"2026-12-30T15:00:00Z"},
		"seven_day":{"utilization":40},
		"limits":[
			{"kind":"weekly_scoped","percent":10,"is_active":false,"scope":{"model":{"display_name":"Other"}}},
			{"kind":"weekly_scoped","percent":25,"is_active":false,"scope":{"model":{"display_name":"Fable"}}},
			{"kind":"weekly_scoped","percent":60,"is_active":true,"resets_at":"2026-12-31T00:00:00Z","scope":{"model":{"display_name":"Fable 5"}}}
		],
		"extra_usage":{"is_enabled":true,"monthly_limit":5000,"used_credits":125,"utilization":2.5,"currency":"USD","disabled_reason":"none","user_disabled":false,"spend_limit_reached":false}
	}`)
	res, err := ParseClaudeOAuthUsage(raw, DefaultLowThresholdBP)
	if err != nil {
		t.Fatalf("ParseClaudeOAuthUsage: %v", err)
	}
	if len(res.Windows) != 3 {
		t.Fatalf("windows = %+v, want 3 (including active fable)", res.Windows)
	}
	if res.Windows[2].ID != "7d:fable" || res.Windows[2].UsedPct == nil || *res.Windows[2].UsedPct != 60 {
		t.Fatalf("fable window = %+v", res.Windows[2])
	}
	if res.ExtraUsage == nil || res.ExtraUsage.Currency == nil || *res.ExtraUsage.Currency != "USD" {
		t.Fatalf("extra usage = %+v", res.ExtraUsage)
	}

	// Profile plan tier resolution + OrgType change clears stale RateLimitTier.
	prevTier := "old_tier"
	prevOrg := "old_org"
	prev := &AccountStatusSnapshot{
		AuthState:     state.AuthLoggedIn,
		OrgType:       &prevOrg,
		RateLimitTier: &prevTier,
		Entitlements:  map[string]*bool{},
	}
	cases := []struct {
		name     string
		payload  string
		wantPlan string
	}{
		{
			name:     "team",
			payload:  `{"account":{"email":"t@example.com"},"organization":{"organization_type":"claude_team","subscription_status":"active"}}`,
			wantPlan: "plan_team",
		},
		{
			name:     "max20",
			payload:  `{"account":{"uuid":"u1"},"organization":{"org_type":"org_a","rateLimitTier":"default_claude_max_20x"}}`,
			wantPlan: "plan_max20",
		},
		{
			name:     "max5",
			payload:  `{"account":{},"organization":{"organization_type":"org_a","rate_limit_tier":"default_claude_max_5x"}}`,
			wantPlan: "plan_max5",
		},
		{
			name:     "max",
			payload:  `{"account":{"has_claude_max":true}}`,
			wantPlan: "plan_max",
		},
		{
			name:     "pro",
			payload:  `{"account":{"has_claude_pro":true}}`,
			wantPlan: "plan_pro",
		},
		{
			name:     "free",
			payload:  `{"account":{"has_claude_max":false,"has_claude_pro":false}}`,
			wantPlan: "plan_free",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseClaudeOAuthProfile([]byte(tc.payload), prev)
			if err != nil {
				t.Fatalf("ParseClaudeOAuthProfile(%s): %v", tc.name, err)
			}
			if got.PlanType == nil || *got.PlanType != tc.wantPlan {
				t.Fatalf("PlanType = %v, want %s", got.PlanType, tc.wantPlan)
			}
			if tc.name == "team" && got.RateLimitTier != nil {
				t.Fatalf("OrgType change should clear stale RateLimitTier, got %q", *got.RateLimitTier)
			}
		})
	}
}

type covStubPlugin struct {
	fn func(context.Context, ProbeRequest) (Observation, error)
}

func (s covStubPlugin) Name() string { return "cov-stub" }
func (s covStubPlugin) Probe(ctx context.Context, req ProbeRequest) (Observation, error) {
	return s.fn(ctx, req)
}

func TestProberPluginsAndPanics(t *testing.T) {
	p := NewProber(nil)
	p.RegisterPlugin("custom", covStubPlugin{fn: func(_ context.Context, req ProbeRequest) (Observation, error) {
		return Observation{
			AccountID:    req.Account.AccountID,
			Provider:     req.Account.Provider,
			Availability: AvailabilityError,
		}, errors.New("plugin boom")
	}})
	if _, ok := p.Plugin("custom"); !ok {
		t.Fatal("expected custom plugin registered")
	}

	obs := p.Probe(context.Background(), ProbeRequest{
		Account:   account.Account{AccountID: "a1", Provider: "custom"},
		UsePlugin: true,
	})
	if obs.Availability != AvailabilityError || obs.Error == "" {
		t.Fatalf("custom plugin obs = %+v", obs)
	}

	p.RegisterPlugin("custom", nil)
	if _, ok := p.Plugin("custom"); ok {
		t.Fatal("expected custom plugin cleared")
	}
	obs = p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "a1", Provider: "custom"},
	})
	if obs.Availability != AvailabilityUnsupported {
		t.Fatalf("unsupported obs = %+v", obs)
	}

	// Panic recovery inside Probe.
	p.WarmCodexProbe = func(context.Context, string) (CodexWarmPayload, bool, error) {
		panic("unexpected panic")
	}
	obs = p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "c1", Provider: account.ProviderCodex},
	})
	if obs.Availability != AvailabilityError || !strings.Contains(obs.Error, "probe panic") {
		t.Fatalf("panic recovery obs = %+v", obs)
	}

	// Test codexRPCWrapErr and readBoundedLine helpers.
	sb := &limitedBuffer{limit: 128}
	_, _ = sb.Write([]byte("stderr detail"))
	if err := codexRPCWrapErr("init", context.DeadlineExceeded, sb); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline err = %v", err)
	}
	if err := codexRPCWrapErr("init", errors.New("rpc fail"), sb); !strings.Contains(err.Error(), "stderr detail") {
		t.Fatalf("wrapped err = %v", err)
	}
	if _, err := readBoundedLine(bufio.NewReader(strings.NewReader("toolongline\n")), 5); err == nil {
		t.Fatal("expected oversized line error")
	}
	if line, err := readBoundedLine(bufio.NewReader(strings.NewReader("eof-without-nl")), 64); err != nil || string(line) != "eof-without-nl" {
		t.Fatalf("eof line = (%q, %v)", line, err)
	}
}

func TestAgyAndCodexParserBranches(t *testing.T) {
	// ParseAgyUsage group slug variations (3p, claude, gpt, custom).
	agyRaw := []byte(`{"command":{"data":{"groups":[
		{"name":"Claude / Anthropic","buckets":[{"id":"c1","remaining_pct":80}]},
		{"name":"GPT OSS","buckets":[{"id":"g1","remaining_pct":90}]},
		{"name":"3P Models","buckets":[{"id":"t1","remaining_pct":70}]},
		{"name":"Custom! @ Tier","buckets":[{"id":"x1","remaining_pct":60}]}
	]}}}`)
	wins, err := ParseAgyUsage(agyRaw, DefaultLowThresholdBP)
	if err != nil || len(wins) != 4 {
		t.Fatalf("ParseAgyUsage = (%+v, %v)", wins, err)
	}

	// ParseAgyModels object variants.
	models, err := ParseAgyModels([]byte(`{"data":[{"id":"m1","label":"M1","reasoning_efforts":["low","high"],"recommended":true}]}`))
	if err != nil || len(models) != 1 || models[0].ID != "m1" {
		t.Fatalf("ParseAgyModels data = (%+v, %v)", models, err)
	}

	// ParseCodexRateLimits with credits and reset time edge cases.
	rlRaw := []byte(`{
		"ordinaryUsageAllowed":true,
		"rateLimits":{"limitId":"codex","primary":{"usedPercent":15,"windowDurationMins":300,"resetsAt":1798675200},"credits":{"hasCredits":true,"unlimited":false,"balance":"14.5"}}
	}`)
	rl, err := ParseCodexRateLimits(rlRaw, DefaultLowThresholdBP)
	if err != nil || len(rl.Windows) != 1 || rl.Balance == nil || rl.Balance.Credits == nil || *rl.Balance.Credits != 14.5 {
		t.Fatalf("ParseCodexRateLimits = (%+v, %v)", rl, err)
	}

	// Reset time normalization edge cases.
	if ts := ParseResetTime(0); ts != nil {
		t.Fatalf("zero reset time = %v, want nil", ts)
	}
	if ts := ParseResetTime(1798675200); ts == nil || !ts.Equal(time.Unix(1798675200, 0).UTC()) {
		t.Fatalf("unix reset time = %v", ts)
	}
}
