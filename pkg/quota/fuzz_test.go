package quota

import (
	"math"
	"testing"
)

func assertValidWindows(t *testing.T, wins []QuotaWindow) {
	t.Helper()
	for i, w := range wins {
		if w.ID == "" {
			t.Fatalf("window[%d] has empty ID", i)
		}
		if w.RemainingPct != nil {
			v := *w.RemainingPct
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 100 {
				t.Fatalf("window[%d] out-of-range RemainingPct = %v", i, v)
			}
		}
	}
}

func FuzzQuotaParsers(f *testing.F) {
	f.Add([]byte(`{"command":{"data":{"groups":[{"name":"Gemini","buckets":[{"id":"g-5h","remaining_pct":75,"reset_time":"2026-12-30T16:00:00Z"}]}]}}}`))
	f.Add([]byte(`{"loggedIn":true,"email":"u@example.com","authMethod":"oauth","plan":"max"}`))
	f.Add([]byte(`{"models":[{"id":"claude-sonnet","displayName":"Claude Sonnet","supportedEfforts":["low","high"]}]}`))
	f.Add([]byte(`{"rateLimits":{"primary":{"usedPercent":25,"windowDurationMins":300,"resetsAt":1798675200}}}`))
	f.Add([]byte(`{"account":{"type":"chatgpt","email":"a@b.com","planType":"plus"}}`))
	f.Add([]byte(`{"windows":[{"id":"5h","remaining_pct":50}],"payAsYouGo":{"remaining_cents":120}}`))
	f.Add([]byte(`{"five_hour":{"utilization":30,"resets_at":"2026-12-31T00:00:00Z"}}`))
	f.Add([]byte(`null`))
	f.Add([]byte(`[]`))
	f.Add([]byte(`{`))

	f.Fuzz(func(t *testing.T, raw []byte) {
		if wins, err := ParseAgyUsage(raw, DefaultLowThresholdBP); err == nil {
			assertValidWindows(t, wins)
		}
		_, _ = ParseAgyLoginStatus(raw)
		_, _ = ParseAgyModels(raw)

		_, _ = ParseCodexAccountRead(raw)
		if res, err := ParseCodexRateLimits(raw, DefaultLowThresholdBP); err == nil {
			assertValidWindows(t, res.Windows)
		}
		_, _ = ParseCodexModels(raw)

		if res, err := ParseGrokUsage(raw, DefaultLowThresholdBP); err == nil {
			assertValidWindows(t, res.Windows)
		}
		_, _ = ParseGrokWhoami(raw)

		_, _ = ParseClaudeAuthStatus(raw)
		if res, err := ParseClaudeOAuthUsage(raw, DefaultLowThresholdBP); err == nil {
			assertValidWindows(t, res.Windows)
		}
		_, _ = ParseClaudeOAuthProfile(raw, nil)
	})
}
