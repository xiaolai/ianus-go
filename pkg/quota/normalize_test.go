package quota_test

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
)

func fptr(v float64) *float64 { return &v }

func TestWindowNormalization(t *testing.T) {
	// Remaining fraction.
	w := quota.WindowFromRemainingFraction("5h", "5-hour", fptr(0.7), nil, nil, nil, quota.DefaultLowThresholdBP)
	if w.RemainingPct == nil || math.Abs(*w.RemainingPct-70) > 1e-9 || w.UsedPct == nil || math.Abs(*w.UsedPct-30) > 1e-9 {
		t.Fatalf("unexpected fraction conversion: %+v", w)
	}
	if w.Status != model.WindowAvailable {
		t.Fatalf("expected available, got %v", w.Status)
	}

	// Used percent.
	w = quota.WindowFromUsedPercent("7d", "Weekly", fptr(85), nil, nil, nil, quota.DefaultLowThresholdBP)
	if w.RemainingPct == nil || math.Abs(*w.RemainingPct-15) > 1e-9 || w.Status != model.WindowLow {
		t.Fatalf("expected 15%% low, got %+v", w)
	}

	// Invalid values never collapse to 0%.
	badFloats := []*float64{nil, fptr(-0.01), fptr(1.01), fptr(math.NaN()), fptr(math.Inf(1)), fptr(math.Inf(-1))}
	for i, bf := range badFloats {
		got := quota.WindowFromRemainingFraction("id", "lbl", bf, nil, nil, nil, quota.DefaultLowThresholdBP)
		if got.RemainingPct != nil || got.UsedPct != nil || got.Status != model.WindowUnknown {
			t.Fatalf("badFloats[%d] fraction collapsed: %+v", i, got)
		}
	}
	badPcts := []*float64{nil, fptr(-5), fptr(105), fptr(math.NaN()), fptr(math.Inf(1)), fptr(math.Inf(-1))}
	for i, bp := range badPcts {
		got := quota.WindowFromUsedPercent("id", "lbl", bp, nil, nil, nil, quota.DefaultLowThresholdBP)
		if got.RemainingPct != nil || got.UsedPct != nil || got.Status != model.WindowUnknown {
			t.Fatalf("badPcts[%d] used pct collapsed: %+v", i, got)
		}
	}

	// WindowFromPair tolerance 0.2.
	okPair := quota.WindowFromPair("5h", "5h", fptr(70.1), fptr(30.0), nil, nil, nil, quota.DefaultLowThresholdBP)
	if okPair.RemainingPct == nil || okPair.UsedPct == nil || okPair.Status != model.WindowAvailable {
		t.Fatalf("pair within 0.2 tolerance rejected: %+v", okPair)
	}
	edgeOK := quota.WindowFromPair("5h", "5h", fptr(70.2), fptr(30.0), nil, nil, nil, quota.DefaultLowThresholdBP)
	if edgeOK.RemainingPct == nil || edgeOK.UsedPct == nil {
		t.Fatalf("pair at 0.2 tolerance rejected: %+v", edgeOK)
	}
	badPair := quota.WindowFromPair("5h", "5h", fptr(70.3), fptr(30.0), nil, nil, nil, quota.DefaultLowThresholdBP)
	if badPair.RemainingPct != nil || badPair.UsedPct != nil || badPair.Status != model.WindowUnknown {
		t.Fatalf("divergent pair accepted: %+v", badPair)
	}
	justOver := quota.WindowFromPair("5h", "5h", fptr(70.21), fptr(30.0), nil, nil, nil, quota.DefaultLowThresholdBP)
	if justOver.RemainingPct != nil || justOver.UsedPct != nil || justOver.Status != model.WindowUnknown {
		t.Fatalf("0.21 divergent pair accepted: %+v", justOver)
	}
	badOne := quota.WindowFromPair("5h", "5h", fptr(-1), fptr(50), nil, nil, nil, quota.DefaultLowThresholdBP)
	if badOne.RemainingPct != nil || badOne.UsedPct != nil || badOne.Status != model.WindowUnknown {
		t.Fatalf("pair with invalid member accepted: %+v", badOne)
	}
	singleRem := quota.WindowFromPair("5h", "5h", fptr(0), nil, nil, nil, nil, quota.DefaultLowThresholdBP)
	if singleRem.RemainingPct == nil || *singleRem.RemainingPct != 0 || singleRem.UsedPct == nil || *singleRem.UsedPct != 100 || singleRem.Status != model.WindowExhausted {
		t.Fatalf("explicit 0 remaining should be exhausted: %+v", singleRem)
	}
}

func TestRemainingBPAndSelectSummaryWindow(t *testing.T) {
	if bp, ok := quota.RemainingBP(nil); ok || bp != model.UnknownBP {
		t.Fatalf("nil RemainingBP = (%d,%v)", bp, ok)
	}
	if bp, ok := quota.RemainingBP(fptr(math.NaN())); ok || bp != model.UnknownBP {
		t.Fatalf("NaN RemainingBP = (%d,%v)", bp, ok)
	}
	if bp, ok := quota.RemainingBP(fptr(-0.1)); ok || bp != model.UnknownBP {
		t.Fatalf("negative RemainingBP = (%d,%v)", bp, ok)
	}
	if bp, ok := quota.RemainingBP(fptr(100.1)); ok || bp != model.UnknownBP {
		t.Fatalf(">100 RemainingBP = (%d,%v)", bp, ok)
	}
	if bp, ok := quota.RemainingBP(fptr(19.996)); !ok || bp != 2000 {
		t.Fatalf("rounded RemainingBP = (%d,%v), want (2000,true)", bp, ok)
	}

	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	past := now.Add(-time.Minute)
	future := now.Add(time.Hour)
	windows := []quota.QuotaWindow{
		{ID: "expired", RemainingPct: fptr(0), ResetsAt: &past, Status: model.WindowExhausted},
		{ID: "unknown", RemainingPct: nil, ResetsAt: &future, Status: model.WindowUnknown},
		{ID: "5h", RemainingPct: fptr(45.5), ResetsAt: &future, Status: model.WindowAvailable},
		{ID: "7d", RemainingPct: fptr(12.25), ResetsAt: &future, Status: model.WindowLow},
	}
	bp, ok := quota.SelectSummaryWindow(windows, now)
	if !ok || bp != 1225 {
		t.Fatalf("SelectSummaryWindow = (%d,%v), want (1225,true)", bp, ok)
	}
	if bp, ok := quota.SelectSummaryWindow(windows[:2], now); ok || bp != model.UnknownBP {
		t.Fatalf("all expired/unknown must return unknown, got (%d,%v)", bp, ok)
	}
}

func TestParseResetTime(t *testing.T) {
	// RFC3339 with >6 fractional digits truncated cleanly.
	got := quota.ParseResetTime("2026-12-30T15:04:05.123456789Z")
	if got == nil || got.Year() != 2026 || got.Nanosecond() != 123456000 {
		t.Fatalf("RFC3339 >6 frac digits failed: %v", got)
	}
	// ISO-8601 offset.
	got = quota.ParseResetTime("2026-12-30T23:04:05+08:00")
	if got == nil || got.UTC().Hour() != 15 {
		t.Fatalf("ISO offset failed: %v", got)
	}
	// Unix sec vs ms threshold 1e11.
	sec := quota.ParseResetTime(json.Number("1798643045"))
	ms := quota.ParseResetTime(json.Number("1798643045000"))
	if sec == nil || ms == nil || !sec.Equal(*ms) {
		t.Fatalf("Unix sec/ms mismatch: sec=%v ms=%v", sec, ms)
	}
	// Epoch sentinels, <=0, bool, garbage rejected.
	rejects := []any{
		nil,
		"",
		"not-a-time",
		"1970-01-01T00:00:00Z",
		"1970-01-01T23:59:59Z",
		"1970-01-01",
		0,
		-100,
		json.Number("0"),
		json.Number("-5"),
		float64(0),
		math.NaN(),
		math.Inf(1),
		true,
		false,
	}
	for i, r := range rejects {
		if ts := quota.ParseResetTime(r); ts != nil {
			t.Fatalf("rejects[%d] (%T %v) unexpectedly parsed as %v", i, r, r, ts)
		}
	}
}

func TestStrictJSONAndSanitizeError(t *testing.T) {
	if quota.StrictFloat(json.RawMessage(`true`)) != nil ||
		quota.StrictFloat(json.RawMessage(`false`)) != nil ||
		quota.StrictFloat(json.RawMessage(`"50"`)) != nil ||
		quota.StrictFloat(json.RawMessage(`null`)) != nil ||
		quota.StrictFloat(json.RawMessage(`12 34`)) != nil ||
		quota.StrictFloat(json.RawMessage(`1e309`)) != nil ||
		quota.StrictFloat(json.RawMessage(`{}`)) != nil {
		t.Fatal("StrictFloat accepted non-number")
	}
	if v := quota.StrictFloat(json.RawMessage(`0`)); v == nil || *v != 0 {
		t.Fatalf("StrictFloat(0) = %v", v)
	}
	if quota.StrictBool(json.RawMessage(`0`)) != nil ||
		quota.StrictBool(json.RawMessage(`"true"`)) != nil ||
		quota.StrictBool(json.RawMessage(`null`)) != nil {
		t.Fatal("StrictBool accepted non-boolean")
	}
	if v := quota.StrictBool(json.RawMessage(`false`)); v == nil || *v {
		t.Fatalf("StrictBool(false) = %v", v)
	}
	if quota.FiniteFloatPtr(math.NaN()) != nil || quota.FiniteFloatPtr(math.Inf(-1)) != nil {
		t.Fatal("FiniteFloatPtr accepted non-finite")
	}

	raw := "Bearer sk-secret1234567890abcdef " + strings.Repeat("x", 400)
	sanitized := quota.SanitizeError(raw)
	if strings.Contains(sanitized, "sk-secret1234567890abcdef") {
		t.Fatalf("SanitizeError leaked token: %s", sanitized)
	}
	if len([]rune(sanitized)) > 256 {
		t.Fatalf("SanitizeError exceeded 256 runes: %d", len([]rune(sanitized)))
	}
}
