package quota

import (
	"encoding/json"
	"math"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
)

const (
	// DefaultTTL is the default freshness window for active/passive quota snapshots.
	DefaultTTL = 5 * time.Minute
	// DefaultLowThresholdBP marks remaining headroom <= 20.00% as WindowLow.
	DefaultLowThresholdBP = model.DefaultLowThresholdBP
	// MaxErrorRunes bounds sanitized error strings stored in Observations.
	MaxErrorRunes = 256

	pairTolerancePct   = 0.2 + 1e-9 // guard IEEE-754 noise at exact decimal 0.2 (e.g. 70.2 + 30.0)
	unixMillisBoundary = 1e11
)

// FiniteFloatPtr returns a pointer to v when finite, else nil.
func FiniteFloatPtr(v float64) *float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	cp := v
	return &cp
}

func validPct(p *float64) (float64, bool) {
	if p == nil || math.IsNaN(*p) || math.IsInf(*p, 0) || *p < 0 || *p > 100 {
		return 0, false
	}
	return *p, true
}

func unknownWindow(id, label string, windowSec *int64, resetsAt *time.Time, resetText *string) QuotaWindow {
	return QuotaWindow{
		ID:            id,
		Label:         label,
		WindowSeconds: windowSec,
		RemainingPct:  nil,
		UsedPct:       nil,
		Status:        WindowUnknown,
		ResetsAt:      resetsAt,
		ResetText:     resetText,
	}
}

func exhaustedWindow(id, label string, windowSec *int64, resetsAt *time.Time, resetText *string) QuotaWindow {
	rem := 0.0
	used := 100.0
	return QuotaWindow{
		ID:            id,
		Label:         label,
		WindowSeconds: windowSec,
		RemainingPct:  &rem,
		UsedPct:       &used,
		Status:        WindowExhausted,
		ResetsAt:      resetsAt,
		ResetText:     resetText,
	}
}

// WindowFromRemainingFraction converts a [0, 1] fraction into a normalized window.
// Invalid, nil, NaN, Inf, or out-of-range inputs produce WindowUnknown with nil percentages.
func WindowFromRemainingFraction(id, label string, frac *float64, windowSec *int64, resetsAt *time.Time, resetText *string, lowBP int64) QuotaWindow {
	if frac == nil || math.IsNaN(*frac) || math.IsInf(*frac, 0) || *frac < 0 || *frac > 1 {
		return unknownWindow(id, label, windowSec, resetsAt, resetText)
	}
	rem := *frac * 100
	used := 100 - rem
	return QuotaWindow{
		ID:            id,
		Label:         label,
		WindowSeconds: windowSec,
		RemainingPct:  &rem,
		UsedPct:       &used,
		Status:        ClassifyWindow(&rem, lowBP),
		ResetsAt:      resetsAt,
		ResetText:     resetText,
	}
}

// WindowFromUsedPercent converts a [0, 100] used percentage into a normalized window.
// Invalid, nil, NaN, Inf, or out-of-range inputs produce WindowUnknown with nil percentages.
func WindowFromUsedPercent(id, label string, used *float64, windowSec *int64, resetsAt *time.Time, resetText *string, lowBP int64) QuotaWindow {
	u, ok := validPct(used)
	if !ok {
		return unknownWindow(id, label, windowSec, resetsAt, resetText)
	}
	rem := 100 - u
	return QuotaWindow{
		ID:            id,
		Label:         label,
		WindowSeconds: windowSec,
		RemainingPct:  &rem,
		UsedPct:       &u,
		Status:        ClassifyWindow(&rem, lowBP),
		ResetsAt:      resetsAt,
		ResetText:     resetText,
	}
}

// WindowFromPair normalizes remaining and/or used percentages in [0, 100].
// When both are present, both must be finite in [0, 100] and |(r+u)-100| <= 0.2.
func WindowFromPair(id, label string, remPct, usedPct *float64, windowSec *int64, resetsAt *time.Time, resetText *string, lowBP int64) QuotaWindow {
	if remPct == nil && usedPct == nil {
		return unknownWindow(id, label, windowSec, resetsAt, resetText)
	}
	if remPct != nil && usedPct != nil {
		r, okR := validPct(remPct)
		u, okU := validPct(usedPct)
		if !okR || !okU || math.Abs((r+u)-100) > pairTolerancePct {
			return unknownWindow(id, label, windowSec, resetsAt, resetText)
		}
		return QuotaWindow{
			ID:            id,
			Label:         label,
			WindowSeconds: windowSec,
			RemainingPct:  &r,
			UsedPct:       &u,
			Status:        ClassifyWindow(&r, lowBP),
			ResetsAt:      resetsAt,
			ResetText:     resetText,
		}
	}
	if remPct != nil {
		r, ok := validPct(remPct)
		if !ok {
			return unknownWindow(id, label, windowSec, resetsAt, resetText)
		}
		u := 100 - r
		return QuotaWindow{
			ID:            id,
			Label:         label,
			WindowSeconds: windowSec,
			RemainingPct:  &r,
			UsedPct:       &u,
			Status:        ClassifyWindow(&r, lowBP),
			ResetsAt:      resetsAt,
			ResetText:     resetText,
		}
	}
	return WindowFromUsedPercent(id, label, usedPct, windowSec, resetsAt, resetText, lowBP)
}

// RemainingBP converts a [0, 100] remaining percentage into integer basis points [0, 10000].
func RemainingBP(remPct *float64) (int64, bool) {
	r, ok := validPct(remPct)
	if !ok {
		return model.UnknownBP, false
	}
	bp := int64(math.Round(r * 100))
	if bp < model.MinBP {
		bp = model.MinBP
	}
	if bp > model.MaxBP {
		bp = model.MaxBP
	}
	return bp, true
}

// ClassifyWindow classifies a remaining percentage using lowBP in [0, 10000].
func ClassifyWindow(remPct *float64, lowBP int64) WindowStatus {
	if lowBP < model.MinBP || lowBP > model.MaxBP {
		return WindowUnknown
	}
	bp, ok := RemainingBP(remPct)
	if !ok {
		return WindowUnknown
	}
	if bp == model.MinBP {
		return WindowExhausted
	}
	if bp <= lowBP {
		return WindowLow
	}
	return WindowAvailable
}

// SelectSummaryWindow returns the minimum known RemainingBP across non-expired windows.
// Pass a zero now to skip expiration filtering.
func SelectSummaryWindow(windows []QuotaWindow, now time.Time) (int64, bool) {
	has := false
	minBP := int64(model.MaxBP)
	for _, w := range windows {
		if !now.IsZero() && w.ResetsAt != nil && !w.ResetsAt.After(now) {
			continue
		}
		bp, ok := RemainingBP(w.RemainingPct)
		if !ok {
			continue
		}
		if !has || bp < minBP {
			has = true
			minBP = bp
		}
	}
	if !has {
		return model.UnknownBP, false
	}
	return minBP, true
}

// ParseResetTime parses RFC3339/ISO-8601 strings (truncating fractional seconds >6 digits)
// and numeric Unix timestamps (>= 1e11 treated as ms, < 1e11 as sec). Rejects bools,
// non-finite numbers, <= 0 values, and 1970-01-01* epoch sentinels.
func ParseResetTime(raw any) *time.Time {
	switch v := raw.(type) {
	case nil, bool:
		return nil
	case string:
		return parseResetTimeString(v)
	case json.Number:
		f, err := v.Float64()
		if err != nil {
			return nil
		}
		return parseResetUnix(f)
	case float64:
		return parseResetUnix(v)
	case int:
		return parseResetUnix(float64(v))
	case int64:
		return parseResetUnix(float64(v))
	case uint64:
		return parseResetUnix(float64(v))
	default:
		return nil
	}
}

func parseResetTimeString(s string) *time.Time {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || strings.HasPrefix(trimmed, "1970-01-01") {
		return nil
	}
	normalized := truncateFractionalSeconds(trimmed, 6)
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05-0700",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05Z07:00",
	}
	for _, layout := range layouts {
		if ts, err := time.Parse(layout, normalized); err == nil {
			return acceptResetTime(ts.UTC())
		}
	}
	return nil
}

func truncateFractionalSeconds(s string, maxDigits int) string {
	dot := strings.IndexByte(s, '.')
	if dot < 0 {
		return s
	}
	end := dot + 1
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	if end-dot-1 <= maxDigits {
		return s
	}
	return s[:dot+1+maxDigits] + s[end:]
}

func parseResetUnix(f float64) *time.Time {
	if math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 {
		return nil
	}
	var ts time.Time
	if f >= unixMillisBoundary {
		ms := int64(math.Round(f))
		ts = time.UnixMilli(ms).UTC()
	} else {
		sec, frac := math.Modf(f)
		ts = time.Unix(int64(sec), int64(math.Round(frac*1e9))).UTC()
	}
	return acceptResetTime(ts)
}

func acceptResetTime(ts time.Time) *time.Time {
	if ts.Unix() <= 0 {
		return nil
	}
	if ts.Year() == 1970 && ts.Month() == time.January && ts.Day() == 1 {
		return nil
	}
	return &ts
}

// SanitizeError redacts secrets and truncates diagnostic text to <= 256 runes.
func SanitizeError(s string) string {
	return activity.SafeDiagnostic(s, MaxErrorRunes)
}
