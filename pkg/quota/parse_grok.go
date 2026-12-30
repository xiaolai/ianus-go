package quota

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/xiaolai/ianus-go/pkg/account"
)

// GrokPayAsYouGo carries non-secret pay-as-you-go billing metadata.
type GrokPayAsYouGo struct {
	Mode      string `json:"mode,omitempty"`
	UsedCents *int64 `json:"used_cents,omitempty"`
}

// GrokUsageResult holds normalized output of `grok --no-auto-update usage --json`.
type GrokUsageResult struct {
	Status         string          `json:"status,omitempty"`
	PlanType       *string         `json:"plan_type,omitempty"`
	Windows        []QuotaWindow   `json:"windows"`
	PayAsYouGo     *GrokPayAsYouGo `json:"pay_as_you_go,omitempty"`
	PartialFailure *string         `json:"partial_failure,omitempty"`
}

// ParseGrokUsage parses Grok usage JSON accepting both camelCase (grok 2.0+)
// and snake_case field names. Invalid/missing percentages remain WindowUnknown.
func ParseGrokUsage(raw []byte, lowThresholdBP int64) (GrokUsageResult, error) {
	var payload struct {
		Status         json.RawMessage `json:"status"`
		Plan           json.RawMessage `json:"plan"`
		Period         json.RawMessage `json:"period"`
		UsedPercent    json.RawMessage `json:"usedPercent"`
		UsedPercentSn  json.RawMessage `json:"used_percent"`
		ResetsAt       json.RawMessage `json:"resetsAt"`
		ResetsAtSn     json.RawMessage `json:"resets_at"`
		ResetText      json.RawMessage `json:"resetText"`
		ResetTextSn    json.RawMessage `json:"reset_text"`
		PayAsYouGo     json.RawMessage `json:"payAsYouGo"`
		PayAsYouGoSn   json.RawMessage `json:"pay_as_you_go"`
		PartialFailure json.RawMessage `json:"partialFailure"`
		PartialFailSn  json.RawMessage `json:"partial_failure"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return GrokUsageResult{}, fmt.Errorf("quota: decode grok usage: %w", err)
	}

	res := GrokUsageResult{
		PlanType: normalizePlan(StrictString(payload.Plan)),
	}
	if st := StrictString(payload.Status); st != nil {
		res.Status = *st
	}

	period := "weekly"
	if p := StrictString(payload.Period); p != nil {
		period = *p
	}
	resetsAt := ParseResetTimeJSON(payload.ResetsAt)
	if resetsAt == nil {
		resetsAt = ParseResetTimeJSON(payload.ResetsAtSn)
	}
	resetText := firstNonNilString(payload.ResetText, payload.ResetTextSn)

	var usedPct *float64
	if len(bytes.TrimSpace(payload.UsedPercent)) > 0 {
		usedPct = StrictFloat(payload.UsedPercent)
	} else if len(bytes.TrimSpace(payload.UsedPercentSn)) > 0 {
		usedPct = StrictFloat(payload.UsedPercentSn)
	}

	w := WindowFromUsedPercent(period, period, usedPct, nil, resetsAt, resetText, lowThresholdBP)
	res.Windows = []QuotaWindow{w}

	if pay := parseGrokPayAsYouGo(payload.PayAsYouGo); pay != nil {
		res.PayAsYouGo = pay
	} else if pay := parseGrokPayAsYouGo(payload.PayAsYouGoSn); pay != nil {
		res.PayAsYouGo = pay
	}

	// Ignore partialFailure when a valid percentage exists; surface sanitized summary otherwise.
	if w.RemainingPct == nil {
		if pf := sanitizePartialFailure(payload.PartialFailure); pf != nil {
			res.PartialFailure = pf
		} else if pf := sanitizePartialFailure(payload.PartialFailSn); pf != nil {
			res.PartialFailure = pf
		}
	}
	return res, nil
}

func parseGrokPayAsYouGo(raw json.RawMessage) *GrokPayAsYouGo {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	var p struct {
		Mode        json.RawMessage `json:"mode"`
		UsedCents   json.RawMessage `json:"usedCents"`
		UsedCentsSn json.RawMessage `json:"used_cents"`
	}
	if err := json.Unmarshal(trimmed, &p); err != nil {
		return nil
	}
	out := &GrokPayAsYouGo{
		UsedCents: firstNonNilInt64(p.UsedCents, p.UsedCentsSn),
	}
	if m := StrictString(p.Mode); m != nil {
		out.Mode = *m
	}
	if out.Mode == "" && out.UsedCents == nil {
		return nil
	}
	return out
}

func sanitizePartialFailure(raw json.RawMessage) *string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("false")) {
		return nil
	}
	if trimmed[0] == '"' {
		s := StrictString(trimmed)
		if s == nil {
			return nil
		}
		sanitized := SanitizeError(*s)
		if sanitized == "" {
			return nil
		}
		return &sanitized
	}
	// Never serialize raw JSON objects/arrays into Observation.Error.
	summary := "grok usage partial failure"
	return &summary
}

// ParseGrokWhoami parses `grok --no-auto-update whoami --format json`.
// Prefers userId over email for account.IdentityDigest and discards all raw PII.
func ParseGrokWhoami(raw []byte) (*AccountStatusSnapshot, error) {
	var payload struct {
		IsAuthenticated json.RawMessage `json:"isAuthenticated"`
		IsAuthSnake     json.RawMessage `json:"is_authenticated"`
		HasAccessToken  json.RawMessage `json:"hasAccessToken"`
		HasAccessSnake  json.RawMessage `json:"has_access_token"`
		HasRefreshToken json.RawMessage `json:"hasRefreshToken"`
		HasRefreshSnake json.RawMessage `json:"has_refresh_token"`
		UserInfo        struct {
			UserID      json.RawMessage `json:"userId"`
			UserIDSnake json.RawMessage `json:"user_id"`
			Email       json.RawMessage `json:"email"`
		} `json:"userInfo"`
		UserInfoSnake struct {
			UserID      json.RawMessage `json:"userId"`
			UserIDSnake json.RawMessage `json:"user_id"`
			Email       json.RawMessage `json:"email"`
		} `json:"user_info"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("quota: decode grok whoami: %w", err)
	}
	status := &AccountStatusSnapshot{
		AuthState: authStateFromBool(firstNonNilBool(payload.IsAuthenticated, payload.IsAuthSnake)),
	}
	if subj := firstNonNilString(
		payload.UserInfo.UserID,
		payload.UserInfo.UserIDSnake,
		payload.UserInfoSnake.UserID,
		payload.UserInfoSnake.UserIDSnake,
		payload.UserInfo.Email,
		payload.UserInfoSnake.Email,
	); subj != nil {
		status.IdentityDigest = account.IdentityDigest(account.ProviderGrok, *subj)
	}
	hasAccess := firstNonNilBool(payload.HasAccessToken, payload.HasAccessSnake)
	hasRefresh := firstNonNilBool(payload.HasRefreshToken, payload.HasRefreshSnake)
	if hasAccess != nil || hasRefresh != nil {
		status.Entitlements = map[string]*bool{
			"has_access_token":  hasAccess,
			"has_refresh_token": hasRefresh,
		}
	}
	return status, nil
}
