package quota

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

// ClaudeExtraUsage carries Claude OAuth extra_usage minor-unit (cent) fields.
// All booleans preserve null vs false via *bool.
type ClaudeExtraUsage struct {
	IsEnabled         *bool    `json:"is_enabled,omitempty"`
	MonthlyLimitCents *float64 `json:"monthly_limit_cents,omitempty"`
	UsedCreditsCents  *float64 `json:"used_credits_cents,omitempty"`
	Utilization       *float64 `json:"utilization,omitempty"`
	Currency          *string  `json:"currency,omitempty"`
	DisabledReason    *string  `json:"disabled_reason,omitempty"`
	UserDisabled      *bool    `json:"user_disabled,omitempty"`
	SpendLimitReached *bool    `json:"spend_limit_reached,omitempty"`
}

// ClaudeDollarWindow carries Claude OAuth generic dollar-denominated windows
// in whole dollars (distinct from extra_usage cents).
type ClaudeDollarWindow struct {
	Key              string     `json:"key"`
	LimitDollars     *float64   `json:"limit_dollars,omitempty"`
	UsedDollars      *float64   `json:"used_dollars,omitempty"`
	RemainingDollars *float64   `json:"remaining_dollars,omitempty"`
	Utilization      *float64   `json:"utilization,omitempty"`
	ResetsAt         *time.Time `json:"resets_at,omitempty"`
}

// ClaudeOAuthUsageResult holds normalized output from the opt-in Tier 4 Claude
// OAuth usage endpoint parser.
type ClaudeOAuthUsageResult struct {
	Windows       []QuotaWindow        `json:"windows"`
	ExtraUsage    *ClaudeExtraUsage    `json:"extra_usage,omitempty"`
	DollarWindows []ClaudeDollarWindow `json:"dollar_windows,omitempty"`
}

// ParseClaudeAuthStatus decodes `claude auth status --json` (call even on rc=1).
// Never defaults PlanType to "free" and never retains local directory paths or raw email.
func ParseClaudeAuthStatus(raw []byte) (*AccountStatusSnapshot, error) {
	var p struct {
		LoggedIn       json.RawMessage `json:"loggedIn"`
		AuthMethod     json.RawMessage `json:"authMethod"`
		APIProvider    json.RawMessage `json:"apiProvider"`
		LoginExpiresAt json.RawMessage `json:"loginExpiresAt"`
		OrgType        json.RawMessage `json:"orgType"`
		OrgTypeSn      json.RawMessage `json:"org_type"`
		RateLimitTier  json.RawMessage `json:"rateLimitTier"`
		RateLimitSn    json.RawMessage `json:"rate_limit_tier"`
		PlanType       json.RawMessage `json:"planType"`
		PlanTypeSn     json.RawMessage `json:"plan_type"`
		Email          json.RawMessage `json:"email"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("quota: decode claude auth status: %w", err)
	}
	status := &AccountStatusSnapshot{
		AuthState:      authStateFromBool(StrictBool(p.LoggedIn)),
		PlanType:       normalizePlan(firstNonNilString(p.PlanType, p.PlanTypeSn)),
		AuthMethod:     StrictString(p.AuthMethod),
		APIProvider:    StrictString(p.APIProvider),
		OrgType:        firstNonNilString(p.OrgType, p.OrgTypeSn),
		RateLimitTier:  firstNonNilString(p.RateLimitTier, p.RateLimitSn),
		LoginExpiresAt: ParseResetTimeJSON(p.LoginExpiresAt),
	}
	if email := StrictString(p.Email); email != nil {
		status.IdentityDigest = account.IdentityDigest(account.ProviderClaude, *email)
	}
	return status, nil
}

type claudeWindowKeySpec struct {
	rawKey  string
	id      string
	label   string
	seconds int64
}

var claudeWindowSpecs = []claudeWindowKeySpec{
	{rawKey: "five_hour", id: "5h", label: "5-hour", seconds: 5 * 3600},
	{rawKey: "seven_day", id: "7d", label: "7-day", seconds: 7 * 86400},
	{rawKey: "seven_day_oauth_apps", id: "7d:oauth_apps", label: "7-day OAuth apps", seconds: 7 * 86400},
	{rawKey: "seven_day_opus", id: "7d:opus", label: "7-day Opus", seconds: 7 * 86400},
	{rawKey: "seven_day_sonnet", id: "7d:sonnet", label: "7-day Sonnet", seconds: 7 * 86400},
	{rawKey: "seven_day_cowork", id: "7d:cowork", label: "7-day Cowork", seconds: 7 * 86400},
	{rawKey: "iguana_necktie", id: "7d:fable", label: "7-day Fable", seconds: 7 * 86400},
}

var claudeReservedUsageKeys = map[string]struct{}{
	"five_hour":            {},
	"seven_day":            {},
	"seven_day_oauth_apps": {},
	"seven_day_opus":       {},
	"seven_day_sonnet":     {},
	"seven_day_cowork":     {},
	"iguana_necktie":       {},
	"extra_usage":          {},
	"limits":               {},
}

// ParseClaudeOAuthUsage parses an opt-in Claude OAuth usage JSON payload.
// extra_usage values remain in minor units (cents); dollarWindows remain in whole dollars.
func ParseClaudeOAuthUsage(raw []byte, lowThresholdBP int64) (ClaudeOAuthUsageResult, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return ClaudeOAuthUsageResult{}, fmt.Errorf("quota: decode claude oauth usage: %w", err)
	}
	res := ClaudeOAuthUsageResult{Windows: []QuotaWindow{}}
	fableWin, hasFable := parseClaudeFableLimit(top["limits"], lowThresholdBP)

	for _, spec := range claudeWindowSpecs {
		wRaw := bytes.TrimSpace(top[spec.rawKey])
		if len(wRaw) == 0 || bytes.Equal(wRaw, []byte("null")) || wRaw[0] != '{' {
			continue
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(wRaw, &obj); err != nil {
			continue
		}
		if _, ok := obj["utilization"]; !ok {
			continue
		}
		isDollar := StrictFloat(obj["limit_dollars"]) != nil ||
			StrictFloat(obj["used_dollars"]) != nil ||
			StrictFloat(obj["remaining_dollars"]) != nil
		if spec.rawKey == "iguana_necktie" && hasFable && !isDollar {
			continue
		}
		sec := spec.seconds
		id := spec.id
		label := spec.label
		winSec := &sec
		if spec.rawKey == "iguana_necktie" && isDollar {
			id = "cloud-session-credits"
			label = "Cloud session credits"
			winSec = nil
		}
		res.Windows = append(res.Windows, WindowFromUsedPercent(
			id, label, StrictFloat(obj["utilization"]), winSec, ParseResetTimeJSON(obj["resets_at"]), nil, lowThresholdBP,
		))
	}
	if hasFable {
		res.Windows = append(res.Windows, fableWin)
	}
	if extraRaw, ok := top["extra_usage"]; ok {
		res.ExtraUsage = parseClaudeExtraUsage(extraRaw)
	}
	res.DollarWindows = parseClaudeDollarWindows(top)
	return res, nil
}

func parseClaudeFableLimit(raw json.RawMessage, lowBP int64) (QuotaWindow, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return QuotaWindow{}, false
	}
	var items []struct {
		Kind     json.RawMessage `json:"kind"`
		Percent  json.RawMessage `json:"percent"`
		IsActive json.RawMessage `json:"is_active"`
		ResetsAt json.RawMessage `json:"resets_at"`
		Scope    struct {
			Model struct {
				DisplayName json.RawMessage `json:"display_name"`
			} `json:"model"`
		} `json:"scope"`
	}
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return QuotaWindow{}, false
	}
	picked := -1
	for i, it := range items {
		kind := StrictString(it.Kind)
		name := StrictString(it.Scope.Model.DisplayName)
		if kind == nil || !strings.EqualFold(*kind, "weekly_scoped") || name == nil {
			continue
		}
		lowName := strings.ToLower(*name)
		if lowName != "fable" && lowName != "fable 5" {
			continue
		}
		if StrictFloat(it.Percent) == nil {
			continue
		}
		if active := StrictBool(it.IsActive); active != nil && *active {
			picked = i
			break
		}
		if picked < 0 {
			picked = i
		}
	}
	if picked < 0 {
		return QuotaWindow{}, false
	}
	it := items[picked]
	sec := int64(7 * 86400)
	return WindowFromUsedPercent("7d:fable", "7-day Fable", StrictFloat(it.Percent), &sec, ParseResetTimeJSON(it.ResetsAt), nil, lowBP), true
}

func parseClaudeExtraUsage(raw json.RawMessage) *ClaudeExtraUsage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || trimmed[0] != '{' {
		return nil
	}
	var obj struct {
		IsEnabled         json.RawMessage `json:"is_enabled"`
		MonthlyLimit      json.RawMessage `json:"monthly_limit"`
		UsedCredits       json.RawMessage `json:"used_credits"`
		Utilization       json.RawMessage `json:"utilization"`
		Currency          json.RawMessage `json:"currency"`
		DisabledReason    json.RawMessage `json:"disabled_reason"`
		UserDisabled      json.RawMessage `json:"user_disabled"`
		SpendLimitReached json.RawMessage `json:"spend_limit_reached"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return nil
	}
	return &ClaudeExtraUsage{
		IsEnabled:         StrictBool(obj.IsEnabled),
		MonthlyLimitCents: StrictFloat(obj.MonthlyLimit),
		UsedCreditsCents:  StrictFloat(obj.UsedCredits),
		Utilization:       StrictFloat(obj.Utilization),
		Currency:          StrictString(obj.Currency),
		DisabledReason:    StrictString(obj.DisabledReason),
		UserDisabled:      StrictBool(obj.UserDisabled),
		SpendLimitReached: StrictBool(obj.SpendLimitReached),
	}
}

func parseClaudeDollarWindows(top map[string]json.RawMessage) []ClaudeDollarWindow {
	reqFields := []string{"limit_dollars", "used_dollars", "remaining_dollars", "utilization", "resets_at"}
	keys := make([]string, 0)
	for k := range top {
		if _, reserved := claudeReservedUsageKeys[k]; !reserved {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var out []ClaudeDollarWindow
	for _, k := range keys {
		trimmed := bytes.TrimSpace(top[k])
		if len(trimmed) == 0 || trimmed[0] != '{' {
			continue
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			continue
		}
		hasAll := true
		for _, f := range reqFields {
			if _, ok := obj[f]; !ok {
				hasAll = false
				break
			}
		}
		if !hasAll {
			continue
		}
		out = append(out, ClaudeDollarWindow{
			Key:              k,
			LimitDollars:     StrictFloat(obj["limit_dollars"]),
			UsedDollars:      StrictFloat(obj["used_dollars"]),
			RemainingDollars: StrictFloat(obj["remaining_dollars"]),
			Utilization:      StrictFloat(obj["utilization"]),
			ResetsAt:         ParseResetTimeJSON(obj["resets_at"]),
		})
	}
	return out
}

// ParseClaudeOAuthProfile merges an authoritative Claude OAuth profile response
// onto prev (if non-nil). Changing OrgType clears any stale RateLimitTier.
// Raw email/uuid are hashed with account.IdentityDigest and discarded.
func ParseClaudeOAuthProfile(raw []byte, prev *AccountStatusSnapshot) (*AccountStatusSnapshot, error) {
	var p struct {
		Account struct {
			Email        json.RawMessage `json:"email"`
			UUID         json.RawMessage `json:"uuid"`
			HasClaudeMax json.RawMessage `json:"has_claude_max"`
			HasClaudePro json.RawMessage `json:"has_claude_pro"`
		} `json:"account"`
		Organization struct {
			OrganizationType   json.RawMessage `json:"organization_type"`
			OrgType            json.RawMessage `json:"org_type"`
			SubscriptionStatus json.RawMessage `json:"subscription_status"`
			RateLimitTier      json.RawMessage `json:"rate_limit_tier"`
			RateLimitTierCamel json.RawMessage `json:"rateLimitTier"`
		} `json:"organization"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("quota: decode claude oauth profile: %w", err)
	}

	out := cloneAccountStatus(prev)
	if subj := firstNonNilString(p.Account.Email, p.Account.UUID); subj != nil {
		out.IdentityDigest = account.IdentityDigest(account.ProviderClaude, *subj)
	}

	nextOrg := firstNonNilString(p.Organization.OrganizationType, p.Organization.OrgType)
	nextTier := firstNonNilString(p.Organization.RateLimitTier, p.Organization.RateLimitTierCamel)
	if nextOrg != nil {
		if out.OrgType == nil || !strings.EqualFold(*out.OrgType, *nextOrg) {
			out.RateLimitTier = nil
		}
		out.OrgType = nextOrg
	}
	if nextTier != nil {
		out.RateLimitTier = nextTier
	}

	if plan := resolveClaudePlanType(out.OrgType, StrictString(p.Organization.SubscriptionStatus), out.RateLimitTier, StrictBool(p.Account.HasClaudeMax), StrictBool(p.Account.HasClaudePro)); plan != nil {
		out.PlanType = plan
	}
	return out, nil
}

func cloneAccountStatus(prev *AccountStatusSnapshot) *AccountStatusSnapshot {
	if prev == nil {
		return &AccountStatusSnapshot{AuthState: state.AuthUnknown}
	}
	cp := *prev
	if prev.Entitlements != nil {
		cp.Entitlements = make(map[string]*bool, len(prev.Entitlements))
		for k, v := range prev.Entitlements {
			cp.Entitlements[k] = v
		}
	}
	return &cp
}

func resolveClaudePlanType(orgType, subStatus, tier *string, hasMax, hasPro *bool) *string {
	if orgType != nil && subStatus != nil &&
		strings.EqualFold(*orgType, "claude_team") &&
		strings.EqualFold(*subStatus, "active") {
		p := "plan_team"
		return &p
	}
	if tier != nil {
		low := strings.ToLower(*tier)
		if strings.HasSuffix(low, "claude_max_20x") {
			p := "plan_max20"
			return &p
		}
		if strings.HasSuffix(low, "claude_max_5x") {
			p := "plan_max5"
			return &p
		}
	}
	if hasMax != nil && *hasMax {
		p := "plan_max"
		return &p
	}
	if hasPro != nil && *hasPro {
		p := "plan_pro"
		return &p
	}
	if hasMax != nil && !*hasMax && hasPro != nil && !*hasPro {
		p := "plan_free"
		return &p
	}
	return nil
}
