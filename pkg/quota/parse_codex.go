package quota

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

// CodexAccountResult holds the redacted result of Codex account/read.
type CodexAccountResult struct {
	AccountPresent     bool
	AccountType        string
	Status             *AccountStatusSnapshot
	RequiresOpenAIAuth *bool
}

// CodexRateLimitsResult holds parsed Codex rate-limit windows and credit metadata.
type CodexRateLimitsResult struct {
	Windows              []QuotaWindow
	Balance              *BalanceSnapshot
	OrdinaryUsageAllowed *bool
	SpendControlReached  *bool
	Exhausted            bool
}

// ParseCodexAccountRead parses the JSON result of Codex account/read.
// Raw email addresses are hashed with account.IdentityDigest and discarded.
func ParseCodexAccountRead(raw []byte) (CodexAccountResult, error) {
	var env struct {
		Account            json.RawMessage `json:"account"`
		RequiresOpenAIAuth json.RawMessage `json:"requiresOpenaiAuth"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return CodexAccountResult{}, fmt.Errorf("quota: decode codex account/read: %w", err)
	}
	res := CodexAccountResult{
		RequiresOpenAIAuth: StrictBool(env.RequiresOpenAIAuth),
	}
	acctRaw := bytes.TrimSpace(env.Account)
	if len(acctRaw) == 0 || bytes.Equal(acctRaw, []byte("null")) {
		res.Status = &AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
		return res, nil
	}

	var acct struct {
		Type     json.RawMessage `json:"type"`
		Email    json.RawMessage `json:"email"`
		PlanType json.RawMessage `json:"planType"`
	}
	if err := json.Unmarshal(acctRaw, &acct); err != nil {
		return CodexAccountResult{}, fmt.Errorf("quota: decode codex account object: %w", err)
	}
	res.AccountPresent = true
	if typ := StrictString(acct.Type); typ != nil {
		res.AccountType = *typ
	}
	status := &AccountStatusSnapshot{
		AuthState: state.AuthLoggedIn,
		PlanType:  normalizePlan(StrictString(acct.PlanType)),
	}
	if email := StrictString(acct.Email); email != nil {
		status.IdentityDigest = account.IdentityDigest(account.ProviderCodex, *email)
	}
	res.Status = status
	return res, nil
}

// ParseCodexRateLimits parses Codex account/rateLimits/read or
// account/rateLimits/updated payloads. Reset-credit parse errors never fail usage.
func ParseCodexRateLimits(raw []byte, lowThresholdBP int64) (CodexRateLimitsResult, error) {
	var env struct {
		OrdinaryUsageAllowed json.RawMessage            `json:"ordinaryUsageAllowed"`
		RateLimitReachedType json.RawMessage            `json:"rateLimitReachedType"`
		RateLimits           json.RawMessage            `json:"rateLimits"`
		RateLimitsByLimitID  map[string]json.RawMessage `json:"rateLimitsByLimitId"`
		// Kept raw so malformed reset credits never fail the usage observation.
		RateLimitResetCredits json.RawMessage `json:"rateLimitResetCredits"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return CodexRateLimitsResult{}, fmt.Errorf("quota: decode codex rate limits: %w", err)
	}
	res := CodexRateLimitsResult{
		OrdinaryUsageAllowed: StrictBool(env.OrdinaryUsageAllowed),
		Windows:              []QuotaWindow{},
	}
	topExhausted := (res.OrdinaryUsageAllowed != nil && !*res.OrdinaryUsageAllowed) || isNonNullJSON(env.RateLimitReachedType)
	res.Exhausted = topExhausted

	buckets := env.RateLimitsByLimitID
	if len(buckets) == 0 {
		rlRaw := bytes.TrimSpace(env.RateLimits)
		if len(rlRaw) > 0 && !bytes.Equal(rlRaw, []byte("null")) {
			buckets = map[string]json.RawMessage{"codex": rlRaw}
		}
	}
	if len(buckets) > 0 {
		keys := make([]string, 0, len(buckets))
		for k := range buckets {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i] == "codex" {
				return true
			}
			if keys[j] == "codex" {
				return false
			}
			return keys[i] < keys[j]
		})

		for _, bucketID := range keys {
			bucketRaw := bytes.TrimSpace(buckets[bucketID])
			if len(bucketRaw) == 0 || bytes.Equal(bucketRaw, []byte("null")) {
				continue
			}
			var b struct {
				Primary              json.RawMessage `json:"primary"`
				Secondary            json.RawMessage `json:"secondary"`
				SpendControlReached  json.RawMessage `json:"spendControlReached"`
				RateLimitReachedType json.RawMessage `json:"rateLimitReachedType"`
				Credits              json.RawMessage `json:"credits"`
			}
			if err := json.Unmarshal(bucketRaw, &b); err != nil {
				continue
			}
			if sc := StrictBool(b.SpendControlReached); sc != nil && res.SpendControlReached == nil {
				res.SpendControlReached = sc
			}
			bucketExhausted := topExhausted || isNonNullJSON(b.RateLimitReachedType)
			if bucketExhausted {
				res.Exhausted = true
			}
			if bal := parseCodexCredits(b.Credits); bal != nil && res.Balance == nil {
				res.Balance = bal
			}

			emitted := false
			if w, ok := parseCodexWindow(bucketID, "primary", b.Primary, bucketExhausted, lowThresholdBP); ok {
				res.Windows = append(res.Windows, w)
				emitted = true
			}
			if w, ok := parseCodexWindow(bucketID, "secondary", b.Secondary, bucketExhausted, lowThresholdBP); ok {
				res.Windows = append(res.Windows, w)
				emitted = true
			}
			if !emitted && bucketExhausted {
				res.Windows = append(res.Windows, exhaustedWindow(bucketID, bucketID, nil, nil, nil))
			}
		}
	}
	if len(res.Windows) == 0 && res.Exhausted {
		res.Windows = append(res.Windows, exhaustedWindow("codex", "codex", nil, nil, nil))
	}
	return res, nil
}

func parseCodexCredits(raw json.RawMessage) *BalanceSnapshot {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	var c struct {
		HasCredits json.RawMessage `json:"hasCredits"`
		Unlimited  json.RawMessage `json:"unlimited"`
		Balance    json.RawMessage `json:"balance"`
	}
	if err := json.Unmarshal(trimmed, &c); err != nil {
		return nil
	}
	snap := &BalanceSnapshot{
		Available: StrictBool(c.HasCredits),
		Unlimited: StrictBool(c.Unlimited),
		Credits:   parseUnsignedDecimal(c.Balance),
	}
	if snap.Available == nil && snap.Unlimited == nil && snap.Credits == nil {
		return nil
	}
	return snap
}

func parseCodexWindow(bucketID, slot string, raw json.RawMessage, exhausted bool, lowBP int64) (QuotaWindow, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return QuotaWindow{}, false
	}
	var w struct {
		UsedPercent        json.RawMessage `json:"usedPercent"`
		WindowDurationMins json.RawMessage `json:"windowDurationMins"`
		ResetsAt           json.RawMessage `json:"resetsAt"`
	}
	if err := json.Unmarshal(trimmed, &w); err != nil {
		return QuotaWindow{}, false
	}
	period := slot
	var winSec *int64
	if mins := StrictInt64(w.WindowDurationMins); mins != nil && *mins > 0 {
		switch *mins {
		case 300:
			period = "5h"
		case 10080:
			period = "7d"
		default:
			period = fmt.Sprintf("%dm", *mins)
		}
		sec := *mins * 60
		winSec = &sec
	}
	id := period
	label := period
	if bucketID != "" && bucketID != "codex" {
		id = bucketID + ":" + period
		label = bucketID + " " + period
	}
	resetsAt := ParseResetTimeJSON(w.ResetsAt)
	if exhausted {
		return exhaustedWindow(id, label, winSec, resetsAt, nil), true
	}
	return WindowFromUsedPercent(id, label, StrictFloat(w.UsedPercent), winSec, resetsAt, nil, lowBP), true
}

// ParseCodexModels parses Codex model/list responses ({data:[...]} or {models:[...]}).
func ParseCodexModels(raw []byte) ([]ModelInfo, error) {
	var env struct {
		Data   []codexModelWire `json:"data"`
		Models []codexModelWire `json:"models"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("quota: decode codex models: %w", err)
	}
	items := env.Data
	if len(items) == 0 {
		items = env.Models
	}
	out := make([]ModelInfo, 0, len(items))
	for _, it := range items {
		idPtr := StrictString(it.ID)
		if idPtr == nil {
			idPtr = StrictString(it.Model)
		}
		if idPtr == nil {
			continue
		}
		info := ModelInfo{
			ID:            *idPtr,
			IsDefault:     firstNonNilBool(it.IsDefault, it.IsDefaultSnake),
			Hidden:        StrictBool(it.Hidden),
			MaxContext:    firstNonNilInt64(it.MaxContext, it.ContextWindow),
			DefaultEffort: firstNonNilString(it.DefaultReasoningEffort, it.DefaultEffortSnake),
			Provider:      string(account.ProviderCodex),
		}
		if dn := firstNonNilString(it.DisplayName, it.DisplayNameSnake); dn != nil {
			info.DisplayName = *dn
		}
		if desc := StrictString(it.Description); desc != nil {
			info.Description = *desc
		}
		info.SupportsEffort = parseCodexEfforts(it.SupportedReasoningEfforts)
		out = append(out, info)
	}
	return out, nil
}

type codexModelWire struct {
	ID                        json.RawMessage `json:"id"`
	Model                     json.RawMessage `json:"model"`
	DisplayName               json.RawMessage `json:"displayName"`
	DisplayNameSnake          json.RawMessage `json:"display_name"`
	Description               json.RawMessage `json:"description"`
	IsDefault                 json.RawMessage `json:"isDefault"`
	IsDefaultSnake            json.RawMessage `json:"is_default"`
	Hidden                    json.RawMessage `json:"hidden"`
	SupportedReasoningEfforts json.RawMessage `json:"supportedReasoningEfforts"`
	DefaultReasoningEffort    json.RawMessage `json:"defaultReasoningEffort"`
	DefaultEffortSnake        json.RawMessage `json:"default_reasoning_effort"`
	MaxContext                json.RawMessage `json:"maxContext"`
	ContextWindow             json.RawMessage `json:"contextWindow"`
}

func parseCodexEfforts(raw json.RawMessage) []string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil
	}
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return nil
	}
	var efforts []string
	for _, item := range items {
		if s := StrictString(item); s != nil {
			efforts = append(efforts, *s)
			continue
		}
		var obj struct {
			ReasoningEffort json.RawMessage `json:"reasoningEffort"`
			Effort          json.RawMessage `json:"effort"`
		}
		if err := json.Unmarshal(item, &obj); err == nil {
			if s := firstNonNilString(obj.ReasoningEffort, obj.Effort); s != nil {
				efforts = append(efforts, *s)
			}
		}
	}
	return efforts
}
