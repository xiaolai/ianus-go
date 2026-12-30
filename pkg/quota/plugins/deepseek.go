package plugins

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/state"
)

// DefaultDeepSeekBaseURL is the official DeepSeek API base URL.
const DefaultDeepSeekBaseURL = "https://api.deepseek.com"

// DeepSeekPlugin queries GET /user/balance using a caller-supplied in-memory
// API key. It never reads .env files, never logs the key, and never fabricates
// percentage windows from currency balances.
type DeepSeekPlugin struct {
	BaseURL    string
	APIKey     string
	HTTPClient *http.Client
	Clock      func() time.Time
	Redactor   func(string) string
}

// Name returns the plugin identifier.
func (p *DeepSeekPlugin) Name() string { return "deepseek" }

// Probe executes a read-only balance lookup against DeepSeek.
func (p *DeepSeekPlugin) Probe(ctx context.Context, req quota.ProbeRequest) (quota.Observation, error) {
	now := nowOrClock(req.Now, p.Clock)
	obs := basePluginObs(req, now)

	if strings.TrimSpace(p.APIKey) == "" {
		obs.Availability = quota.AvailabilityUnconfigured
		obs.AccountStatus = &quota.AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
		return obs, nil
	}

	baseURL := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
	if baseURL == "" {
		baseURL = DefaultDeepSeekBaseURL
	}
	code, body, err := doSafeGet(ctx, p.HTTPClient, baseURL+"/user/balance", map[string]string{
		"Authorization": "Bearer " + p.APIKey,
	})
	if err != nil {
		obs.Error = scrubAndSanitize(err.Error(), p.APIKey, p.Redactor)
		return obs, err
	}
	if code == http.StatusUnauthorized || code == http.StatusForbidden {
		obs.AccountStatus = &quota.AccountStatusSnapshot{AuthState: state.AuthExpired}
		obs.Error = scrubAndSanitize(fmt.Sprintf("deepseek balance returned HTTP %d", code), p.APIKey, p.Redactor)
		return obs, fmt.Errorf("deepseek: HTTP %d", code)
	}
	if code != http.StatusOK {
		err = fmt.Errorf("deepseek: unexpected HTTP %d", code)
		obs.Error = scrubAndSanitize(err.Error(), p.APIKey, p.Redactor)
		return obs, err
	}
	if err := CheckInBandError(body); err != nil {
		obs.Error = scrubAndSanitize(err.Error(), p.APIKey, p.Redactor)
		return obs, err
	}

	bal, err := parseDeepSeekBalance(body)
	if err != nil {
		obs.Error = scrubAndSanitize(err.Error(), p.APIKey, p.Redactor)
		return obs, err
	}
	obs.Availability = quota.AvailabilityObserved
	obs.ObservedAt = &now
	obs.Balance = bal
	return obs, nil
}

func parseDeepSeekBalance(body []byte) (*quota.BalanceSnapshot, error) {
	var payload struct {
		IsAvailable  json.RawMessage `json:"is_available"`
		BalanceInfos []struct {
			Currency string          `json:"currency"`
			Total    json.RawMessage `json:"total_balance"`
			Granted  json.RawMessage `json:"granted_balance"`
			ToppedUp json.RawMessage `json:"topped_up_balance"`
		} `json:"balance_infos"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("deepseek: decode balance: %w", err)
	}
	snap := &quota.BalanceSnapshot{
		Available: quota.StrictBool(payload.IsAvailable),
		Balances:  make([]quota.BalanceInfo, 0, len(payload.BalanceInfos)),
	}
	for _, info := range payload.BalanceInfos {
		cur := strings.TrimSpace(info.Currency)
		if cur == "" {
			continue
		}
		snap.Balances = append(snap.Balances, quota.BalanceInfo{
			Currency: cur,
			Total:    parseBalanceDecimal(info.Total),
			ToppedUp: parseBalanceDecimal(info.ToppedUp),
			Granted:  parseBalanceDecimal(info.Granted),
		})
	}
	return snap, nil
}

func parseBalanceDecimal(raw json.RawMessage) *float64 {
	if f := quota.StrictFloat(raw); f != nil {
		return f
	}
	s := quota.StrictString(raw)
	if s == nil {
		return nil
	}
	trimmed := strings.TrimSpace(*s)
	if trimmed == "" || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	f, err := strconv.ParseFloat(trimmed, 64)
	if err != nil {
		return nil
	}
	return quota.FiniteFloatPtr(f)
}
