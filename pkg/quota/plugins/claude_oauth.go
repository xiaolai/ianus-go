package plugins

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const (
	// DefaultClaudeOAuthBaseURL is the Anthropic OAuth API base URL.
	DefaultClaudeOAuthBaseURL = "https://api.anthropic.com"
	// ClaudeOAuthBetaHeader is required for Claude OAuth usage/profile endpoints.
	ClaudeOAuthBetaHeader = "oauth-2025-04-20"
)

// ClaudeOAuthPlugin queries opt-in Tier 4 Claude OAuth usage and profile
// endpoints using a caller-supplied in-memory AccessToken provider. It never
// reads .env/Keychain files, never refreshes tokens, and never mutates files.
type ClaudeOAuthPlugin struct {
	BaseURL     string
	AccessToken func(ctx context.Context) (string, error)
	HTTPClient  *http.Client
	Clock       func() time.Time
	Redactor    func(string) string
}

// Name returns the plugin identifier.
func (p *ClaudeOAuthPlugin) Name() string { return "claude_oauth" }

// Probe executes read-only OAuth usage and profile lookups.
func (p *ClaudeOAuthPlugin) Probe(ctx context.Context, req quota.ProbeRequest) (quota.Observation, error) {
	now := nowOrClock(req.Now, p.Clock)
	obs := basePluginObs(req, now)

	if p.AccessToken == nil {
		obs.Availability = quota.AvailabilityUnconfigured
		obs.AccountStatus = &quota.AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
		return obs, nil
	}
	token, err := p.AccessToken(ctx)
	if err != nil {
		obs.Error = scrubAndSanitize(err.Error(), token, p.Redactor)
		return obs, err
	}
	token = strings.TrimSpace(token)
	if token == "" {
		obs.Availability = quota.AvailabilityUnconfigured
		obs.AccountStatus = &quota.AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
		return obs, nil
	}

	baseURL := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
	if baseURL == "" {
		baseURL = DefaultClaudeOAuthBaseURL
	}
	headers := map[string]string{
		"Authorization":  "Bearer " + token,
		"anthropic-beta": ClaudeOAuthBetaHeader,
	}

	lowBP := req.LowBP
	if lowBP == 0 {
		lowBP = quota.DefaultLowThresholdBP
	}

	code, usageBody, err := doSafeGet(ctx, p.HTTPClient, baseURL+"/api/oauth/usage", headers)
	if err != nil {
		obs.Error = scrubAndSanitize(err.Error(), token, p.Redactor)
		return obs, err
	}
	if code == http.StatusUnauthorized {
		obs.AccountStatus = &quota.AccountStatusSnapshot{AuthState: state.AuthExpired}
		obs.Error = scrubAndSanitize("claude oauth usage returned HTTP 401", token, p.Redactor)
		return obs, fmt.Errorf("claude_oauth: HTTP 401")
	}
	if code != http.StatusOK {
		err = fmt.Errorf("claude_oauth: usage HTTP %d", code)
		obs.Error = scrubAndSanitize(err.Error(), token, p.Redactor)
		return obs, err
	}
	if err := CheckInBandError(usageBody); err != nil {
		obs.Error = scrubAndSanitize(err.Error(), token, p.Redactor)
		return obs, err
	}

	usageRes, err := quota.ParseClaudeOAuthUsage(usageBody, lowBP)
	if err != nil {
		obs.Error = scrubAndSanitize(err.Error(), token, p.Redactor)
		return obs, err
	}

	status := &quota.AccountStatusSnapshot{AuthState: state.AuthLoggedIn}
	pCode, profBody, pErr := doSafeGet(ctx, p.HTTPClient, baseURL+"/api/oauth/profile", headers)
	if pErr == nil {
		if pCode == http.StatusUnauthorized {
			obs.AccountStatus = &quota.AccountStatusSnapshot{AuthState: state.AuthExpired}
			obs.Error = scrubAndSanitize("claude oauth profile returned HTTP 401", token, p.Redactor)
			return obs, fmt.Errorf("claude_oauth: profile HTTP 401")
		}
		if pCode == http.StatusOK && CheckInBandError(profBody) == nil {
			if enriched, parseErr := quota.ParseClaudeOAuthProfile(profBody, status); parseErr == nil {
				status = enriched
			}
		}
	}

	obs.Availability = quota.AvailabilityObserved
	obs.ObservedAt = &now
	obs.Windows = usageRes.Windows
	obs.AccountStatus = status
	return obs, nil
}
