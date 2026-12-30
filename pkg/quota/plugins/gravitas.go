package plugins

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const (
	// DefaultGravitasBaseURL is the loopback-only default Gravitas API endpoint.
	DefaultGravitasBaseURL = "http://127.0.0.1:8787"
	maxTokenFileBytes      = 64 << 10
)

// GravitasAgyPlugin queries a loopback-only Gravitas sidecar endpoint
// (GET /api/accounts/agy) and normalizes every managed agy slot without
// copying tokens, touching macOS Keychain, or leaking raw emails.
type GravitasAgyPlugin struct {
	BaseURL    string
	Token      string
	TokenFile  string
	HTTPClient *http.Client
	Clock      func() time.Time
	Redactor   func(string) string
}

// Name returns the plugin identifier.
func (p *GravitasAgyPlugin) Name() string { return "gravitas_agy" }

// ProbeAllAccounts fetches and normalizes all agy account slots from Gravitas.
func (p *GravitasAgyPlugin) ProbeAllAccounts(ctx context.Context) ([]quota.Observation, error) {
	return p.probeAll(ctx, time.Time{}, quota.DefaultTTL, quota.DefaultLowThresholdBP)
}

// Probe satisfies quota.Plugin by returning the matching Gravitas slot for
// req.Account.AccountID (or IdentityDigest). Never misattributes another slot.
func (p *GravitasAgyPlugin) Probe(ctx context.Context, req quota.ProbeRequest) (quota.Observation, error) {
	now := nowOrClock(req.Now, p.Clock)
	lowBP := req.LowBP
	if lowBP == 0 {
		lowBP = quota.DefaultLowThresholdBP
	}
	ttl := req.TTL
	if ttl <= 0 {
		ttl = quota.DefaultTTL
	}
	all, err := p.probeAll(ctx, now, ttl, lowBP)
	if err != nil {
		obs := basePluginObs(req, now)
		obs.Error = scrubAndSanitize(err.Error(), p.Token, p.Redactor)
		return obs, err
	}
	for _, obs := range all {
		if req.Account.AccountID != "" && obs.AccountID == req.Account.AccountID {
			obs.Generation = req.Account.Generation
			obs.Mode = req.Account.Mode
			return obs, nil
		}
	}
	if req.Account.IdentityDigest != "" {
		for _, obs := range all {
			if obs.AccountStatus != nil && obs.AccountStatus.IdentityDigest == req.Account.IdentityDigest {
				obs.AccountID = req.Account.AccountID
				obs.Generation = req.Account.Generation
				obs.Mode = req.Account.Mode
				return obs, nil
			}
		}
	}
	obs := basePluginObs(req, now)
	obs.Availability = quota.AvailabilityUnconfigured
	obs.AccountStatus = &quota.AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
	return obs, nil
}

func (p *GravitasAgyPlugin) probeAll(ctx context.Context, reqNow time.Time, ttl time.Duration, lowBP int64) ([]quota.Observation, error) {
	rawBase := strings.TrimSpace(p.BaseURL)
	if rawBase == "" {
		rawBase = DefaultGravitasBaseURL
	}
	parsedBase, err := RequireLoopbackURL(rawBase)
	if err != nil {
		return nil, err
	}
	endpoint := strings.TrimRight(parsedBase.String(), "/") + "/api/accounts/agy"

	token := strings.TrimSpace(p.Token)
	if token == "" && strings.TrimSpace(p.TokenFile) != "" {
		rawTok, tErr := quota.ReadRegularFileNoFollow(p.TokenFile, maxTokenFileBytes)
		if tErr != nil {
			return nil, fmt.Errorf("gravitas_agy: read token file: %w", tErr)
		}
		token = strings.TrimSpace(string(rawTok))
	}

	headers := map[string]string{}
	if token != "" {
		headers["Authorization"] = "Bearer " + token
	}
	code, body, err := doSafeGet(ctx, p.HTTPClient, endpoint, headers)
	if err != nil {
		return nil, fmt.Errorf("gravitas_agy: %w", err)
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("gravitas_agy: HTTP %d", code)
	}
	if err := CheckInBandError(body); err != nil {
		return nil, fmt.Errorf("gravitas_agy: %w", err)
	}

	now := nowOrClock(reqNow, p.Clock)
	return parseGravitasAccounts(body, now, ttl, lowBP)
}

func parseGravitasAccounts(body []byte, now time.Time, ttl time.Duration, lowBP int64) ([]quota.Observation, error) {
	var env struct {
		ActiveAccountID string `json:"activeAccountId"`
		Accounts        []struct {
			ID        string          `json:"id"`
			Label     string          `json:"label"`
			Email     string          `json:"email"`
			Tier      string          `json:"tier"`
			Active    bool            `json:"active"`
			Status    string          `json:"status"`
			Freshness string          `json:"freshness"`
			CheckedAt json.RawMessage `json:"checkedAt"`
			Groups    []struct {
				Name    string `json:"name"`
				Slug    string `json:"slug"`
				Buckets []struct {
					ID           string          `json:"id"`
					Name         string          `json:"name"`
					Window       string          `json:"window"`
					RemainingPct json.RawMessage `json:"remaining_pct"`
					ResetTime    json.RawMessage `json:"reset_time"`
				} `json:"buckets"`
			} `json:"groups"`
		} `json:"accounts"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("gravitas_agy: decode accounts: %w", err)
	}

	out := make([]quota.Observation, 0, len(env.Accounts))
	for _, acct := range env.Accounts {
		status := &quota.AccountStatusSnapshot{
			AuthState: mapGravitasAuthStatus(acct.Status),
		}
		if tier := strings.TrimSpace(acct.Tier); tier != "" && !strings.EqualFold(tier, "unknown") {
			t := tier
			status.PlanType = &t
		}
		if email := strings.TrimSpace(acct.Email); email != "" {
			status.IdentityDigest = account.IdentityDigest(account.ProviderAgy, email)
		}

		windows := []quota.QuotaWindow{}
		for _, g := range acct.Groups {
			slug := strings.TrimSpace(g.Slug)
			if slug == "" {
				slug = strings.ToLower(strings.TrimSpace(g.Name))
			}
			for _, b := range g.Buckets {
				id := strings.TrimSpace(b.ID)
				if id == "" {
					if slug != "" && strings.TrimSpace(b.Window) != "" {
						id = slug + ":" + strings.TrimSpace(b.Window)
					} else {
						id = strings.TrimSpace(b.Window)
					}
				}
				label := strings.TrimSpace(b.Name)
				if label == "" {
					label = id
				}
				remPct := quota.StrictFloat(b.RemainingPct)
				resetsAt := quota.ParseResetTimeJSON(b.ResetTime)
				windows = append(windows, quota.WindowFromPair(id, label, remPct, nil, nil, resetsAt, nil, lowBP))
			}
		}

		obsAt := quota.ParseResetTimeJSON(acct.CheckedAt)
		if obsAt == nil {
			ts := now
			obsAt = &ts
		}

		out = append(out, quota.Observation{
			AccountID:     acct.ID,
			Provider:      account.ProviderAgy,
			Generation:    0,
			Source:        quota.SourcePluginHTTP,
			Scope:         quota.ScopeAccount,
			ScopeKey:      "",
			Availability:  quota.AvailabilityObserved,
			ObservedAt:    obsAt,
			FetchedAt:     now,
			TTL:           ttl,
			TTLSeconds:    int64(ttl / time.Second),
			Stale:         strings.EqualFold(strings.TrimSpace(acct.Freshness), "stale"),
			Windows:       windows,
			AccountStatus: status,
		})
	}
	return out, nil
}

func mapGravitasAuthStatus(status string) state.AuthState {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "active", "ready", "logged_in", "authenticated":
		return state.AuthLoggedIn
	case "expired":
		return state.AuthExpired
	case "logged_out", "unauthenticated", "signed_out":
		return state.AuthLoggedOut
	default:
		return state.AuthUnknown
	}
}
