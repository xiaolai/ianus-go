package runtime

import (
	"context"
	"errors"
	"math"
	"net/url"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/plugins"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func (rt *Runtime) sanitizeProbeText(s string) string {
	if s == "" {
		return ""
	}
	scrubbed := probeEmailRe.ReplaceAllString(s, activity.RedactedPlaceholder)
	if rt.redactor != nil {
		return rt.redactor.RedactText(scrubbed)
	}
	return activity.RedactText(scrubbed)
}

func (rt *Runtime) sanitizeObservation(obs quota.Observation) quota.Observation {
	obs.Error = quota.SanitizeError(rt.sanitizeProbeText(obs.Error))
	if obs.Windows == nil {
		obs.Windows = []quota.QuotaWindow{}
	} else {
		wins := make([]quota.QuotaWindow, len(obs.Windows))
		copy(wins, obs.Windows)
		for i := range wins {
			wins[i].Label = rt.sanitizeProbeText(wins[i].Label)
			wins[i].ResetText = rt.sanitizeOptText(wins[i].ResetText)
		}
		obs.Windows = wins
	}
	if obs.Cooldown != nil {
		cp := *obs.Cooldown
		cp.Reason = quota.SanitizeError(rt.sanitizeProbeText(cp.Reason))
		obs.Cooldown = &cp
	}
	if obs.AccountStatus != nil {
		obs.AccountStatus = rt.sanitizeAccountStatus(obs.Provider, obs.AccountStatus)
	}
	return obs
}

func (rt *Runtime) sanitizeAccountStatus(provider account.Provider, in *quota.AccountStatusSnapshot) *quota.AccountStatusSnapshot {
	cp := *in
	cp.IdentityDigest = ensureIdentityDigest(provider, cp.IdentityDigest)
	cp.PlanType = rt.sanitizeOptText(cp.PlanType)
	cp.AuthMethod = rt.sanitizeOptText(cp.AuthMethod)
	cp.APIProvider = rt.sanitizeOptText(cp.APIProvider)
	cp.OrgType = rt.sanitizeOptText(cp.OrgType)
	cp.RateLimitTier = rt.sanitizeOptText(cp.RateLimitTier)
	if in.Entitlements != nil {
		cp.Entitlements = make(map[string]*bool, len(in.Entitlements))
		for k, v := range in.Entitlements {
			cp.Entitlements[k] = v
		}
	}
	return &cp
}

func (rt *Runtime) sanitizeOptText(p *string) *string {
	if p == nil {
		return nil
	}
	v := rt.sanitizeProbeText(*p)
	return &v
}

func invokeRegisteredPlugin(ctx context.Context, pl quota.Plugin, req quota.ProbeRequest) (obs quota.Observation, err error) {
	defer func() {
		if r := recover(); r != nil {
			obs = quota.Observation{
				AccountID: req.Account.AccountID, Provider: req.Account.Provider,
				Generation: req.Account.Generation, Mode: req.Account.Mode, Source: quota.SourcePluginHTTP,
				Scope: quota.ScopeAccount, Availability: quota.AvailabilityError,
				FetchedAt: req.Now, TTL: req.TTL, TTLSeconds: int64(req.TTL / time.Second), Windows: []quota.QuotaWindow{},
			}
			err = errors.New("quota plugin panicked")
		}
	}()
	return pl.Probe(ctx, req)
}

func (rt *Runtime) deepSeekPluginForAccount(acct account.Account, env []string) (quota.Plugin, bool) {
	if acct.Mode != state.IsolationIsolated || acct.Provider != account.ProviderClaude {
		return nil, false
	}
	var baseURL, authToken, apiKey string
	for _, entry := range env {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		switch k {
		case "ANTHROPIC_BASE_URL":
			baseURL = strings.TrimSpace(v)
		case "ANTHROPIC_AUTH_TOKEN":
			authToken = strings.TrimSpace(v)
		case "ANTHROPIC_API_KEY":
			apiKey = strings.TrimSpace(v)
		}
	}
	key := authToken
	if key == "" {
		key = apiKey
	}
	if baseURL == "" || key == "" {
		return nil, false
	}
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return nil, false
	}
	if !isDeepSeekHost(u.Hostname()) {
		return nil, false
	}
	origin := u.Scheme + "://" + u.Host
	return &plugins.DeepSeekPlugin{
		BaseURL:    origin,
		APIKey:     key,
		HTTPClient: rt.deepSeekClient,
		Clock:      rt.now,
		Redactor:   rt.sanitizeProbeText,
	}, true
}

func isDeepSeekHost(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	return h == "api.deepseek.com" || strings.HasSuffix(h, ".deepseek.com")
}

func mergeDeepSeekObservation(cliObs, plObs quota.Observation, plErr error, sanitize func(string) string) quota.Observation {
	if plObs.AccountStatus != nil && plObs.AccountStatus.AuthState == state.AuthExpired {
		if cliObs.AccountStatus == nil {
			cliObs.AccountStatus = plObs.AccountStatus
		} else {
			cliObs.AccountStatus.AuthState = state.AuthExpired
		}
		if plObs.Error != "" {
			cliObs.Error = sanitize(plObs.Error)
		}
		if cliObs.Availability == quota.AvailabilityUnavailable {
			cliObs.Availability = quota.AvailabilityError
		}
		return cliObs
	}
	if plErr == nil && plObs.Availability == quota.AvailabilityObserved {
		plObs.Source = quota.SourcePluginHTTP
		if plObs.AccountStatus == nil && cliObs.AccountStatus != nil {
			plObs.AccountStatus = cliObs.AccountStatus
		}
		return plObs
	}
	if cliObs.Error == "" && plObs.Error != "" {
		cliObs.Error = plObs.Error
	} else if cliObs.Error == "" && plErr != nil {
		cliObs.Error = plErr.Error()
	}
	if errors.Is(plErr, context.DeadlineExceeded) && cliObs.Cooldown == nil {
		cliObs.Cooldown = &quota.CooldownInfo{
			Kind:   quota.CooldownTimeout,
			Reason: "probe deadline exceeded",
		}
	}
	return cliObs
}

func ensureIdentityDigest(provider account.Provider, raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if isLowerHex64(trimmed) {
		return trimmed
	}
	return account.IdentityDigest(provider, trimmed)
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < 64; i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func effectiveProbeTimeout(override time.Duration, provider account.Provider) time.Duration {
	if override > 0 {
		return override
	}
	return quota.DefaultTimeout(provider)
}

func cooldownUntilNS(now time.Time, resetAt *time.Time, fallback time.Duration) uint64 {
	base := nonNegInt64(now.UTC().UnixNano())
	until := base + int64(fallback)
	if resetAt != nil && resetAt.After(now) {
		if rNS := resetAt.UTC().UnixNano(); rNS > until {
			until = rNS
		}
	}
	if until <= 0 {
		return 1
	}
	return uint64(until)
}

func earliestReset(windows []quota.QuotaWindow, now time.Time) *time.Time {
	var best *time.Time
	for _, w := range windows {
		if w.ResetsAt == nil || !w.ResetsAt.After(now) {
			continue
		}
		if best == nil || w.ResetsAt.Before(*best) {
			t := *w.ResetsAt
			best = &t
		}
	}
	return best
}

func positiveGen(gen int64) uint64 {
	if gen <= 0 {
		return 1
	}
	return uint64(gen)
}

func nonNegInt64(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func nonNegUint64(v int64) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}

func clampUint64ToInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

func nonEmptyScope(s quota.Scope) quota.Scope {
	if s == "" {
		return quota.ScopeAccount
	}
	return s
}

func nonEmptySource(s quota.Source) quota.Source {
	if s == "" {
		return quota.SourceCLIJSON
	}
	return s
}
