package runtime

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/quota"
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
				Generation: req.Account.Generation, Source: quota.SourcePluginHTTP,
				Scope: quota.ScopeAccount, Availability: quota.AvailabilityError,
				FetchedAt: req.Now, TTL: req.TTL, Windows: []quota.QuotaWindow{},
			}
			err = errors.New("quota plugin panicked")
		}
	}()
	return pl.Probe(ctx, req)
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
