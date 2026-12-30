package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/plugins"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type gravitasProbeOptions struct {
	baseURL   string
	tokenFile string
	timeout   time.Duration
}

func resolveGravitasTokenFile(explicit string) string {
	if trimmed := strings.TrimSpace(explicit); trimmed != "" {
		return trimmed
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	candidates := []string{
		filepath.Join(home, ".mochie-dev", "token"),
		filepath.Join(home, ".config", "gravitas", "token"),
	}
	for _, p := range candidates {
		if _, statErr := os.Lstat(p); statErr == nil {
			return p
		}
	}
	return ""
}

func probeGravitasAccounts(ctx context.Context, opts gravitasProbeOptions) ([]quota.Observation, map[string]string) {
	baseURL := strings.TrimSpace(opts.baseURL)
	if baseURL == "" {
		baseURL = plugins.DefaultGravitasBaseURL
	}
	timeout := opts.timeout
	if timeout <= 0 {
		timeout = plugins.DefaultPluginTimeout
	}
	gCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	pl := &plugins.GravitasAgyPlugin{
		BaseURL:    baseURL,
		TokenFile:  resolveGravitasTokenFile(opts.tokenFile),
		HTTPClient: plugins.NewSafeHTTPClient(timeout),
		Redactor:   activity.RedactText,
	}
	items, err := pl.ProbeAllAccounts(gCtx)
	if err != nil {
		now := time.Now().UTC()
		errObs := quota.Observation{
			AccountID:    "gravitas",
			Provider:     account.ProviderAgy,
			Mode:         state.IsolationIsolated,
			Source:       quota.SourcePluginHTTP,
			Scope:        quota.ScopeAccount,
			Availability: quota.AvailabilityError,
			FetchedAt:    now,
			TTL:          quota.DefaultTTL,
			TTLSeconds:   int64(quota.DefaultTTL / time.Second),
			Windows:      []quota.QuotaWindow{},
			Error:        quota.SanitizeError(activity.RedactText(err.Error())),
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(gCtx.Err(), context.DeadlineExceeded) {
			errObs.Cooldown = &quota.CooldownInfo{
				Kind:   quota.CooldownTimeout,
				Reason: "probe deadline exceeded",
			}
		}
		return []quota.Observation{errObs}, map[string]string{"gravitas": "plugin"}
	}

	modes := make(map[string]string, len(items))
	for i := range items {
		items[i].Mode = state.IsolationIsolated
		if items[i].TTLSeconds <= 0 && items[i].TTL > 0 {
			items[i].TTLSeconds = int64(items[i].TTL / time.Second)
		}
		modes[items[i].AccountID] = state.IsolationIsolated.String()
	}
	return items, modes
}
