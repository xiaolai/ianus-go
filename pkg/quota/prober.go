package quota

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const (
	// DefaultCodexTimeout is the per-probe deadline budget for codex.
	DefaultCodexTimeout = 15 * time.Second
	// DefaultAgyTimeout is the per-probe deadline budget for agy.
	DefaultAgyTimeout = 15 * time.Second
	// DefaultGrokTimeout is the per-probe deadline budget for grok.
	DefaultGrokTimeout = 30 * time.Second
	// DefaultClaudeTimeout is the per-probe deadline budget for claude.
	DefaultClaudeTimeout = 10 * time.Second
)

// CodexWarmPayload carries raw JSON results returned by a warm Tier 1
// codexapp server probe. Raw payloads are parsed and redacted inside pkg/quota
// so pkg/quota never imports pkg/dialect.
type CodexWarmPayload struct {
	AccountReadJSON []byte
	RateLimitsJSON  []byte
	ModelsJSON      []byte
}

// WarmCodexProbeFunc queries an already-running warm codexapp server.
// When handled is false, Prober falls back to Tier 2 CLI JSON.
type WarmCodexProbeFunc func(ctx context.Context, accountID string) (CodexWarmPayload, bool, error)

// Prober orchestrates Tier 1 (warm RPC) -> Tier 2 (CLI JSON) -> Tier 4
// (opt-in plugin) read-only quota probes with zero PTY scraping.
type Prober struct {
	Runner         Runner
	Redactor       func(string) string
	Clock          func() time.Time
	HomeRoot       string
	WarmCodexProbe WarmCodexProbeFunc

	CodexBinary  string
	AgyBinary    string
	GrokBinary   string
	ClaudeBinary string

	mu      sync.RWMutex
	plugins map[account.Provider]Plugin
}

// NewProber returns a Prober configured with runner (or ExecRunner when nil).
func NewProber(runner Runner) *Prober {
	return &Prober{Runner: runner}
}

// RegisterPlugin registers (or clears when nil) an opt-in Tier 4 Plugin.
func (p *Prober) RegisterPlugin(provider account.Provider, plugin Plugin) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.plugins == nil {
		p.plugins = make(map[account.Provider]Plugin)
	}
	if plugin == nil {
		delete(p.plugins, provider)
		return
	}
	p.plugins[provider] = plugin
}

// Plugin returns the registered Tier 4 plugin for provider, if any.
func (p *Prober) Plugin(provider account.Provider) (Plugin, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	pl, ok := p.plugins[provider]
	return pl, ok
}

// DefaultTimeout returns the independent default timeout budget for provider.
func DefaultTimeout(provider account.Provider) time.Duration {
	switch provider {
	case account.ProviderCodex:
		return DefaultCodexTimeout
	case account.ProviderAgy:
		return DefaultAgyTimeout
	case account.ProviderGrok:
		return DefaultGrokTimeout
	case account.ProviderClaude:
		return DefaultClaudeTimeout
	default:
		return DefaultCodexTimeout
	}
}

// ProbeAll runs requests concurrently with independent per-request timeout
// contexts so a slow or hung provider never stalls or cancels siblings.
func (p *Prober) ProbeAll(ctx context.Context, reqs []ProbeRequest) []Observation {
	out := make([]Observation, len(reqs))
	var wg sync.WaitGroup
	wg.Add(len(reqs))
	for i := range reqs {
		idx := i
		req := reqs[i]
		go func() {
			defer wg.Done()
			out[idx] = p.Probe(ctx, req)
		}()
	}
	wg.Wait()
	return out
}

// Probe executes one isolated read-only probe following the 4-tier ladder.
func (p *Prober) Probe(ctx context.Context, req ProbeRequest) (obs Observation) {
	req = p.normalizeRequest(req)
	obs = baseObservation(req, SourceCLIJSON)
	defer func() {
		if r := recover(); r != nil {
			obs = baseObservation(req, obs.Source)
			obs.Availability = AvailabilityError
			obs.Error = p.sanitize(fmt.Sprintf("probe panic: %v", r))
		}
	}()

	probeCtx, cancel := context.WithTimeout(ctx, req.Timeout)
	defer cancel()

	switch req.Account.Provider {
	case account.ProviderCodex:
		return p.probeCodex(probeCtx, req)
	case account.ProviderAgy:
		return p.probeAgy(probeCtx, req)
	case account.ProviderGrok:
		return p.probeGrok(probeCtx, req)
	case account.ProviderClaude:
		return p.probeClaude(probeCtx, req)
	default:
		if req.UsePlugin {
			if pl, ok := p.Plugin(req.Account.Provider); ok {
				plObs, err := p.invokePlugin(probeCtx, pl, req)
				if err != nil && plObs.Error == "" {
					plObs.Error = p.sanitize(err.Error())
				}
				return plObs
			}
		}
		obs.Availability = AvailabilityUnsupported
		obs.Error = p.sanitize(fmt.Sprintf("unsupported provider %q", req.Account.Provider))
		return obs
	}
}

func (p *Prober) normalizeRequest(req ProbeRequest) ProbeRequest {
	if req.Now.IsZero() {
		if p.Clock != nil {
			req.Now = p.Clock().UTC()
		} else {
			req.Now = time.Now().UTC()
		}
	}
	if req.TTL <= 0 {
		req.TTL = DefaultTTL
	}
	if req.LowBP == 0 {
		req.LowBP = DefaultLowThresholdBP
	}
	if req.Timeout <= 0 {
		req.Timeout = DefaultTimeout(req.Account.Provider)
	}
	return req
}

func baseObservation(req ProbeRequest, src Source) Observation {
	var ttlSec int64
	if req.TTL > 0 {
		ttlSec = int64(req.TTL / time.Second)
	}
	return Observation{
		AccountID:    req.Account.AccountID,
		Provider:     req.Account.Provider,
		Generation:   req.Account.Generation,
		Mode:         req.Account.Mode,
		Source:       src,
		Scope:        ScopeAccount,
		ScopeKey:     "",
		Availability: AvailabilityUnavailable,
		FetchedAt:    req.Now,
		TTL:          req.TTL,
		TTLSeconds:   ttlSec,
		Windows:      []QuotaWindow{},
	}
}

func (p *Prober) runner() Runner {
	if p.Runner != nil {
		return p.Runner
	}
	return ExecRunner{}
}

func (p *Prober) sanitize(s string) string {
	if p.Redactor != nil {
		s = p.Redactor(s)
	}
	return SanitizeError(s)
}

func (p *Prober) errObservation(req ProbeRequest, src Source, avail Availability, err error) Observation {
	obs := baseObservation(req, src)
	obs.Availability = avail
	if err != nil {
		obs.Error = p.sanitize(err.Error())
		if errors.Is(err, context.DeadlineExceeded) {
			obs.Cooldown = &CooldownInfo{
				Kind:   CooldownTimeout,
				Reason: "probe deadline exceeded",
			}
		}
	}
	return obs
}

func (p *Prober) invokePlugin(ctx context.Context, pl Plugin, req ProbeRequest) (obs Observation, err error) {
	defer func() {
		if r := recover(); r != nil {
			obs = baseObservation(req, SourcePluginHTTP)
			obs.Availability = AvailabilityError
			err = fmt.Errorf("plugin %s panic: %v", pl.Name(), r)
			obs.Error = p.sanitize(err.Error())
		}
	}()
	obs, err = pl.Probe(ctx, req)
	if obs.AccountID == "" {
		obs.AccountID = req.Account.AccountID
	}
	if obs.Provider == "" {
		obs.Provider = req.Account.Provider
	}
	if obs.Generation == 0 {
		obs.Generation = req.Account.Generation
	}
	if obs.Source == "" {
		obs.Source = SourcePluginHTTP
	}
	if obs.Scope == "" {
		obs.Scope = ScopeAccount
	}
	if obs.FetchedAt.IsZero() {
		obs.FetchedAt = req.Now
	}
	if obs.TTL <= 0 {
		obs.TTL = req.TTL
	}
	if obs.TTLSeconds <= 0 && obs.TTL > 0 {
		obs.TTLSeconds = int64(obs.TTL / time.Second)
	}
	if obs.Mode == 0 && req.Account.Mode != 0 {
		obs.Mode = req.Account.Mode
	}
	if obs.Windows == nil {
		obs.Windows = []QuotaWindow{}
	}
	if obs.Error != "" {
		obs.Error = p.sanitize(obs.Error)
	}
	if err != nil && obs.Error == "" {
		obs.Error = p.sanitize(err.Error())
	}
	return obs, err
}

func resolveProfileDir(req ProbeRequest) string {
	if req.Profile != nil && req.Profile.Account.ProfileDir != "" {
		return req.Profile.Account.ProfileDir
	}
	return req.Account.ProfileDir
}

func resolveBaseEnv(req ProbeRequest) []string {
	if req.Env != nil {
		cp := make([]string, len(req.Env))
		copy(cp, req.Env)
		return cp
	}
	if req.Profile != nil && req.Profile.Env != nil {
		cp := make([]string, len(req.Profile.Env))
		copy(cp, req.Profile.Env)
		return cp
	}
	if req.Account.Mode == state.IsolationIsolated {
		dir := resolveProfileDir(req)
		if dir == "" {
			return []string{}
		}
		return buildMinimalIsolatedEnv(req.Account.Provider, dir)
	}
	return account.ScrubNativeEnv(os.Environ())
}

func buildMinimalIsolatedEnv(provider account.Provider, profileDir string) []string {
	env := []string{
		"HOME=" + filepath.Join(profileDir, "home"),
		"XDG_CONFIG_HOME=" + filepath.Join(profileDir, "xdg", "config"),
		"XDG_DATA_HOME=" + filepath.Join(profileDir, "xdg", "data"),
		"XDG_CACHE_HOME=" + filepath.Join(profileDir, "xdg", "cache"),
		"XDG_STATE_HOME=" + filepath.Join(profileDir, "xdg", "state"),
		"TMPDIR=" + filepath.Join(profileDir, "tmp"),
		"PATH=" + os.Getenv("PATH"),
		"LANG=C.UTF-8",
	}
	switch provider {
	case account.ProviderCodex:
		env = append(env, "CODEX_HOME="+filepath.Join(profileDir, "codex_home"))
	case account.ProviderGrok:
		env = append(env, "GROK_HOME="+filepath.Join(profileDir, "grok_home"))
	case account.ProviderClaude:
		env = append(env, "CLAUDE_CONFIG_DIR="+filepath.Join(profileDir, "claude_config"))
	case account.ProviderAgy:
		env = setEnv(env, "HOME", profileDir)
	}
	return env
}

func getEnv(env []string, key string) (string, bool) {
	prefix := key + "="
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			return strings.TrimPrefix(entry, prefix), true
		}
	}
	return "", false
}

func setEnv(env []string, key, val string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	replaced := false
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			if !replaced {
				out = append(out, prefix+val)
				replaced = true
			}
			continue
		}
		out = append(out, entry)
	}
	if !replaced {
		out = append(out, prefix+val)
	}
	return out
}

func unsetEnvKeysAndPrefixes(env []string, keys []string, prefixes []string) []string {
	keySet := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		keySet[k] = struct{}{}
	}
	out := make([]string, 0, len(env))
	for _, entry := range env {
		k, _, _ := strings.Cut(entry, "=")
		if _, blocked := keySet[k]; blocked {
			continue
		}
		drop := false
		for _, pfx := range prefixes {
			if strings.HasPrefix(k, pfx) {
				drop = true
				break
			}
		}
		if !drop {
			out = append(out, entry)
		}
	}
	return out
}

func firstNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}
