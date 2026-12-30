package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/plugins"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type exitCodeError struct {
	code int
	err  error
}

func (e *exitCodeError) Error() string { return e.err.Error() }
func (e *exitCodeError) Unwrap() error { return e.err }

var allProbeProviders = []account.Provider{
	account.ProviderCodex,
	account.ProviderAgy,
	account.ProviderGrok,
	account.ProviderClaude,
}

func cmdProbe(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return cmdProbeWithRunner(ctx, args, nil, stdout, stderr)
}

func cmdProbeWithRunner(ctx context.Context, args []string, runner quota.Runner, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("probe", flag.ContinueOnError)
	fs.SetOutput(stderr)
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	acctID := fs.String("account", "", "probe single registered account ID")
	providerFlag := fs.String("provider", "", "filter provider: codex|agy|grok|claude")
	modeFlag := fs.String("mode", "", "isolation mode: native|isolated")
	cached := fs.Bool("cached", false, "read cached account_probes snapshots without probing")
	includeModels := fs.Bool("include-models", false, "include provider model catalog when supported")
	noPersist := fs.Bool("no-persist", false, "dry probe without writing SQLite or Activity Bus")
	strict := fs.Bool("strict", false, "exit 1 if any observation is error or unavailable")
	timeoutFlag := fs.String("timeout", "", "per-provider probe timeout override (e.g. 15s)")
	gravitasFlag := fs.Bool("gravitas", false, "query loopback Gravitas multi-account agy plugin")
	gravitasURL := fs.String("gravitas-url", "", "loopback-only Gravitas base URL override (default http://127.0.0.1:8787)")
	gravitasTokenFile := fs.String("gravitas-token-file", "", "explicit Gravitas bearer token file path")
	asJSON := fs.Bool("json", false, "emit []quota.Observation JSON")
	var pf proxyFlags
	pf.register(fs)

	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("probe accepts no positional arguments")}
	}
	proxyCfg, pErr := pf.validatedConfig()
	if pErr != nil {
		return &exitCodeError{code: 2, err: pErr}
	}
	if strings.TrimSpace(*gravitasURL) != "" {
		if _, err := plugins.RequireLoopbackURL(*gravitasURL); err != nil {
			return &exitCodeError{code: 2, err: fmt.Errorf("invalid --gravitas-url: %w", err)}
		}
	}

	var filterProvider account.Provider
	if strings.TrimSpace(*providerFlag) != "" {
		filterProvider = account.Provider(strings.TrimSpace(*providerFlag))
		if !filterProvider.Valid() {
			return &exitCodeError{code: 2, err: fmt.Errorf("unsupported provider %q (expected codex|agy|grok|claude)", *providerFlag)}
		}
	}
	var filterMode *state.IsolationMode
	if strings.TrimSpace(*modeFlag) != "" {
		var m state.IsolationMode
		switch strings.TrimSpace(*modeFlag) {
		case "native":
			m = state.IsolationNative
		case "isolated":
			m = state.IsolationIsolated
		default:
			return &exitCodeError{code: 2, err: fmt.Errorf("invalid mode %q (expected native|isolated)", *modeFlag)}
		}
		filterMode = &m
	}
	var timeout time.Duration
	if strings.TrimSpace(*timeoutFlag) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(*timeoutFlag))
		if err != nil || d < 0 {
			return &exitCodeError{code: 2, err: fmt.Errorf("invalid --timeout %q", *timeoutFlag)}
		}
		timeout = d
	}
	if *cached && strings.TrimSpace(*acctID) == "" && filterMode != nil && *filterMode == state.IsolationNative {
		return &exitCodeError{code: 2, err: fmt.Errorf("cannot combine --cached with --mode native without --account")}
	}
	if *gravitasFlag {
		if strings.TrimSpace(*acctID) != "" {
			return &exitCodeError{code: 2, err: fmt.Errorf("cannot combine --gravitas with --account")}
		}
		if filterMode != nil && *filterMode == state.IsolationIsolated {
			return &exitCodeError{code: 2, err: fmt.Errorf("cannot combine --gravitas with --mode isolated")}
		}
		if filterProvider != "" && filterProvider != account.ProviderAgy {
			return &exitCodeError{code: 2, err: fmt.Errorf("cannot combine --gravitas with --provider %s (expected agy)", filterProvider)}
		}
	}

	opts := runtime.ProbeOptions{
		Timeout:       timeout,
		NoPersist:     *noPersist,
		IncludeModels: *includeModels,
	}

	var (
		obs   []quota.Observation
		modes map[string]string
		err   error
	)
	switch {
	case strings.TrimSpace(*acctID) != "":
		obs, modes, err = probeSingleAccount(ctx, *home, strings.TrimSpace(*acctID), filterProvider, filterMode, *cached, opts, runner, proxyCfg)
	case filterMode != nil && *filterMode == state.IsolationNative:
		var resolvedHome string
		resolvedHome, err = resolveRuntimeHome(*home)
		if err == nil {
			obs, modes, err = probeEphemeralNative(ctx, resolvedHome, filterProvider, opts, runner, proxyCfg)
		}
	default:
		obs, modes, err = probeHomeOrFallback(ctx, *home, filterProvider, filterMode, *cached, opts, runner, proxyCfg)
	}
	if err != nil {
		return err
	}
	if *gravitasFlag && (filterProvider == "" || filterProvider == account.ProviderAgy) {
		gObs, gModes := probeGravitasAccounts(ctx, gravitasProbeOptions{
			baseURL:   *gravitasURL,
			tokenFile: *gravitasTokenFile,
			timeout:   timeout,
		})
		if modes == nil {
			modes = make(map[string]string, len(gModes))
		}
		for k, v := range gModes {
			modes[k] = v
		}
		obs = append(obs, gObs...)
	}
	if obs == nil {
		obs = []quota.Observation{}
	}

	if *asJSON {
		if err := writeJSON(stdout, obs); err != nil {
			return err
		}
	} else {
		printProbeTable(stdout, obs, modes)
	}

	if *strict {
		bad := 0
		for _, o := range obs {
			if o.Availability == quota.AvailabilityError || o.Availability == quota.AvailabilityUnavailable {
				bad++
			}
		}
		if bad > 0 {
			return &exitCodeError{code: 1, err: fmt.Errorf("strict probe failed: %d account(s) error/unavailable", bad)}
		}
	}
	return nil
}

func resolveRuntimeHome(home string) (string, error) {
	if strings.TrimSpace(home) != "" {
		return home, nil
	}
	uHome, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(uHome, ".codices"), nil
}

func openProbeRuntime(ctx context.Context, home string, readOnly bool, runner quota.Runner, proxy account.ProxyConfig) (*runtime.Runtime, error) {
	cfg := runtime.DefaultConfig()
	cfg.HomeDir, cfg.ReadOnly, cfg.SkipStartupReconcile, cfg.QuotaRunner, cfg.Proxy = home, readOnly, readOnly, runner, proxy
	return runtime.Open(ctx, cfg)
}

func probeSingleAccount(ctx context.Context, home, acctID string, filterProvider account.Provider, filterMode *state.IsolationMode, cached bool, opts runtime.ProbeOptions, runner quota.Runner, proxy account.ProxyConfig) ([]quota.Observation, map[string]string, error) {
	resolvedHome, err := resolveRuntimeHome(home)
	if err != nil {
		return nil, nil, err
	}
	readOnly := cached || opts.NoPersist
	if readOnly {
		dbPath := filepath.Join(resolvedHome, "runtime.db")
		if _, err := os.Stat(dbPath); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, nil, fmt.Errorf("account %q not found", acctID)
			}
			return nil, nil, err
		}
	}
	rt, err := openProbeRuntime(ctx, resolvedHome, readOnly, runner, proxy)
	if err != nil {
		return nil, nil, err
	}
	defer closeRuntime(ctx, rt)

	accts, err := rt.ListAccounts(ctx, "")
	if err != nil {
		return nil, nil, err
	}
	modes := make(map[string]string)
	var target *account.Account
	for i := range accts {
		modes[accts[i].AccountID] = accts[i].Mode.String()
		if accts[i].AccountID == acctID {
			a := accts[i]
			target = &a
		}
	}
	if target == nil {
		return nil, nil, fmt.Errorf("account %q not found", acctID)
	}
	if filterProvider != "" && target.Provider != filterProvider {
		return nil, nil, fmt.Errorf("account %q has provider %s, requested %s", acctID, target.Provider, filterProvider)
	}
	if filterMode != nil && target.Mode != *filterMode {
		return nil, nil, fmt.Errorf("account %q has mode %s, requested %s", acctID, target.Mode.String(), filterMode.String())
	}

	if cached {
		if rt.DBUserVersion() < 2 {
			return []quota.Observation{}, modes, nil
		}
		snaps, err := rt.GetQuotaSnapshot(ctx, acctID)
		return snaps, modes, err
	}
	o, err := rt.ProbeAccount(ctx, acctID, opts)
	if err != nil {
		return nil, nil, err
	}
	return []quota.Observation{o}, modes, nil
}

func probeHomeOrFallback(ctx context.Context, home string, filterProvider account.Provider, filterMode *state.IsolationMode, cached bool, opts runtime.ProbeOptions, runner quota.Runner, proxy account.ProxyConfig) ([]quota.Observation, map[string]string, error) {
	resolvedHome, err := resolveRuntimeHome(home)
	if err != nil {
		return nil, nil, err
	}
	dbPath := filepath.Join(resolvedHome, "runtime.db")
	if _, err := os.Stat(dbPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if cached || (filterMode != nil && *filterMode == state.IsolationIsolated) {
				return []quota.Observation{}, map[string]string{}, nil
			}
			return probeEphemeralNative(ctx, resolvedHome, filterProvider, opts, runner, proxy)
		}
		return nil, nil, err
	}

	rt, err := openProbeRuntime(ctx, resolvedHome, cached || opts.NoPersist, runner, proxy)
	if err != nil {
		return nil, nil, err
	}
	defer closeRuntime(ctx, rt)

	accts, err := rt.ListAccounts(ctx, filterProvider)
	if err != nil {
		return nil, nil, err
	}
	modes := make(map[string]string, len(accts))
	filtered := make([]account.Account, 0, len(accts))
	for _, a := range accts {
		if filterMode != nil && a.Mode != *filterMode {
			continue
		}
		modes[a.AccountID] = a.Mode.String()
		filtered = append(filtered, a)
	}
	if len(filtered) == 0 {
		if cached || (filterMode != nil && *filterMode == state.IsolationIsolated) {
			return []quota.Observation{}, modes, nil
		}
		return probeEphemeralNative(ctx, resolvedHome, filterProvider, opts, runner, proxy)
	}

	if cached {
		if rt.DBUserVersion() < 2 {
			return []quota.Observation{}, modes, nil
		}
		var out []quota.Observation
		for _, a := range filtered {
			snaps, err := rt.GetQuotaSnapshot(ctx, a.AccountID)
			if err != nil {
				return nil, nil, err
			}
			out = append(out, snaps...)
		}
		return out, modes, nil
	}

	if filterProvider == "" && filterMode == nil {
		out, err := rt.ProbeAll(ctx, opts)
		return out, modes, err
	}
	out := make([]quota.Observation, len(filtered))
	errs := make([]error, len(filtered))
	done := make(chan struct{}, len(filtered))
	for i := range filtered {
		idx := i
		id := filtered[i].AccountID
		go func() {
			out[idx], errs[idx] = rt.ProbeAccount(ctx, id, opts)
			done <- struct{}{}
		}()
	}
	for range filtered {
		<-done
	}
	return out, modes, errors.Join(errs...)
}

func probeEphemeralNative(ctx context.Context, lockHome string, filterProvider account.Provider, opts runtime.ProbeOptions, runner quota.Runner, proxy account.ProxyConfig) ([]quota.Observation, map[string]string, error) {
	tmpDir, err := os.MkdirTemp("", "ianus-probe-ro-*")
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = tmpDir
	cfg.DBPath = ":memory:"
	cfg.AgyLockPath = filepath.Join(lockHome, "locks", "agy-auth.lock")
	cfg.SkipStartupReconcile = true
	cfg.QuotaRunner = runner
	cfg.Proxy = proxy
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	defer closeRuntime(ctx, rt)

	providers := allProbeProviders
	if filterProvider != "" {
		providers = []account.Provider{filterProvider}
	}
	modes := make(map[string]string, len(providers))
	for _, p := range providers {
		id := "native-" + string(p)
		if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
			RegisterRequest: account.RegisterRequest{
				AccountID: id,
				Provider:  p,
				Mode:      state.IsolationNative,
				AuthState: state.AuthUnknown,
			},
		}); err != nil {
			return nil, nil, err
		}
		modes[id] = state.IsolationNative.String()
	}

	opts.NoPersist = true
	out, err := rt.ProbeAll(ctx, opts)
	return out, modes, err
}
