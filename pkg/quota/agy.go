package quota

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/state"
)

var agyScrubKeys = []string{
	"GEMINI_API_KEY",
	"GOOGLE_API_KEY",
	"GOOGLE_GEMINI_BASE_URL",
}

func (p *Prober) probeAgy(ctx context.Context, req ProbeRequest) Observation {
	bin := p.AgyBinary
	if bin == "" {
		bin = "agy"
	}

	env := resolveBaseEnv(req)
	env = unsetEnvKeysAndPrefixes(env, agyScrubKeys, []string{"CLAY_"})
	env = setEnv(env, "NO_BROWSER", "1")
	env = setEnv(env, "GROK_NO_BROWSER", "1")
	env = setEnv(env, "BROWSER", "/usr/bin/true")

	if req.Account.Mode == state.IsolationIsolated {
		profileDir := resolveProfileDir(req)
		if profileDir == "" {
			obs := baseObservation(req, SourceCLIJSON)
			obs.Availability = AvailabilityUnconfigured
			obs.AccountStatus = &AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
			return obs
		}
		// Do not pass --gemini-dir/--app-data-dir to agy 1.6.5 usage/login --status/models
		// (verified live: rejected with rc=2); HOME=<profile_dir> + XDG_* is live-verified
		// to isolate state without host Keychain leakage.
		env = setEnv(env, "HOME", profileDir)
		env = setEnv(env, "XDG_CONFIG_HOME", filepath.Join(profileDir, "xdg", "config"))
		env = setEnv(env, "XDG_DATA_HOME", filepath.Join(profileDir, "xdg", "data"))
		env = setEnv(env, "XDG_CACHE_HOME", filepath.Join(profileDir, "xdg", "cache"))
		env = setEnv(env, "XDG_STATE_HOME", filepath.Join(profileDir, "xdg", "state"))
	} else {
		lockPath, err := p.resolveAgyLockPath(req)
		if err != nil {
			return p.errObservation(req, SourceCLIJSON, AvailabilityError, err)
		}
		unlock, err := AcquireSharedLock(ctx, lockPath)
		if err != nil {
			return p.errObservation(req, SourceCLIJSON, AvailabilityError, err)
		}
		defer unlock()
	}

	usageRes, err := p.runner().Run(ctx, RunSpec{
		Binary: bin,
		Args:   []string{"usage", "--json"},
		Env:    env,
	})
	if err != nil {
		avail := AvailabilityError
		if errors.Is(err, exec.ErrNotFound) {
			avail = AvailabilityUnavailable
		}
		return p.errObservation(req, SourceCLIJSON, avail, err)
	}

	if usageRes.ExitCode != 0 {
		combined := string(usageRes.Stderr) + "\n" + string(usageRes.Stdout)
		if isAgySignedOut(combined) {
			obs := baseObservation(req, SourceCLIJSON)
			obs.Availability = AvailabilityUnconfigured
			obs.AccountStatus = &AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
			return obs
		}
		obs := baseObservation(req, SourceCLIJSON)
		obs.Availability = AvailabilityError
		msg := firstNonEmpty(string(bytes.TrimSpace(usageRes.Stderr)), string(bytes.TrimSpace(usageRes.Stdout)))
		if msg == "" {
			msg = fmt.Sprintf("agy usage exited with code %d", usageRes.ExitCode)
		}
		obs.Error = p.sanitize(msg)
		return obs
	}

	windows, parseErr := ParseAgyUsage(usageRes.Stdout, req.LowBP)
	if parseErr != nil {
		if isAgySignedOut(string(usageRes.Stdout) + "\n" + string(usageRes.Stderr)) {
			obs := baseObservation(req, SourceCLIJSON)
			obs.Availability = AvailabilityUnconfigured
			obs.AccountStatus = &AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
			return obs
		}
		return p.errObservation(req, SourceCLIJSON, AvailabilityError, parseErr)
	}

	now := req.Now
	obs := baseObservation(req, SourceCLIJSON)
	obs.Availability = AvailabilityObserved
	obs.ObservedAt = &now
	obs.Windows = windows

	if statusRes, sErr := p.runner().Run(ctx, RunSpec{
		Binary: bin,
		Args:   []string{"login", "--status"},
		Env:    env,
	}); sErr == nil {
		if statusRes.ExitCode == 0 && len(bytes.TrimSpace(statusRes.Stdout)) > 0 {
			if st, pErr := ParseAgyLoginStatus(statusRes.Stdout); pErr == nil {
				obs.AccountStatus = st
			}
		} else if isAgySignedOut(string(statusRes.Stderr) + "\n" + string(statusRes.Stdout)) {
			obs.AccountStatus = &AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
		}
	}

	if req.IncludeModels {
		if modRes, mErr := p.runner().Run(ctx, RunSpec{
			Binary: bin,
			Args:   []string{"models"},
			Env:    env,
		}); mErr == nil && modRes.ExitCode == 0 && len(bytes.TrimSpace(modRes.Stdout)) > 0 {
			if models, pErr := ParseAgyModels(modRes.Stdout); pErr == nil {
				obs.Models = models
			}
		}
	}
	return obs
}

func (p *Prober) resolveAgyLockPath(req ProbeRequest) (string, error) {
	if req.LockPath != "" {
		return req.LockPath, nil
	}
	if p.HomeRoot != "" {
		return filepath.Join(p.HomeRoot, "locks", "agy-auth.lock"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("quota: resolve home dir for agy lock: %w", err)
	}
	return filepath.Join(home, ".codices", "locks", "agy-auth.lock"), nil
}

func isAgySignedOut(text string) bool {
	low := strings.ToLower(text)
	return strings.Contains(low, "not signed in") || strings.Contains(low, "please sign in")
}
