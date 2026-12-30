package quota

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func (p *Prober) probeClaude(ctx context.Context, req ProbeRequest) Observation {
	bin := p.ClaudeBinary
	if bin == "" {
		bin = "claude"
	}

	env := resolveBaseEnv(req)
	if req.Account.Mode == state.IsolationIsolated {
		dir := resolveProfileDir(req)
		if dir != "" {
			cfgDir := filepath.Join(dir, "claude_config")
			if req.Profile != nil && req.Profile.VendorHome != "" {
				cfgDir = req.Profile.VendorHome
			}
			env = setEnv(env, "CLAUDE_CONFIG_DIR", cfgDir)
		}
	}

	res, err := p.runner().Run(ctx, RunSpec{
		Binary: bin,
		Args:   []string{"auth", "status", "--json"},
		Env:    env,
	})
	var obs Observation
	if err != nil {
		avail := AvailabilityError
		if errors.Is(err, exec.ErrNotFound) {
			avail = AvailabilityUnavailable
		}
		obs = p.errObservation(req, SourceCLIJSON, avail, err)
	} else if len(bytes.TrimSpace(res.Stdout)) > 0 {
		// Decode stdout JSON even when exitCode == 1 (live-verified logged-out behavior).
		status, parseErr := ParseClaudeAuthStatus(res.Stdout)
		if parseErr != nil {
			obs = p.errObservation(req, SourceCLIJSON, AvailabilityError, parseErr)
		} else {
			now := req.Now
			obs = baseObservation(req, SourceCLIJSON)
			obs.Availability = AvailabilityObserved
			obs.ObservedAt = &now
			obs.AccountStatus = status
		}
	} else {
		obs = baseObservation(req, SourceCLIJSON)
		obs.Availability = AvailabilityError
		msg := string(bytes.TrimSpace(res.Stderr))
		if msg == "" {
			msg = fmt.Sprintf("claude auth status exited with code %d", res.ExitCode)
		}
		obs.Error = p.sanitize(msg)
	}

	if req.UsePlugin {
		if pl, ok := p.Plugin(account.ProviderClaude); ok {
			plObs, plErr := p.invokePlugin(ctx, pl, req)
			obs = mergeClaudePlugin(obs, plObs, plErr, req.Account.IdentityDigest, p.sanitize)
		}
	}
	return obs
}

func mergeClaudePlugin(cliObs, plObs Observation, plErr error, expectedDigest string, sanitize func(string) string) Observation {
	var pluginDigest string
	if plObs.AccountStatus != nil {
		pluginDigest = plObs.AccountStatus.IdentityDigest
	}
	var cliDigest string
	if cliObs.AccountStatus != nil {
		cliDigest = cliObs.AccountStatus.IdentityDigest
	}
	if pluginDigest != "" && ((expectedDigest != "" && pluginDigest != expectedDigest) || (cliDigest != "" && pluginDigest != cliDigest)) {
		mismatch := cliObs
		mismatch.Availability = AvailabilityError
		mismatch.Error = sanitize("plugin identity digest mismatch")
		mismatch.Windows = []QuotaWindow{}
		mismatch.Balance = nil
		return mismatch
	}

	if plObs.AccountStatus != nil && plObs.AccountStatus.AuthState == state.AuthExpired {
		if cliObs.AccountStatus == nil {
			cliObs.AccountStatus = plObs.AccountStatus
		} else {
			cliObs.AccountStatus.AuthState = state.AuthExpired
		}
		if plObs.Error != "" {
			cliObs.Error = sanitize(plObs.Error)
		}
		return cliObs
	}
	if plErr != nil || plObs.Availability != AvailabilityObserved {
		if cliObs.Error == "" && plObs.Error != "" {
			cliObs.Error = sanitize(plObs.Error)
		}
		return cliObs
	}
	if cliObs.Availability != AvailabilityObserved {
		return plObs
	}

	merged := cliObs
	merged.Source = SourcePluginHTTP
	if len(plObs.Windows) > 0 {
		merged.Windows = plObs.Windows
	}
	if plObs.Balance != nil {
		merged.Balance = plObs.Balance
	}
	if plObs.ObservedAt != nil {
		merged.ObservedAt = plObs.ObservedAt
	}
	if plObs.AccountStatus != nil {
		if merged.AccountStatus == nil {
			merged.AccountStatus = plObs.AccountStatus
		} else {
			if plObs.AccountStatus.IdentityDigest != "" {
				merged.AccountStatus.IdentityDigest = plObs.AccountStatus.IdentityDigest
			}
			if plObs.AccountStatus.PlanType != nil {
				merged.AccountStatus.PlanType = plObs.AccountStatus.PlanType
			}
			if plObs.AccountStatus.OrgType != nil {
				if merged.AccountStatus.OrgType == nil || *merged.AccountStatus.OrgType != *plObs.AccountStatus.OrgType {
					merged.AccountStatus.RateLimitTier = nil
				}
				merged.AccountStatus.OrgType = plObs.AccountStatus.OrgType
			}
			if plObs.AccountStatus.RateLimitTier != nil {
				merged.AccountStatus.RateLimitTier = plObs.AccountStatus.RateLimitTier
			}
			if merged.AccountStatus.AuthState == state.AuthUnknown && plObs.AccountStatus.AuthState != state.AuthUnknown {
				merged.AccountStatus.AuthState = plObs.AccountStatus.AuthState
			}
		}
	}
	return merged
}
