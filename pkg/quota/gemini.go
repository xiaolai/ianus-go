package quota

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func (p *Prober) probeGemini(ctx context.Context, req ProbeRequest) Observation {
	if req.UsePlugin {
		if pl, ok := p.Plugin(account.ProviderGemini); ok {
			plObs, err := p.invokePlugin(ctx, pl, req)
			if err != nil && plObs.Error == "" {
				plObs.Error = p.sanitize(err.Error())
			}
			return plObs
		}
	}

	bin := p.GeminiBinary
	if bin == "" {
		bin = "gemini"
	}

	env := resolveBaseEnv(req)
	env = setEnv(env, "NO_BROWSER", "1")
	env = setEnv(env, "BROWSER", "/usr/bin/true")
	if req.Account.Mode == state.IsolationIsolated {
		dir := resolveProfileDir(req)
		if dir != "" {
			geminiHome := filepath.Join(dir, "gemini_home")
			if req.Profile != nil && req.Profile.VendorHome != "" {
				geminiHome = req.Profile.VendorHome
			}
			env = setEnv(env, "GEMINI_CLI_HOME", geminiHome)
		}
	}

	res, err := p.runner().Run(ctx, RunSpec{
		Binary: bin,
		Args:   []string{"--version"},
		Env:    env,
	})
	if err != nil {
		avail := AvailabilityError
		if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
			avail = AvailabilityUnavailable
		}
		return p.errObservation(req, SourceCLIJSON, avail, err)
	}
	if res.ExitCode != 0 {
		msg := firstNonEmpty(string(bytes.TrimSpace(res.Stderr)), string(bytes.TrimSpace(res.Stdout)))
		if msg == "" {
			msg = fmt.Sprintf("gemini exited with code %d", res.ExitCode)
		}
		return p.errObservation(req, SourceCLIJSON, AvailabilityError, errors.New(msg))
	}

	return p.errObservation(req, SourceCLIJSON, AvailabilityUnsupported, errors.New("gemini CLI does not expose read-only quota telemetry"))
}
