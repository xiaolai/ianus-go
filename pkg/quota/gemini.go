package quota

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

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
		env = preserveGeminiMiseEnv(bin, env)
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

func preserveGeminiMiseEnv(bin string, env []string) []string {
	absBin := bin
	if !filepath.IsAbs(absBin) {
		if found, err := exec.LookPath(bin); err == nil {
			absBin = found
		}
	}
	link, linkErr := os.Readlink(absBin)
	dir := filepath.Dir(absBin)
	isMise := (linkErr == nil && filepath.Base(link) == "mise") ||
		(filepath.Base(dir) == "shims" && filepath.Base(filepath.Dir(dir)) == "mise")
	if !isMise {
		return env
	}
	hostHome, _ := os.UserHomeDir()
	setIfUnset := func(k, v string) {
		if v == "" {
			return
		}
		if cur, ok := getEnv(env, k); !ok || strings.TrimSpace(cur) == "" {
			env = setEnv(env, k, v)
		}
	}
	dataDir := strings.TrimSpace(os.Getenv("MISE_DATA_DIR"))
	if dataDir == "" {
		dataDir = filepath.Dir(dir)
	}
	setIfUnset("MISE_DATA_DIR", dataDir)
	for _, pair := range [][3]string{
		{"MISE_CONFIG_DIR", "XDG_CONFIG_HOME", ".config"},
		{"MISE_STATE_DIR", "XDG_STATE_HOME", filepath.Join(".local", "state")},
	} {
		val := strings.TrimSpace(os.Getenv(pair[0]))
		if val == "" {
			if base := strings.TrimSpace(os.Getenv(pair[1])); base != "" {
				val = filepath.Join(base, "mise")
			} else if hostHome != "" {
				val = filepath.Join(hostHome, pair[2], "mise")
			}
		}
		setIfUnset(pair[0], val)
	}
	cacheDir := strings.TrimSpace(os.Getenv("MISE_CACHE_DIR"))
	if cacheDir == "" && hostHome != "" {
		if runtime.GOOS == "darwin" {
			macCache := filepath.Join(hostHome, "Library", "Caches", "mise")
			if _, err := os.Stat(macCache); err == nil {
				cacheDir = macCache
			}
		}
		if cacheDir == "" {
			if base := strings.TrimSpace(os.Getenv("XDG_CACHE_HOME")); base != "" {
				cacheDir = filepath.Join(base, "mise")
			} else {
				cacheDir = filepath.Join(hostHome, ".cache", "mise")
			}
		}
	}
	setIfUnset("MISE_CACHE_DIR", cacheDir)
	return env
}
