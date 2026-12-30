package quota

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const maxGrokAuthBytes = 1 << 20

func (p *Prober) probeGrok(ctx context.Context, req ProbeRequest) Observation {
	env := resolveBaseEnv(req)

	// Mandatory auth-presence guard BEFORE any subprocess spawn (prevents browser OAuth popup).
	if !hasValidGrokAuth(req, env) {
		obs := baseObservation(req, SourceCLIJSON)
		obs.Availability = AvailabilityUnconfigured
		obs.AccountStatus = &AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
		return obs
	}

	env = setEnv(env, "NO_BROWSER", "1")
	env = setEnv(env, "GROK_NO_BROWSER", "1")
	env = setEnv(env, "BROWSER", "/usr/bin/true")

	baseArgs := []string{"--no-auto-update"}
	if req.GrokLeaderSock != "" {
		if err := account.ValidateGrokSocketPath(req.GrokLeaderSock); err != nil {
			return p.errObservation(req, SourceCLIJSON, AvailabilityError, err)
		}
		baseArgs = append(baseArgs, "--leader-socket", req.GrokLeaderSock)
	}

	bin := p.GrokBinary
	if bin == "" {
		bin = "grok"
	}

	usageArgs := append(append([]string(nil), baseArgs...), "usage", "--json")
	usageRes, err := p.runner().Run(ctx, RunSpec{
		Binary: bin,
		Args:   usageArgs,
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
		obs := baseObservation(req, SourceCLIJSON)
		obs.Availability = AvailabilityError
		msg := firstNonEmpty(string(bytes.TrimSpace(usageRes.Stderr)), string(bytes.TrimSpace(usageRes.Stdout)))
		if msg == "" {
			msg = fmt.Sprintf("grok usage exited with code %d", usageRes.ExitCode)
		}
		obs.Error = p.sanitize(msg)
		return obs
	}

	usage, parseErr := ParseGrokUsage(usageRes.Stdout, req.LowBP)
	if parseErr != nil {
		return p.errObservation(req, SourceCLIJSON, AvailabilityUnavailable, parseErr)
	}

	now := req.Now
	obs := baseObservation(req, SourceCLIJSON)
	obs.Availability = AvailabilityObserved
	obs.ObservedAt = &now
	obs.Windows = usage.Windows
	obs.AccountStatus = &AccountStatusSnapshot{
		AuthState: state.AuthUnknown,
		PlanType:  usage.PlanType,
	}
	if usage.PartialFailure != nil {
		obs.Error = p.sanitize(*usage.PartialFailure)
	}

	whoamiArgs := append(append([]string(nil), baseArgs...), "whoami", "--format", "json")
	if whoRes, wErr := p.runner().Run(ctx, RunSpec{
		Binary: bin,
		Args:   whoamiArgs,
		Env:    env,
	}); wErr == nil && whoRes.ExitCode == 0 && len(bytes.TrimSpace(whoRes.Stdout)) > 0 {
		if st, sErr := ParseGrokWhoami(whoRes.Stdout); sErr == nil {
			st.PlanType = obs.AccountStatus.PlanType
			obs.AccountStatus = st
		}
	}
	return obs
}

func hasValidGrokAuth(req ProbeRequest, env []string) bool {
	for _, candidate := range grokAuthCandidates(req, env) {
		if validGrokAuthFile(candidate) {
			return true
		}
	}
	return false
}

func grokAuthCandidates(req ProbeRequest, env []string) []string {
	var candidates []string
	addUnique := func(path string) {
		if path == "" {
			return
		}
		clean := filepath.Clean(path)
		for _, existing := range candidates {
			if existing == clean {
				return
			}
		}
		candidates = append(candidates, clean)
	}

	if req.Account.Mode == state.IsolationIsolated {
		profileDir := resolveProfileDir(req)
		if profileDir == "" {
			return nil
		}
		var vendorHome string
		if req.Profile != nil && req.Profile.VendorHome != "" {
			vendorHome = req.Profile.VendorHome
		}
		inIsolatedBounds := func(p string) bool {
			if isWithinDir(p, profileDir) {
				return true
			}
			return vendorHome != "" && isWithinDir(p, vendorHome)
		}
		if v, ok := getEnv(env, "GROK_AUTH_PATH"); ok && v != "" && inIsolatedBounds(v) {
			addUnique(v)
		}
		if v, ok := getEnv(env, "GROK_HOME"); ok && v != "" && inIsolatedBounds(v) {
			addUnique(filepath.Join(v, "auth.json"))
		}
		if vendorHome != "" {
			addUnique(filepath.Join(vendorHome, "auth.json"))
		}
		addUnique(filepath.Join(profileDir, "grok_home", "auth.json"))
		addUnique(filepath.Join(profileDir, ".grok", "auth.json"))
		addUnique(filepath.Join(profileDir, "home", ".grok", "auth.json"))
		return candidates
	}

	if req.Env != nil {
		if v, ok := getEnv(req.Env, "GROK_AUTH_PATH"); ok && v != "" {
			addUnique(v)
		}
		if v, ok := getEnv(req.Env, "GROK_HOME"); ok && v != "" {
			addUnique(filepath.Join(v, "auth.json"))
		}
		if v, ok := getEnv(req.Env, "HOME"); ok && v != "" {
			addUnique(filepath.Join(v, ".grok", "auth.json"))
		}
		return candidates
	}

	if v := os.Getenv("GROK_AUTH_PATH"); v != "" {
		addUnique(v)
	}
	if v := os.Getenv("GROK_HOME"); v != "" {
		addUnique(filepath.Join(v, "auth.json"))
	}
	home := os.Getenv("HOME")
	if home == "" {
		if h, err := os.UserHomeDir(); err == nil {
			home = h
		}
	}
	if home != "" {
		addUnique(filepath.Join(home, ".grok", "auth.json"))
	}
	return candidates
}

func isWithinDir(path, dir string) bool {
	if path == "" || dir == "" {
		return false
	}
	rel, err := filepath.Rel(filepath.Clean(dir), filepath.Clean(path))
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func validGrokAuthFile(path string) bool {
	data, err := ReadRegularFileNoFollow(path, maxGrokAuthBytes)
	if err != nil || len(bytes.TrimSpace(data)) == 0 {
		return false
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || len(obj) == 0 {
		return false
	}
	if dictHasAuthToken(obj) {
		return true
	}
	for _, raw := range obj {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			continue
		}
		var entry map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &entry); err == nil && dictHasAuthToken(entry) {
			return true
		}
	}
	return false
}

func dictHasAuthToken(m map[string]json.RawMessage) bool {
	for _, key := range []string{"key", "refresh_token", "access_token"} {
		if raw, ok := m[key]; ok {
			if s := StrictString(raw); s != nil {
				return true
			}
		}
	}
	return false
}
