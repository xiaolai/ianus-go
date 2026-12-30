package quota

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type fakeRunner struct {
	fn func(ctx context.Context, spec RunSpec) (RunResult, error)
}

func (f fakeRunner) Run(ctx context.Context, spec RunSpec) (RunResult, error) {
	return f.fn(ctx, spec)
}

func envValue(env []string, key string) (string, bool) {
	prefix := key + "="
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			return strings.TrimPrefix(entry, prefix), true
		}
	}
	return "", false
}

func TestExecRunner_EnvScrubBoundsAndProcessGroupKill(t *testing.T) {
	t.Setenv("IANUS_SECRET_PARENT_CANARY", "do-not-leak-me")
	r := ExecRunner{}

	// Nil env must NOT inherit os.Environ().
	res, err := r.Run(context.Background(), RunSpec{
		Binary: os.Args[0],
		Args:   []string{"-test.run=TestQuotaHelperProcess"},
		Env:    []string{"GO_WANT_QUOTA_HELPER=envcheck"},
	})
	if err != nil {
		t.Fatalf("envcheck failed: %v", err)
	}
	if strings.Contains(string(res.Stdout), "do-not-leak-me") {
		t.Fatalf("parent env leaked into child: %q", res.Stdout)
	}

	// Huge single line must truncate at MaxOutput without panicking.
	res, err = r.Run(context.Background(), RunSpec{
		Binary:    os.Args[0],
		Args:      []string{"-test.run=TestQuotaHelperProcess"},
		Env:       []string{"GO_WANT_QUOTA_HELPER=hugeline"},
		MaxOutput: 1024,
	})
	if err != nil {
		t.Fatalf("hugeline failed: %v", err)
	}
	if !res.StdoutTruncated || len(res.Stdout) != 1024 {
		t.Fatalf("expected truncated 1024 bytes, got len=%d truncated=%v", len(res.Stdout), res.StdoutTruncated)
	}

	// Exit code 1 returns ExitCode=1 with err=nil so claude auth status --json decodes.
	res, err = r.Run(context.Background(), RunSpec{
		Binary: os.Args[0],
		Args:   []string{"-test.run=TestQuotaHelperProcess"},
		Env:    []string{"GO_WANT_QUOTA_HELPER=exit1json"},
	})
	if err != nil {
		t.Fatalf("exit1json returned unexpected err: %v", err)
	}
	if res.ExitCode != 1 || !strings.Contains(string(res.Stdout), `"loggedIn":false`) {
		t.Fatalf("exit1json = (rc=%d, out=%q)", res.ExitCode, res.Stdout)
	}

	// Timeout triggers -pgid termination cleanly.
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = r.Run(ctx, RunSpec{
		Binary:    os.Args[0],
		Args:      []string{"-test.run=TestQuotaHelperProcess"},
		Env:       []string{"GO_WANT_QUOTA_HELPER=sleep"},
		KillGrace: 100 * time.Millisecond,
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("sleep err = %v, want DeadlineExceeded", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("timeout kill took too long: %v", time.Since(start))
	}
}

func TestExecRunner_KillsSIGTERMStubbornGrandchildAfterLeaderExits(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "grandchild.pid")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var grandchildPID int
	defer func() {
		if grandchildPID > 0 {
			_ = syscall.Kill(grandchildPID, syscall.SIGKILL)
		}
	}()

	type runOutcome struct {
		err     error
		elapsed time.Duration
	}
	done := make(chan runOutcome, 1)
	start := time.Now()
	go func() {
		_, rErr := (ExecRunner{}).Run(ctx, RunSpec{
			Binary: os.Args[0],
			Args:   []string{"-test.run=TestQuotaHelperProcess"},
			Env: []string{
				"GO_WANT_QUOTA_HELPER=spawn_stubborn_grandchild",
				"PID_FILE=" + pidFile,
			},
			KillGrace: 80 * time.Millisecond,
		})
		done <- runOutcome{err: rErr, elapsed: time.Since(start)}
	}()

	waitDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(waitDeadline) {
		raw, err := os.ReadFile(pidFile) //nolint:gosec // G304: test temp pid file
		if err == nil {
			if p, pErr := strconv.Atoi(strings.TrimSpace(string(raw))); pErr == nil && p > 0 {
				grandchildPID = p
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if grandchildPID <= 0 {
		t.Fatal("timed out waiting for stubborn grandchild PID")
	}

	cancel()

	var out runOutcome
	select {
	case out = <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("ExecRunner.Run hung waiting on stubborn grandchild")
	}
	if !errors.Is(out.err, context.Canceled) {
		t.Fatalf("Run err = %v, want context.Canceled", out.err)
	}

	dead := false
	reapDeadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(reapDeadline) {
		if errors.Is(syscall.Kill(grandchildPID, 0), syscall.ESRCH) {
			dead = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !dead {
		t.Fatalf("stubborn grandchild PID %d survived group SIGKILL", grandchildPID)
	}
}

func TestProbeAll_IndependentTimeoutIsolation(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	grokAuth := filepath.Join(dir, "grok_auth.json")
	if err := os.WriteFile(grokAuth, []byte(`{"xai":{"access_token":"tok"}}`), 0o600); err != nil {
		t.Fatalf("write grok auth: %v", err)
	}

	codexDone := make(chan time.Time, 1)
	p := &Prober{
		Clock:    func() time.Time { return now },
		HomeRoot: dir,
		WarmCodexProbe: func(_ context.Context, _ string) (CodexWarmPayload, bool, error) {
			codexDone <- time.Now()
			return CodexWarmPayload{
				AccountReadJSON: []byte(`{"account":{"type":"chatgpt","email":"alice@example.com","planType":"pro"}}`),
				RateLimitsJSON:  []byte(`{"rateLimits":{"primary":{"usedPercent":25,"windowDurationMins":300,"resetsAt":1800000000}}}`),
			}, true, nil
		},
		Runner: fakeRunner{fn: func(ctx context.Context, spec RunSpec) (RunResult, error) {
			<-ctx.Done()
			return RunResult{ExitCode: -1}, ctx.Err()
		}},
	}

	start := time.Now()
	obs := p.ProbeAll(context.Background(), []ProbeRequest{
		{
			Account: account.Account{AccountID: "grok-slow", Provider: account.ProviderGrok, Mode: state.IsolationNative, Generation: 1},
			Timeout: 120 * time.Millisecond,
			Env:     []string{"GROK_AUTH_PATH=" + grokAuth, "HOME=" + dir},
		},
		{
			Account: account.Account{AccountID: "codex-fast", Provider: account.ProviderCodex, Mode: state.IsolationNative, Generation: 1},
			Timeout: 5 * time.Second,
		},
	})
	if len(obs) != 2 {
		t.Fatalf("len(obs) = %d, want 2", len(obs))
	}
	if obs[0].Availability != AvailabilityError || obs[0].Cooldown == nil || obs[0].Cooldown.Kind != CooldownTimeout {
		t.Fatalf("grok obs = %+v, want error with timeout cooldown", obs[0])
	}
	if obs[1].Availability != AvailabilityObserved || obs[1].Source != SourceWarmRPC {
		t.Fatalf("codex obs = %+v, want observed warm_rpc", obs[1])
	}
	fastAt := <-codexDone
	if fastAt.Sub(start) > 80*time.Millisecond {
		t.Fatalf("codex waited on slow grok: %v", fastAt.Sub(start))
	}
}

func TestGrok_AuthGuardPreventsSpawn(t *testing.T) {
	dir := t.TempDir()
	var spawns atomic.Int32
	p := &Prober{
		HomeRoot: dir,
		Runner: fakeRunner{fn: func(_ context.Context, _ RunSpec) (RunResult, error) {
			spawns.Add(1)
			return RunResult{}, nil
		}},
	}

	// Missing auth.json
	obs := p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "g1", Provider: account.ProviderGrok, Mode: state.IsolationIsolated, ProfileDir: filepath.Join(dir, "missing"), Generation: 1},
	})
	if obs.Availability != AvailabilityUnconfigured || obs.AccountStatus == nil || obs.AccountStatus.AuthState != state.AuthLoggedOut {
		t.Fatalf("missing auth obs = %+v", obs)
	}

	// Empty JSON object
	emptyDir := filepath.Join(dir, "empty")
	_ = os.MkdirAll(filepath.Join(emptyDir, "grok_home"), 0o700)
	_ = os.WriteFile(filepath.Join(emptyDir, "grok_home", "auth.json"), []byte(`{}`), 0o600)
	obs = p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "g2", Provider: account.ProviderGrok, Mode: state.IsolationIsolated, ProfileDir: emptyDir, Generation: 1},
	})
	if obs.Availability != AvailabilityUnconfigured {
		t.Fatalf("empty auth obs = %+v", obs)
	}

	// Symlink auth.json
	symDir := filepath.Join(dir, "sym")
	_ = os.MkdirAll(filepath.Join(symDir, "grok_home"), 0o700)
	realAuth := filepath.Join(dir, "real_auth.json")
	_ = os.WriteFile(realAuth, []byte(`{"xai":{"access_token":"secret"}}`), 0o600)
	if err := os.Symlink(realAuth, filepath.Join(symDir, "grok_home", "auth.json")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	obs = p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "g3", Provider: account.ProviderGrok, Mode: state.IsolationIsolated, ProfileDir: symDir, Generation: 1},
	})
	if obs.Availability != AvailabilityUnconfigured {
		t.Fatalf("symlink auth obs = %+v", obs)
	}
	if spawns.Load() != 0 {
		t.Fatalf("grok spawned %d times despite invalid auth.json", spawns.Load())
	}

	// Valid flat auth dict spawns with NO_BROWSER hardening and parses usage + whoami without raw email leak.
	goodDir := filepath.Join(dir, "good")
	_ = os.MkdirAll(filepath.Join(goodDir, "grok_home"), 0o700)
	_ = os.WriteFile(filepath.Join(goodDir, "grok_home", "auth.json"), []byte(`{"refresh_token":"rt-abc"}`), 0o600)
	var seenEnv []string
	p.Runner = fakeRunner{fn: func(_ context.Context, spec RunSpec) (RunResult, error) {
		spawns.Add(1)
		seenEnv = spec.Env
		joined := strings.Join(spec.Args, " ")
		if strings.Contains(joined, "usage --json") {
			return RunResult{Stdout: []byte(`{"status":"ok","plan":"super","period":"weekly","usedPercent":40,"resetsAt":"2026-12-31T00:00:00Z"}`)}, nil
		}
		if strings.Contains(joined, "whoami --format json") {
			return RunResult{Stdout: []byte(`{"isAuthenticated":true,"userInfo":{"email":"secret-user@example.com"}}`)}, nil
		}
		return RunResult{ExitCode: 1}, nil
	}}
	obs = p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "g4", Provider: account.ProviderGrok, Mode: state.IsolationIsolated, ProfileDir: goodDir, Generation: 2},
	})
	if obs.Availability != AvailabilityObserved || len(obs.Windows) != 1 || obs.Windows[0].RemainingPct == nil || *obs.Windows[0].RemainingPct != 60 {
		t.Fatalf("valid grok obs = %+v", obs)
	}
	if v, _ := envValue(seenEnv, "NO_BROWSER"); v != "1" {
		t.Fatalf("NO_BROWSER missing: %v", seenEnv)
	}
	if v, _ := envValue(seenEnv, "GROK_NO_BROWSER"); v != "1" {
		t.Fatalf("GROK_NO_BROWSER missing: %v", seenEnv)
	}
	if v, _ := envValue(seenEnv, "BROWSER"); v != "/usr/bin/true" {
		t.Fatalf("BROWSER missing: %v", seenEnv)
	}
	rawJSON, _ := json.Marshal(obs)
	if strings.Contains(string(rawJSON), "secret-user@example.com") {
		t.Fatalf("raw email leaked in grok obs: %s", rawJSON)
	}
	if obs.AccountStatus == nil || obs.AccountStatus.IdentityDigest != account.IdentityDigest(account.ProviderGrok, "secret-user@example.com") {
		t.Fatalf("unexpected identity digest: %+v", obs.AccountStatus)
	}

	// Structured partialFailure must emit safe summary without leaking raw JSON/userId into Observation.Error.
	p.Runner = fakeRunner{fn: func(_ context.Context, spec RunSpec) (RunResult, error) {
		if strings.Contains(strings.Join(spec.Args, " "), "usage --json") {
			return RunResult{Stdout: []byte(`{"partialFailure":{"userId":"user-123","message":"usage unavailable"}}`)}, nil
		}
		return RunResult{ExitCode: 1}, nil
	}}
	obs = p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "g5", Provider: account.ProviderGrok, Mode: state.IsolationIsolated, ProfileDir: goodDir, Generation: 1},
	})
	if obs.Error != "grok usage partial failure" || strings.Contains(obs.Error, "user-123") {
		t.Fatalf("grok obs.Error leaked structured partialFailure: %q", obs.Error)
	}
}

func TestAgy_IsolatedHomeAndNoGeminiDir(t *testing.T) {
	dir := t.TempDir()
	profileDir := filepath.Join(dir, "agy-iso")
	var gotArgs []string
	var gotEnv []string

	p := &Prober{
		HomeRoot: dir,
		Runner: fakeRunner{fn: func(_ context.Context, spec RunSpec) (RunResult, error) {
			gotArgs = spec.Args
			gotEnv = spec.Env
			return RunResult{ExitCode: 1, Stderr: []byte("Error: not signed in\n")}, nil
		}},
	}

	obs := p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "a1", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, ProfileDir: profileDir, Generation: 1},
		Env:     []string{"HOME=/Users/realhost", "GEMINI_API_KEY=bad", "GOOGLE_API_KEY=bad", "GOOGLE_GEMINI_BASE_URL=https://x", "CLAY_TOKEN=bad", "PATH=/usr/bin"},
	})
	if obs.Availability != AvailabilityUnconfigured || obs.AccountStatus == nil || obs.AccountStatus.AuthState != state.AuthLoggedOut {
		t.Fatalf("signed-out isolated agy obs = %+v", obs)
	}
	for _, a := range gotArgs {
		if a == "--gemini-dir" {
			t.Fatalf("agy isolated mode must never pass --gemini-dir: %v", gotArgs)
		}
	}
	if v, _ := envValue(gotEnv, "HOME"); v != profileDir {
		t.Fatalf("HOME = %q, want %q", v, profileDir)
	}
	if v, _ := envValue(gotEnv, "XDG_CONFIG_HOME"); v != filepath.Join(profileDir, "xdg", "config") {
		t.Fatalf("XDG_CONFIG_HOME = %q", v)
	}
	if v, _ := envValue(gotEnv, "XDG_DATA_HOME"); v != filepath.Join(profileDir, "xdg", "data") {
		t.Fatalf("XDG_DATA_HOME = %q", v)
	}
	if v, _ := envValue(gotEnv, "XDG_CACHE_HOME"); v != filepath.Join(profileDir, "xdg", "cache") {
		t.Fatalf("XDG_CACHE_HOME = %q", v)
	}
	if v, _ := envValue(gotEnv, "XDG_STATE_HOME"); v != filepath.Join(profileDir, "xdg", "state") {
		t.Fatalf("XDG_STATE_HOME = %q", v)
	}
	for _, bad := range []string{"GEMINI_API_KEY", "GOOGLE_API_KEY", "GOOGLE_GEMINI_BASE_URL", "CLAY_TOKEN"} {
		if _, ok := envValue(gotEnv, bad); ok {
			t.Fatalf("env key %s was not scrubbed: %v", bad, gotEnv)
		}
	}
	if v, _ := envValue(gotEnv, "NO_BROWSER"); v != "1" {
		t.Fatalf("NO_BROWSER missing in agy env: %v", gotEnv)
	}
	if v, _ := envValue(gotEnv, "GROK_NO_BROWSER"); v != "1" {
		t.Fatalf("GROK_NO_BROWSER missing in agy env: %v", gotEnv)
	}
	if v, _ := envValue(gotEnv, "BROWSER"); v != "/usr/bin/true" {
		t.Fatalf("BROWSER missing in agy env: %v", gotEnv)
	}
}

func TestClaude_ExitCodeOneDecodesLoggedOutJSON(t *testing.T) {
	p := &Prober{
		Runner: fakeRunner{fn: func(_ context.Context, spec RunSpec) (RunResult, error) {
			return RunResult{
				ExitCode: 1,
				Stdout:   []byte(`{"loggedIn":false,"authMethod":"none","apiProvider":"firstParty"}`),
			}, nil
		}},
	}
	obs := p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "c1", Provider: account.ProviderClaude, Mode: state.IsolationNative, Generation: 1},
	})
	if obs.Availability != AvailabilityObserved {
		t.Fatalf("availability = %q, want observed", obs.Availability)
	}
	if obs.AccountStatus == nil || obs.AccountStatus.AuthState != state.AuthLoggedOut || obs.AccountStatus.PlanType != nil {
		t.Fatalf("account status = %+v, want logged_out + nil PlanType", obs.AccountStatus)
	}
}

func TestClaude_OptInPluginEnrichment(t *testing.T) {
	rem := 72.0
	used := 28.0
	p := &Prober{
		Runner: fakeRunner{fn: func(_ context.Context, _ RunSpec) (RunResult, error) {
			return RunResult{ExitCode: 0, Stdout: []byte(`{"loggedIn":true,"authMethod":"claude.ai"}`)}, nil
		}},
	}
	p.RegisterPlugin(account.ProviderClaude, stubPlugin{fn: func(_ context.Context, req ProbeRequest) (Observation, error) {
		return Observation{
			AccountID:    req.Account.AccountID,
			Provider:     account.ProviderClaude,
			Source:       SourcePluginHTTP,
			Availability: AvailabilityObserved,
			Windows:      []QuotaWindow{{ID: "5h", Label: "5-hour", RemainingPct: &rem, UsedPct: &used, Status: WindowAvailable}},
		}, nil
	}})

	// Disabled by default when UsePlugin is false.
	obs := p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{AccountID: "c1", Provider: account.ProviderClaude, Mode: state.IsolationNative, Generation: 1},
	})
	if len(obs.Windows) != 0 || obs.Source != SourceCLIJSON {
		t.Fatalf("plugin should not run without UsePlugin: %+v", obs)
	}

	// Enriches when opted in.
	obs = p.Probe(context.Background(), ProbeRequest{
		Account:   account.Account{AccountID: "c1", Provider: account.ProviderClaude, Mode: state.IsolationNative, Generation: 1},
		UsePlugin: true,
	})
	if obs.Source != SourcePluginHTTP || len(obs.Windows) != 1 || *obs.Windows[0].RemainingPct != 72 {
		t.Fatalf("expected plugin enrichment, got %+v", obs)
	}
}

func TestClaude_PluginIdentityMismatchFailsClosed(t *testing.T) {
	digestA := account.IdentityDigest(account.ProviderClaude, "alice@example.com")
	digestB := account.IdentityDigest(account.ProviderClaude, "bob@example.com")
	rem := 88.0
	used := 12.0
	bal := 50.0

	p := &Prober{
		Runner: fakeRunner{fn: func(_ context.Context, _ RunSpec) (RunResult, error) {
			return RunResult{ExitCode: 0, Stdout: []byte(`{"loggedIn":true,"email":"alice@example.com","authMethod":"claude.ai"}`)}, nil
		}},
	}
	p.RegisterPlugin(account.ProviderClaude, stubPlugin{fn: func(_ context.Context, req ProbeRequest) (Observation, error) {
		return Observation{
			AccountID:    req.Account.AccountID,
			Provider:     account.ProviderClaude,
			Source:       SourcePluginHTTP,
			Availability: AvailabilityObserved,
			Windows:      []QuotaWindow{{ID: "5h", Label: "5-hour", RemainingPct: &rem, UsedPct: &used, Status: WindowAvailable}},
			Balance:      &BalanceSnapshot{Credits: &bal},
			AccountStatus: &AccountStatusSnapshot{
				AuthState:      state.AuthLoggedIn,
				IdentityDigest: digestB,
			},
		}, nil
	}})

	// Mismatch against req.Account.IdentityDigest and CLI-observed digest fails closed.
	obs := p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{
			AccountID:      "acct-a",
			Provider:       account.ProviderClaude,
			Mode:           state.IsolationNative,
			Generation:     4,
			IdentityDigest: digestA,
		},
		UsePlugin: true,
	})
	if obs.Availability != AvailabilityError || obs.Error != "plugin identity digest mismatch" {
		t.Fatalf("mismatch obs = %+v, want AvailabilityError with mismatch error", obs)
	}
	if len(obs.Windows) != 0 || obs.Balance != nil {
		t.Fatalf("foreign windows/balance leaked on mismatch: windows=%+v balance=%+v", obs.Windows, obs.Balance)
	}
	if obs.AccountStatus == nil || obs.AccountStatus.IdentityDigest != digestA {
		t.Fatalf("account A digest overwritten or lost: %+v want %q", obs.AccountStatus, digestA)
	}

	// Mismatch even when CLI fails to observe status must still fail closed against req.Account.IdentityDigest.
	p.Runner = fakeRunner{fn: func(_ context.Context, _ RunSpec) (RunResult, error) {
		return RunResult{ExitCode: 1}, nil
	}}
	obs2 := p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{
			AccountID:      "acct-a",
			Provider:       account.ProviderClaude,
			Mode:           state.IsolationNative,
			Generation:     4,
			IdentityDigest: digestA,
		},
		UsePlugin: true,
	})
	if obs2.Availability != AvailabilityError || obs2.Error != "plugin identity digest mismatch" {
		t.Fatalf("mismatch with failed CLI obs = %+v, want AvailabilityError", obs2)
	}
	if len(obs2.Windows) != 0 || obs2.Balance != nil {
		t.Fatalf("foreign windows/balance leaked when CLI unavailable: %+v", obs2)
	}
	if obs2.AccountStatus != nil && obs2.AccountStatus.IdentityDigest == digestB {
		t.Fatalf("foreign digest B leaked into obs2: %+v", obs2.AccountStatus)
	}
}

func TestCodex_StdioHandshakeRefreshTokenFalseAndEmailHashed(t *testing.T) {
	// Write a tiny executable wrapper script that invokes TestQuotaHelperProcess.
	dir := t.TempDir()
	wrapper := filepath.Join(dir, "codex")
	script := fmt.Sprintf("#!/bin/sh\nexec %q -test.run=TestQuotaHelperProcess\n", os.Args[0])
	if err := os.WriteFile(wrapper, []byte(script), 0o700); err != nil { //nolint:gosec // G306: executable fake codex script in test temp dir
		t.Fatalf("write wrapper: %v", err)
	}
	p := &Prober{CodexBinary: wrapper}
	obs := p.Probe(context.Background(), ProbeRequest{
		Account:       account.Account{AccountID: "cx1", Provider: account.ProviderCodex, Mode: state.IsolationNative, Generation: 3},
		Env:           []string{"GO_WANT_QUOTA_HELPER=codex", "PATH=/usr/bin:/bin"},
		IncludeModels: true,
		Timeout:       5 * time.Second,
	})
	if obs.Availability != AvailabilityObserved || obs.Source != SourceCLIJSON {
		t.Fatalf("codex obs = %+v", obs)
	}
	if len(obs.Windows) != 1 || obs.Windows[0].RemainingPct == nil || *obs.Windows[0].RemainingPct != 65 {
		t.Fatalf("codex windows = %+v", obs.Windows)
	}
	if len(obs.Models) != 2 || obs.Models[0].ID != "gpt-5" || obs.Models[1].ID != "gpt-5-mini" {
		t.Fatalf("codex models = %+v", obs.Models)
	}
	raw, _ := json.Marshal(obs)
	if strings.Contains(string(raw), "codex-user@example.com") {
		t.Fatalf("raw email leaked in codex obs: %s", raw)
	}
	wantDigest := account.IdentityDigest(account.ProviderCodex, "codex-user@example.com")
	if obs.AccountStatus == nil || obs.AccountStatus.IdentityDigest != wantDigest {
		t.Fatalf("digest mismatch: %+v want %s", obs.AccountStatus, wantDigest)
	}
}

type stubPlugin struct {
	fn func(ctx context.Context, req ProbeRequest) (Observation, error)
}

func (s stubPlugin) Name() string { return "stub" }
func (s stubPlugin) Probe(ctx context.Context, req ProbeRequest) (Observation, error) {
	return s.fn(ctx, req)
}

func TestQuotaHelperProcess(t *testing.T) {
	mode := os.Getenv("GO_WANT_QUOTA_HELPER")
	if mode == "" {
		return
	}
	switch mode {
	case "envcheck":
		for _, kv := range os.Environ() {
			_, _ = fmt.Fprintln(os.Stdout, kv)
		}
		os.Exit(0)
	case "hugeline":
		_, _ = os.Stdout.WriteString(strings.Repeat("A", 4*1024*1024))
		os.Exit(0)
	case "exit1json":
		_, _ = os.Stdout.WriteString(`{"loggedIn":false,"authMethod":"none","apiProvider":"firstParty"}`)
		os.Exit(1)
	case "sleep":
		time.Sleep(10 * time.Second)
		os.Exit(0)
	case "spawn_stubborn_grandchild":
		pidFile := os.Getenv("PID_FILE")
		child := exec.Command(os.Args[0], "-test.run=TestQuotaHelperProcess") //nolint:gosec // G204: test helper re-exec
		child.Env = []string{
			"GO_WANT_QUOTA_HELPER=stubborn_grandchild",
			"PID_FILE=" + pidFile,
		}
		if err := child.Start(); err != nil {
			os.Exit(2)
		}
		time.Sleep(10 * time.Second)
		os.Exit(0)
	case "stubborn_grandchild":
		signal.Ignore(syscall.SIGTERM)
		pidFile := os.Getenv("PID_FILE")
		tmp := pidFile + ".tmp"
		_ = os.WriteFile(tmp, []byte(strconv.Itoa(os.Getpid())), 0o600) //nolint:gosec // G703: test helper pid file
		_ = os.Rename(tmp, pidFile)                                     //nolint:gosec // G703: test helper pid file
		time.Sleep(30 * time.Second)
		os.Exit(0)
	case "codex":
		runFakeCodexServer()
		os.Exit(0)
	}
}

func runFakeCodexServer() {
	sc := bufio.NewScanner(os.Stdin)
	var mu sync.Mutex
	write := func(s string) {
		mu.Lock()
		defer mu.Unlock()
		_, _ = fmt.Fprintln(os.Stdout, s)
	}
	for sc.Scan() {
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(sc.Bytes(), &msg); err != nil {
			continue
		}
		switch msg.Method {
		case "initialize":
			write(fmt.Sprintf(`{"id":%s,"result":{"userAgent":"fake-codex"}}`, msg.ID))
		case "initialized":
			// notification
		case "account/read":
			var p struct {
				RefreshToken *bool `json:"refreshToken"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			if p.RefreshToken == nil || *p.RefreshToken {
				write(fmt.Sprintf(`{"id":%s,"error":{"code":-32000,"message":"refreshToken must be false"}}`, msg.ID))
				continue
			}
			write(`{"method":"account/rateLimits/updated","params":{"rateLimits":{}}}`)
			write(fmt.Sprintf(`{"id":%s,"result":{"account":{"type":"chatgpt","email":"codex-user@example.com","planType":"pro"}}}`, msg.ID))
		case "account/rateLimits/read":
			write(fmt.Sprintf(`{"id":%s,"result":{"rateLimits":{"primary":{"usedPercent":35,"windowDurationMins":300,"resetsAt":1800000000}}}}`, msg.ID))
		case "model/list":
			var p struct {
				Cursor string `json:"cursor"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			if p.Cursor == "" {
				write(fmt.Sprintf(`{"id":%s,"result":{"data":[{"id":"gpt-5"}],"nextCursor":"p2"}}`, msg.ID))
			} else {
				write(fmt.Sprintf(`{"id":%s,"result":{"data":[{"id":"gpt-5-mini"}]}}`, msg.ID))
			}
		}
	}
}

func TestAgy_UsageEligibilityErrorStillProbesStatusAndModels(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	var seenArgs [][]string

	p := &Prober{
		HomeRoot: dir,
		Clock:    func() time.Time { return now },
		Runner: fakeRunner{fn: func(_ context.Context, spec RunSpec) (RunResult, error) {
			seenArgs = append(seenArgs, spec.Args)
			joined := strings.Join(spec.Args, " ")
			switch joined {
			case "usage --json":
				return RunResult{
					ExitCode: 1,
					Stderr:   []byte("Error: Eligibility check failed: region unsupported (sk-agy-secret-token-123456)"),
				}, nil
			case "login --status":
				return RunResult{
					ExitCode: 0,
					Stdout:   []byte(`{"loggedIn":true,"email":"agy-elig@example.com","plan":"pro"}`),
				}, nil
			case "models":
				return RunResult{
					ExitCode: 0,
					Stdout:   []byte(`{"models":[{"id":"gemini-2.5-pro","displayName":"Gemini 2.5 Pro"}]}`),
				}, nil
			default:
				return RunResult{ExitCode: 1}, nil
			}
		}},
	}

	obs := p.Probe(context.Background(), ProbeRequest{
		Account: account.Account{
			AccountID:  "agy-elig",
			Provider:   account.ProviderAgy,
			Mode:       state.IsolationNative,
			Generation: 2,
		},
		IncludeModels: true,
		TTL:           5 * time.Minute,
	})
	if obs.Availability != AvailabilityError {
		t.Fatalf("availability = %q, want %q", obs.Availability, AvailabilityError)
	}
	if len(obs.Windows) != 0 {
		t.Fatalf("windows must be empty on usage error, got %+v", obs.Windows)
	}
	if obs.ObservedAt != nil {
		t.Fatalf("ObservedAt must remain nil on usage error, got %v", obs.ObservedAt)
	}
	if !strings.Contains(obs.Error, "Eligibility check failed") || strings.Contains(obs.Error, "sk-agy-secret-token-123456") {
		t.Fatalf("unexpected/leaky obs.Error: %q", obs.Error)
	}
	raw, _ := json.Marshal(obs)
	if strings.Contains(string(raw), "agy-elig@example.com") {
		t.Fatalf("raw email leaked in obs JSON: %s", raw)
	}
	if obs.AccountStatus == nil || obs.AccountStatus.AuthState != state.AuthLoggedIn {
		t.Fatalf("expected AuthLoggedIn AccountStatus despite usage error, got %+v", obs.AccountStatus)
	}
	wantDigest := account.IdentityDigest(account.ProviderAgy, "agy-elig@example.com")
	if obs.AccountStatus.IdentityDigest != wantDigest {
		t.Fatalf("IdentityDigest = %q, want %q", obs.AccountStatus.IdentityDigest, wantDigest)
	}
	if len(obs.Models) != 1 || obs.Models[0].ID != "gemini-2.5-pro" {
		t.Fatalf("expected populated models despite usage error, got %+v", obs.Models)
	}
	if len(seenArgs) != 3 {
		t.Fatalf("expected 3 CLI calls (usage, login --status, models), got %v", seenArgs)
	}
}

func TestObservation_JSONSelfDescribingModeAndTTLSeconds(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	p := &Prober{
		Clock: func() time.Time { return now },
		Runner: fakeRunner{fn: func(_ context.Context, _ RunSpec) (RunResult, error) {
			return RunResult{
				ExitCode: 0,
				Stdout:   []byte(`{"loggedIn":true,"email":"c@example.com","authMethod":"claude.ai"}`),
			}, nil
		}},
	}

	for _, mode := range []state.IsolationMode{state.IsolationIsolated, state.IsolationNative} {
		obs := p.Probe(context.Background(), ProbeRequest{
			Account: account.Account{
				AccountID:  "c-" + mode.String(),
				Provider:   account.ProviderClaude,
				Mode:       mode,
				ProfileDir: filepath.Join(t.TempDir(), "p"),
				Generation: 1,
			},
			TTL: 300 * time.Second,
		})
		if obs.Mode != mode || obs.TTL != 300*time.Second || obs.TTLSeconds != 300 {
			t.Fatalf("obs fields = (mode=%v, ttl=%v, ttl_s=%d)", obs.Mode, obs.TTL, obs.TTLSeconds)
		}

		raw, err := json.Marshal(obs)
		if err != nil {
			t.Fatalf("json.Marshal(obs): %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("json.Unmarshal(map): %v", err)
		}
		if m["mode"] != mode.String() {
			t.Fatalf("JSON mode = %v, want %q (raw=%s)", m["mode"], mode.String(), raw)
		}
		if m["ttl_seconds"] != float64(300) {
			t.Fatalf("JSON ttl_seconds = %v, want 300", m["ttl_seconds"])
		}
		if _, hasRawTTL := m["ttl"]; hasRawTTL {
			t.Fatalf("JSON must not contain raw nanosecond ttl key: %s", raw)
		}
		var roundTrip Observation
		if err := json.Unmarshal(raw, &roundTrip); err != nil {
			t.Fatalf("json.Unmarshal(Observation): %v", err)
		}
		if roundTrip.Mode != mode || roundTrip.TTLSeconds != 300 {
			t.Fatalf("roundTrip mismatch: %+v", roundTrip)
		}
	}
}
