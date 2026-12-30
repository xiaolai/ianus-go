package runtime_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type funcQuotaRunner struct {
	fn func(ctx context.Context, spec quota.RunSpec) (quota.RunResult, error)
}

func (f funcQuotaRunner) Run(ctx context.Context, spec quota.RunSpec) (quota.RunResult, error) {
	return f.fn(ctx, spec)
}

func openProbeTestRuntime(t *testing.T, clock state.Clock, runner quota.Runner, overrides map[account.Provider]string) *runtime.Runtime {
	t.Helper()
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = t.TempDir()
	cfg.GOOS = "darwin"
	cfg.Clock = clock
	cfg.QuotaRunner = runner
	cfg.KillGrace = 1 * time.Second
	cfg.BinaryOverrides = overrides
	rt, err := runtime.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(ctx)
	})
	return rt
}

func agyUsageJSON(pct float64) []byte {
	b, _ := json.Marshal(map[string]any{
		"command": map[string]any{
			"data": map[string]any{
				"groups": []map[string]any{
					{
						"name": "Gemini",
						"slug": "gemini",
						"buckets": []map[string]any{
							{"id": "5h", "name": "5h", "remaining_pct": pct},
						},
					},
				},
			},
		},
	})
	return b
}

func TestProbeErrorRetainsLastGoodAndFreshness(t *testing.T) {
	clk := state.NewFakeClock(time.Unix(1767000000, 0).UTC())
	var failNext atomic.Bool
	runner := funcQuotaRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		if len(spec.Args) > 0 && spec.Args[0] == "usage" {
			if failNext.Load() {
				return quota.RunResult{ExitCode: 1, Stderr: []byte("transient upstream failure")}, nil
			}
			return quota.RunResult{ExitCode: 0, Stdout: agyUsageJSON(75)}, nil
		}
		return quota.RunResult{ExitCode: 0, Stdout: []byte(`{"loggedIn":true}`)}, nil
	}}

	rt := openProbeTestRuntime(t, clk, runner, nil)
	ctx := context.Background()
	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "agy-native-1", Provider: account.ProviderAgy, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	// 1. Fresh 75% observation.
	obs1, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{TTL: 5 * time.Minute})
	if err != nil {
		t.Fatalf("ProbeAccount 1: %v", err)
	}
	if obs1.Availability != quota.AvailabilityObserved || obs1.Stale {
		t.Fatalf("obs1 = %+v, want observed & fresh", obs1)
	}
	if len(obs1.Windows) != 1 || obs1.Windows[0].RemainingPct == nil || *obs1.Windows[0].RemainingPct != 75 {
		t.Fatalf("obs1 windows = %+v, want 75%%", obs1.Windows)
	}
	firstObsAt := *obs1.ObservedAt

	// 2. GetQuotaSnapshot stays fresh at == TTL, becomes stale strictly > TTL without DB mutation.
	clk.Advance(5 * time.Minute)
	snaps, err := rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil || len(snaps) != 1 || snaps[0].Stale {
		t.Fatalf("at exact TTL snaps = %+v err=%v, want fresh", snaps, err)
	}
	clk.Advance(time.Second)
	snaps, err = rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil || len(snaps) != 1 || !snaps[0].Stale {
		t.Fatalf("past TTL snaps = %+v err=%v, want stale", snaps, err)
	}

	// 3. Error retains 75%, original ObservedAt, and sets Stale=true (never zeros!).
	failNext.Store(true)
	obs2, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{TTL: 5 * time.Minute})
	if err != nil {
		t.Fatalf("ProbeAccount 2: %v", err)
	}
	if obs2.Availability != quota.AvailabilityError || !obs2.Stale {
		t.Fatalf("obs2 = %+v, want error & stale", obs2)
	}
	if len(obs2.Windows) != 1 || obs2.Windows[0].RemainingPct == nil || *obs2.Windows[0].RemainingPct != 75 {
		t.Fatalf("obs2 windows = %+v, want retained 75%%", obs2.Windows)
	}
	if obs2.ObservedAt == nil || !obs2.ObservedAt.Equal(firstObsAt) {
		t.Fatalf("obs2 ObservedAt = %v, want %v", obs2.ObservedAt, firstObsAt)
	}

	snaps, err = rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil || len(snaps) != 1 || !snaps[0].Stale || *snaps[0].Windows[0].RemainingPct != 75 {
		t.Fatalf("snapshot after error = %+v err=%v", snaps, err)
	}
}

func TestProbeTimeoutCooldownPersistsAcrossActive80Pct(t *testing.T) {
	clk := state.NewFakeClock(time.Unix(1767000100, 0).UTC())
	var mode atomic.Int32 // 0=ok 70%, 1=timeout, 2=ok 80%
	runner := funcQuotaRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		if len(spec.Args) > 0 && spec.Args[0] == "usage" {
			switch mode.Load() {
			case 0:
				return quota.RunResult{ExitCode: 0, Stdout: agyUsageJSON(70)}, nil
			case 1:
				return quota.RunResult{}, context.DeadlineExceeded
			default:
				return quota.RunResult{ExitCode: 0, Stdout: agyUsageJSON(80)}, nil
			}
		}
		return quota.RunResult{ExitCode: 0, Stdout: []byte(`{"loggedIn":true}`)}, nil
	}}

	rt := openProbeTestRuntime(t, clk, runner, nil)
	ctx := context.Background()
	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "agy-timeout-1", Provider: account.ProviderAgy, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	if _, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{}); err != nil {
		t.Fatalf("initial probe: %v", err)
	}

	clk.Advance(10 * time.Second)
	mode.Store(1)
	tObs, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{})
	if err != nil {
		t.Fatalf("timeout probe: %v", err)
	}
	if tObs.Cooldown == nil || tObs.Cooldown.Kind != model.CooldownTimeout {
		t.Fatalf("expected CooldownTimeout, got %+v", tObs.Cooldown)
	}
	if !tObs.Stale || *tObs.Windows[0].RemainingPct != 70 {
		t.Fatalf("expected retained 70%% stale snapshot on timeout, got %+v", tObs)
	}

	// Active 80% probe MUST NOT clear TIMEOUT cooldown.
	clk.Advance(10 * time.Second)
	mode.Store(2)
	okObs, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{})
	if err != nil {
		t.Fatalf("80%% probe: %v", err)
	}
	if okObs.Stale || *okObs.Windows[0].RemainingPct != 80 {
		t.Fatalf("expected fresh 80%% snapshot, got %+v", okObs)
	}
	if okObs.Cooldown == nil || okObs.Cooldown.Kind != model.CooldownTimeout {
		t.Fatalf("TIMEOUT cooldown was cleared by 80%% active probe: %+v", okObs.Cooldown)
	}
}

func TestProbeConcurrentLogoutDropsStaleGen1Result(t *testing.T) {
	clk := state.NewFakeClock(time.Unix(1767000300, 0).UTC())
	started := make(chan struct{})
	release := make(chan struct{})
	runner := funcQuotaRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		if len(spec.Args) > 0 && spec.Args[0] == "usage" {
			close(started)
			<-release
			return quota.RunResult{ExitCode: 0, Stdout: agyUsageJSON(66)}, nil
		}
		return quota.RunResult{ExitCode: 0, Stdout: []byte(`{"loggedIn":true}`)}, nil
	}}

	rt := openProbeTestRuntime(t, clk, runner, nil)
	ctx := context.Background()
	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "agy-gen-race", Provider: account.ProviderAgy, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	probeDone := make(chan error, 1)
	go func() {
		_, pErr := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{})
		probeDone <- pErr
	}()
	<-started

	loggedOut, _, err := rt.LogoutAccount(ctx, acct.AccountID)
	if err != nil {
		t.Fatalf("LogoutAccount: %v", err)
	}
	if loggedOut.Generation != 2 {
		t.Fatalf("expected generation 2 after logout, got %d", loggedOut.Generation)
	}
	close(release)

	if err := <-probeDone; err != nil {
		t.Fatalf("stale ProbeAccount should drop silently, got err=%v", err)
	}
	snaps, err := rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil {
		t.Fatalf("GetQuotaSnapshot: %v", err)
	}
	if len(snaps) != 0 {
		t.Fatalf("stale gen-1 probe resurrected row after logout: %+v", snaps)
	}
}

func TestProbeAllTimeoutIsolation(t *testing.T) {
	clk := state.NewFakeClock(time.Unix(1767000400, 0).UTC())
	var fastDone atomic.Bool
	runner := funcQuotaRunner{fn: func(ctx context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		if spec.Binary == "grok" || strings.Contains(spec.Binary, "grok") {
			<-ctx.Done()
			return quota.RunResult{}, ctx.Err()
		}
		if spec.Binary == "agy" || strings.Contains(spec.Binary, "agy") {
			fastDone.Store(true)
			return quota.RunResult{ExitCode: 0, Stdout: agyUsageJSON(91)}, nil
		}
		return quota.RunResult{ExitCode: 1, Stdout: []byte(`{"loggedIn":false}`)}, nil
	}}

	rt := openProbeTestRuntime(t, clk, runner, nil)
	ctx := context.Background()

	// Seed an isolated grok account with a fake regular auth.json so auth guard passes.
	grokDir := t.TempDir()
	grokHome := filepath.Join(grokDir, "grok_home")
	if err := os.MkdirAll(grokHome, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(grokHome, "auth.json"), []byte(`{"xai":{"access_token":"dummy-tok"}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "agy-fast", Provider: account.ProviderAgy, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "grok-slow", Provider: account.ProviderGrok, Mode: state.IsolationIsolated, ProfileDir: grokDir, AuthState: state.AuthLoggedIn,
		},
	}); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	obs, err := rt.ProbeAll(ctx, runtime.ProbeOptions{Timeout: 150 * time.Millisecond})
	if err != nil {
		t.Fatalf("ProbeAll: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("ProbeAll took too long: %v", elapsed)
	}
	if !fastDone.Load() {
		t.Fatal("fast agy provider never executed")
	}
	byID := make(map[string]quota.Observation, len(obs))
	for _, o := range obs {
		byID[o.AccountID] = o
	}
	if got := byID["agy-fast"]; got.Availability != quota.AvailabilityObserved || *got.Windows[0].RemainingPct != 91 {
		t.Fatalf("agy-fast = %+v, want observed 91%%", got)
	}
	if got := byID["grok-slow"]; got.Cooldown == nil || got.Cooldown.Kind != model.CooldownTimeout {
		t.Fatalf("grok-slow = %+v, want TIMEOUT cooldown", got)
	}
}

func TestProbeSecretAndEmailRedactionCanary(t *testing.T) {
	clk := state.NewFakeClock(time.Unix(1767000500, 0).UTC())
	const canaryEmail = "secret.canary@example.com"
	canaryToken := "sk-proj-" + strings.Repeat("Z", 24)
	runner := funcQuotaRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		if len(spec.Args) > 0 && spec.Args[0] == "usage" {
			return quota.RunResult{
				ExitCode: 1,
				Stderr:   []byte("auth failed for " + canaryEmail + " Bearer " + canaryToken),
			}, nil
		}
		return quota.RunResult{ExitCode: 1, Stdout: []byte(`{"loggedIn":false}`)}, nil
	}}

	rt := openProbeTestRuntime(t, clk, runner, nil)
	ctx := context.Background()
	sub := rt.Subscribe(activity.Filter{MaxLevel: activity.LevelL2, Kinds: []activity.Kind{activity.KindQuotaObserved, activity.KindAccountStatus}})
	defer sub.Close()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "agy-redact-1", Provider: account.ProviderAgy, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	obs, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{})
	if err != nil {
		t.Fatalf("ProbeAccount: %v", err)
	}
	rawObs, _ := json.Marshal(obs)
	if strings.Contains(string(rawObs), canaryEmail) || strings.Contains(string(rawObs), canaryToken) {
		t.Fatalf("canary leaked in returned Observation: %s", rawObs)
	}

	select {
	case env := <-sub.Events():
		b, _ := json.Marshal(env)
		if strings.Contains(string(b), canaryEmail) || strings.Contains(string(b), canaryToken) {
			t.Fatalf("canary leaked on Bus: %s", b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for quota.observed on Bus")
	}

	hist, hSub, err := rt.SubscribeFrom(ctx, 0, activity.Filter{MaxLevel: activity.LevelL2})
	if err != nil {
		t.Fatal(err)
	}
	hSub.Close()
	for _, env := range hist {
		b, _ := json.Marshal(env)
		if strings.Contains(string(b), canaryEmail) || strings.Contains(string(b), canaryToken) {
			t.Fatalf("canary leaked in persisted activities seq=%d: %s", env.Seq, b)
		}
	}

	snaps, err := rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil || len(snaps) != 1 {
		t.Fatalf("GetQuotaSnapshot: %+v err=%v", snaps, err)
	}
	rawSnaps, _ := json.Marshal(snaps)
	if strings.Contains(string(rawSnaps), canaryEmail) || strings.Contains(string(rawSnaps), canaryToken) {
		t.Fatalf("canary leaked in account_probes snapshot: %s", rawSnaps)
	}
}

func TestCodexWarmProbeAndPassiveHooksAnd429Lifecycle(t *testing.T) {
	// Spawn cross-platform fake codex app-server binaries to test:
	// 1. Tier 1 warm RPC (client.Probe via WarmCodexProbe)
	// 2. Tier 3 passive account/rateLimits/updated (including exhaustion -> 429)
	// 3. Active 0% keeps 429; active 1% clears 429!
	scriptPath := linkOrCopyTestBinary(t, t.TempDir(), fakeCodex25BinName)

	clk := state.NewFakeClock(time.Unix(1767000600, 0).UTC())
	var agyPct atomic.Int64
	agyPct.Store(0)
	runner := funcQuotaRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		if len(spec.Args) > 0 && spec.Args[0] == "usage" {
			return quota.RunResult{ExitCode: 0, Stdout: agyUsageJSON(float64(agyPct.Load()))}, nil
		}
		return quota.RunResult{ExitCode: 0, Stdout: []byte(`{"loggedIn":true}`)}, nil
	}}

	rt := openProbeTestRuntime(t, clk, runner, map[account.Provider]string{
		account.ProviderCodex: scriptPath,
	})
	ctx := context.Background()
	sub := rt.Subscribe(activity.Filter{MaxLevel: activity.LevelL1, Kinds: []activity.Kind{activity.KindQuotaObserved}})
	defer sub.Close()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "codex-warm-1", Provider: account.ProviderCodex, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: t.TempDir(), BinaryPath: scriptPath})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}

	// 1. Tier 1 warm RPC probe.
	obs, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{})
	if err != nil {
		t.Fatalf("warm ProbeAccount: %v", err)
	}
	if obs.Source != quota.SourceWarmRPC || obs.Availability != quota.AvailabilityObserved {
		t.Fatalf("warm obs = %+v, want warm_rpc observed", obs)
	}
	if obs.AccountStatus == nil || len(obs.AccountStatus.IdentityDigest) != 64 {
		t.Fatalf("expected 64-hex IdentityDigest, got %+v", obs.AccountStatus)
	}
	raw, _ := json.Marshal(obs)
	if strings.Contains(string(raw), "warm.canary@example.com") {
		t.Fatalf("raw email leaked in warm probe: %s", raw)
	}
	if len(obs.Windows) != 2 || *obs.Windows[0].RemainingPct != 75 {
		t.Fatalf("unexpected warm windows: %+v", obs.Windows)
	}

	// 2. Trigger passive rateLimits/updated (exhausted) + failed HTTP 429 turn.
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{ServerID: srv.ServerID, CWD: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	clk.Advance(5 * time.Second)
	tRes, _ := rt.RunTurn(ctx, runtime.RunTurnRequest{SessionID: sess.SessionID, Prompt: "trigger 429"})
	if tRes.State != state.TurnFailed {
		t.Fatalf("expected TurnFailed unchanged, got %s", tRes.State.String())
	}

	// Wait briefly for passive worker to persist.
	deadline := time.Now().Add(2 * time.Second)
	var snap quota.Observation
	for time.Now().Before(deadline) {
		snaps, sErr := rt.GetQuotaSnapshot(ctx, acct.AccountID)
		if sErr == nil && len(snaps) == 1 && snaps[0].Cooldown != nil && snaps[0].Cooldown.Kind == model.CooldownQuota429 {
			snap = snaps[0]
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if snap.Cooldown == nil || snap.Cooldown.Kind != model.CooldownQuota429 {
		t.Fatalf("expected persisted QUOTA_429 cooldown, got %+v", snap)
	}

	// 3. Test 429 stays at 0% and clears at 1% via fake codex binaries.
	scriptZero := linkOrCopyTestBinary(t, t.TempDir(), fakeCodex100BinName)
	scriptOne := linkOrCopyTestBinary(t, t.TempDir(), fakeCodex99BinName)
	_ = rt.StopServer(ctx, srv.ServerID)

	// Re-probe via cold codex 0% -> QUOTA_429 stays active; then 1% -> clears!
	rtZero := openProbeTestRuntime(t, clk, runner, map[account.Provider]string{account.ProviderCodex: scriptZero})
	a2, err := rtZero.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "codex-clear-1", Provider: account.ProviderCodex, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := rtZero.StartServer(ctx, a2.AccountID, runtime.ServerOptions{CWD: t.TempDir(), BinaryPath: scriptZero})
	if err != nil {
		t.Fatal(err)
	}
	sess2, err := rtZero.OpenSession(ctx, runtime.OpenSessionRequest{ServerID: s2.ServerID, CWD: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = rtZero.RunTurn(ctx, runtime.RunTurnRequest{SessionID: sess2.SessionID, Prompt: "hit 429"})

	clk.Advance(5 * time.Second)
	obsZero, err := rtZero.ProbeAccount(ctx, a2.AccountID, runtime.ProbeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if *obsZero.Windows[0].RemainingPct != 0 {
		t.Fatalf("expected 0%% remaining, got %v", *obsZero.Windows[0].RemainingPct)
	}
	if obsZero.Cooldown == nil || obsZero.Cooldown.Kind != model.CooldownQuota429 {
		t.Fatalf("QUOTA_429 cleared at 0%%! got %+v", obsZero.Cooldown)
	}

	// Stop warm server so cold probe can use a 99%-used (1% remaining) script.
	_ = rtZero.StopServer(ctx, s2.ServerID)
	s3, err := rtZero.StartServer(ctx, a2.AccountID, runtime.ServerOptions{CWD: t.TempDir(), BinaryPath: scriptOne})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rtZero.StopServer(ctx, s3.ServerID) }()
	clk.Advance(5 * time.Second)
	obsOne, err := rtZero.ProbeAccount(ctx, a2.AccountID, runtime.ProbeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if *obsOne.Windows[0].RemainingPct != 1 {
		t.Fatalf("expected 1%% remaining, got %v", *obsOne.Windows[0].RemainingPct)
	}
	if obsOne.Cooldown != nil && obsOne.Cooldown.Kind != model.CooldownNone {
		t.Fatalf("QUOTA_429 did not clear at 1%%! got %+v", obsOne.Cooldown)
	}
}

func TestOlderActiveProbeDoesNotClearNewerHeaderless429Cooldown(t *testing.T) {
	t100 := time.Unix(1767000100, 0).UTC()
	clk := state.NewFakeClock(t100)
	var gateOn atomic.Bool
	probeStarted := make(chan struct{}, 1)
	releaseProbe := make(chan struct{})
	runner := funcQuotaRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		if len(spec.Args) > 0 && spec.Args[0] == "usage" {
			if gateOn.Load() {
				probeStarted <- struct{}{}
				<-releaseProbe
			}
			return quota.RunResult{ExitCode: 0, Stdout: agyUsageJSON(50)}, nil
		}
		return quota.RunResult{ExitCode: 0, Stdout: []byte(`{"loggedIn":true}`)}, nil
	}}

	rt := openProbeTestRuntime(t, clk, runner, map[account.Provider]string{
		account.ProviderAgy: newFakeWrapper(t),
	})
	ctx := context.Background()
	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "agy-s4-p1-2", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: acct.AccountID, CWD: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Initial observation at t=100 (50% remaining, no cooldown).
	obs100, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{})
	if err != nil || obs100.ObservedAt == nil || !obs100.ObservedAt.Equal(t100) {
		t.Fatalf("obs100 = %+v, err=%v", obs100, err)
	}

	// 2. Active probe starts at t=110 and blocks in flight.
	clk.Advance(10 * time.Second) // t=110
	gateOn.Store(true)
	probeDone := make(chan quota.Observation, 1)
	probeErr := make(chan error, 1)
	go func() {
		obs, pErr := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{})
		probeErr <- pErr
		probeDone <- obs
	}()
	select {
	case <-probeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for active probe start at t=110")
	}

	// 3. Headerless HTTP 429 hits at t=120 while ObservedAt remains t=100.
	clk.Advance(10 * time.Second) // t=120
	t120 := clk.Now()
	tRes, _ := rt.RunTurn(ctx, runtime.RunTurnRequest{SessionID: sess.SessionID, Prompt: "HEADERLESS_429"})
	if tRes.State != state.TurnFailed {
		t.Fatalf("expected TurnFailed on HEADERLESS_429, got %s", tRes.State.String())
	}
	var after429 quota.Observation
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snaps, sErr := rt.GetQuotaSnapshot(ctx, acct.AccountID)
		if sErr == nil && len(snaps) == 1 && snaps[0].Cooldown != nil && snaps[0].Cooldown.Kind == model.CooldownQuota429 {
			after429 = snaps[0]
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after429.Cooldown == nil || after429.Cooldown.Kind != model.CooldownQuota429 || after429.Cooldown.Until == nil {
		t.Fatalf("expected persisted QUOTA_429 cooldown at t=120, got %+v", after429)
	}
	if after429.ObservedAt == nil || !after429.ObservedAt.Equal(t100) {
		t.Fatalf("expected ObservedAt to stay at t=100 after headerless 429, got %v", after429.ObservedAt)
	}
	wantUntil := t120.Add(5 * time.Minute)

	// 4. Older active probe (started at t=110) finishes positive (50%) -> MUST preserve cooldown!
	gateOn.Store(false)
	close(releaseProbe)
	if pErr := <-probeErr; pErr != nil {
		t.Fatalf("in-flight probe err: %v", pErr)
	}
	obs110 := <-probeDone
	if obs110.Cooldown == nil || obs110.Cooldown.Kind != model.CooldownQuota429 || obs110.Cooldown.Until == nil || !obs110.Cooldown.Until.Equal(wantUntil) {
		t.Fatalf("older probe cleared/altered QUOTA_429 cooldown: got %+v, want until %v", obs110.Cooldown, wantUntil)
	}
	snaps, err := rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil || len(snaps) != 1 || snaps[0].Cooldown == nil || snaps[0].Cooldown.Kind != model.CooldownQuota429 || !snaps[0].Cooldown.Until.Equal(wantUntil) {
		t.Fatalf("persisted snapshot lost QUOTA_429 cooldown: %+v err=%v", snaps, err)
	}

	// 5. Newer active probe (started at t=125 >= t=120) with positive quota DOES clear cooldown.
	clk.Advance(5 * time.Second) // t=125
	obs125, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{})
	if err != nil {
		t.Fatalf("ProbeAccount at t=125: %v", err)
	}
	if obs125.Cooldown != nil && obs125.Cooldown.Kind != model.CooldownNone {
		t.Fatalf("newer positive probe at t=125 did not clear QUOTA_429: %+v", obs125.Cooldown)
	}
}
