package runtime

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type r1FakeRunner struct {
	fn func(ctx context.Context, spec quota.RunSpec) (quota.RunResult, error)
}

func (f r1FakeRunner) Run(ctx context.Context, spec quota.RunSpec) (quota.RunResult, error) {
	return f.fn(ctx, spec)
}

func r1AgyUsageJSON(pct float64) []byte {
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

type r1StalePlugin struct {
	obs atomic.Pointer[quota.Observation]
}

func (p *r1StalePlugin) Name() string { return "r1-stale" }
func (p *r1StalePlugin) Probe(_ context.Context, _ quota.ProbeRequest) (quota.Observation, error) {
	return *p.obs.Load(), nil
}

func openR1Runtime(t *testing.T, clk *state.FakeClock, runner quota.Runner) *Runtime {
	t.Helper()
	cfg := DefaultConfig()
	cfg.HomeDir = t.TempDir()
	cfg.GOOS = "darwin"
	cfg.Clock = clk
	cfg.QuotaRunner = runner
	missingBin := filepath.Join(t.TempDir(), "nonexistent-cli")
	cfg.BinaryOverrides = map[account.Provider]string{
		account.ProviderCodex:  missingBin,
		account.ProviderAgy:    missingBin,
		account.ProviderGrok:   missingBin,
		account.ProviderClaude: missingBin,
	}
	rt, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(ctx)
	})
	return rt
}

func TestR1OlderFailedProbeAndTimeoutDoNotMarkFreshSnapshotStale(t *testing.T) {
	base := time.Unix(1767100000, 0).UTC()
	clk := state.NewFakeClock(base)

	var step atomic.Int32
	failStarted := make(chan struct{})
	releaseFail := make(chan struct{})
	timeoutStarted := make(chan struct{})
	releaseTimeout := make(chan struct{})

	runner := r1FakeRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		if len(spec.Args) == 0 || spec.Args[0] != "usage" {
			return quota.RunResult{ExitCode: 0, Stdout: []byte(`{"loggedIn":true}`)}, nil
		}
		switch step.Load() {
		case 1:
			close(failStarted)
			<-releaseFail
			return quota.RunResult{ExitCode: 1, Stderr: []byte("older transient error")}, nil
		case 2:
			return quota.RunResult{ExitCode: 0, Stdout: r1AgyUsageJSON(80)}, nil
		case 3:
			close(timeoutStarted)
			<-releaseTimeout
			return quota.RunResult{}, context.DeadlineExceeded
		default:
			return quota.RunResult{ExitCode: 0, Stdout: r1AgyUsageJSON(88)}, nil
		}
	}}

	rt := openR1Runtime(t, clk, runner)
	ctx := context.Background()
	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "agy-ts", Provider: account.ProviderAgy, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Start older failing probe at t=0.
	step.Store(1)
	failDone := make(chan error, 1)
	go func() {
		_, pErr := rt.ProbeAccount(ctx, acct.AccountID, ProbeOptions{TTL: 5 * time.Minute})
		failDone <- pErr
	}()
	select {
	case <-failStarted:
	case pErr := <-failDone:
		t.Fatalf("older failing probe returned before starting: %v", pErr)
	}

	// Newer successful probe at t=+10s finishes first.
	clk.Advance(10 * time.Second)
	freshTS := clk.Now()
	step.Store(2)
	okObs, err := rt.ProbeAccount(ctx, acct.AccountID, ProbeOptions{TTL: 5 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if okObs.Stale || *okObs.Windows[0].RemainingPct != 80 {
		t.Fatalf("fresh probe = %+v, want fresh 80%%", okObs)
	}

	// Release older failure (FetchedAt = t=0) -> must NOT mark t=+10s snapshot stale.
	close(releaseFail)
	if err := <-failDone; err != nil {
		t.Fatalf("older failing probe err: %v", err)
	}
	snaps, err := rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil || len(snaps) != 1 {
		t.Fatalf("GetQuotaSnapshot = (%+v, %v)", snaps, err)
	}
	if snaps[0].Stale || *snaps[0].Windows[0].RemainingPct != 80 || !snaps[0].ObservedAt.Equal(freshTS) {
		t.Fatalf("older failure clobbered fresh snapshot: %+v (want fresh 80%% at %v)", snaps[0], freshTS)
	}

	// Start older timeout probe at t=+20s, finish newer 88% probe at t=+30s, then release timeout.
	clk.Advance(10 * time.Second)
	step.Store(3)
	toDone := make(chan error, 1)
	go func() {
		_, pErr := rt.ProbeAccount(ctx, acct.AccountID, ProbeOptions{TTL: 5 * time.Minute})
		toDone <- pErr
	}()
	select {
	case <-timeoutStarted:
	case pErr := <-toDone:
		t.Fatalf("older timeout probe returned before starting: %v", pErr)
	}

	clk.Advance(10 * time.Second)
	newerTS := clk.Now()
	step.Store(4)
	if _, err := rt.ProbeAccount(ctx, acct.AccountID, ProbeOptions{TTL: 5 * time.Minute}); err != nil {
		t.Fatal(err)
	}
	close(releaseTimeout)
	if err := <-toDone; err != nil {
		t.Fatalf("older timeout probe err: %v", err)
	}
	snaps, err = rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil || len(snaps) != 1 {
		t.Fatalf("GetQuotaSnapshot after timeout = (%+v, %v)", snaps, err)
	}
	if snaps[0].Stale || *snaps[0].Windows[0].RemainingPct != 88 || !snaps[0].ObservedAt.Equal(newerTS) {
		t.Fatalf("older timeout marked newer snapshot stale: %+v (want fresh 88%% at %v)", snaps[0], newerTS)
	}
	if snaps[0].Cooldown == nil || snaps[0].Cooldown.Kind != model.CooldownTimeout {
		t.Fatalf("expected monotonic TIMEOUT cooldown preserved, got %+v", snaps[0].Cooldown)
	}
}

func TestR1OlderPassiveExhaustionDoesNotClobberRecoveredQuota(t *testing.T) {
	base := time.Unix(1767100200, 0).UTC()
	clk := state.NewFakeClock(base)
	rt := openR1Runtime(t, clk, nil)
	ctx := context.Background()

	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "codex-pass", Provider: account.ProviderCodex, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	olderTS := base
	newerTS := base.Add(30 * time.Second)

	// Persist recovered 80% quota at t=+30s.
	rt.applyCodexRateLimitsSignal(ctx, passiveQuotaSignal{
		accountID:  acct.AccountID,
		provider:   account.ProviderCodex,
		generation: acct.Generation,
		method:     "account/rateLimits/updated",
		raw:        json.RawMessage(`{"ordinaryUsageAllowed":true,"rateLimits":{"primary":{"usedPercent":20,"windowDurationMins":300}}}`),
		receivedAt: newerTS,
	})

	// Late-arriving older exhaustion signal at t=0 MUST be rejected.
	rt.applyCodexRateLimitsSignal(ctx, passiveQuotaSignal{
		accountID:  acct.AccountID,
		provider:   account.ProviderCodex,
		generation: acct.Generation,
		method:     "account/rateLimits/updated",
		raw:        json.RawMessage(`{"ordinaryUsageAllowed":false,"rateLimits":{"primary":{"usedPercent":100,"windowDurationMins":300}}}`),
		receivedAt: olderTS,
	})

	snaps, err := rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil || len(snaps) != 1 {
		t.Fatalf("GetQuotaSnapshot = (%+v, %v)", snaps, err)
	}
	if snaps[0].Stale || *snaps[0].Windows[0].RemainingPct != 80 || !snaps[0].ObservedAt.Equal(newerTS) {
		t.Fatalf("older exhaustion clobbered recovered quota: %+v", snaps[0])
	}
	if snaps[0].Cooldown != nil && snaps[0].Cooldown.Kind != model.CooldownNone {
		t.Fatalf("older exhaustion installed cooldown: %+v", snaps[0].Cooldown)
	}
}

func TestR1ConcurrentProbesPassiveAnd429NoLostUpdates(t *testing.T) {
	base := time.Unix(1767100400, 0).UTC()
	clk := state.NewFakeClock(base)
	runner := r1FakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{ExitCode: 1, Stderr: []byte("no cli")}, nil
	}}
	rt := openR1Runtime(t, clk, runner)
	ctx := context.Background()

	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "codex-race", Provider: account.ProviderCodex, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	for iter := range 15 {
		clk.Advance(time.Hour)
		tNew := clk.Now()
		tOld := tNew.Add(-15 * time.Second)

		// Establish a newer 45% snapshot at tNew, then race older active probe,
		// older passive exhaustion, account/updated metadata, and headerless 429.
		rt.applyCodexRateLimitsSignal(ctx, passiveQuotaSignal{
			accountID: acct.AccountID, provider: account.ProviderCodex, generation: acct.Generation,
			method:     "account/rateLimits/updated",
			raw:        json.RawMessage(`{"ordinaryUsageAllowed":true,"rateLimits":{"primary":{"usedPercent":55,"windowDurationMins":300}}}`),
			receivedAt: tNew,
		})

		var pl r1StalePlugin
		pct := 65.0
		pl.obs.Store(&quota.Observation{
			AccountID: acct.AccountID, Provider: account.ProviderCodex, Generation: acct.Generation,
			Source: quota.SourcePluginHTTP, Scope: quota.ScopeAccount, Availability: quota.AvailabilityObserved,
			ObservedAt: &tOld, FetchedAt: tOld, TTL: quota.DefaultTTL,
			Windows: []quota.QuotaWindow{{ID: "5h", Label: "5h", RemainingPct: &pct, Status: model.WindowAvailable}},
		})
		rt.RegisterQuotaPlugin(account.ProviderCodex, &pl)

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			<-start
			_, _ = rt.ProbeAccount(ctx, acct.AccountID, ProbeOptions{TTL: 5 * time.Minute})
		}()
		go func() {
			defer wg.Done()
			<-start
			rt.applyCodexRateLimitsSignal(ctx, passiveQuotaSignal{
				accountID: acct.AccountID, provider: account.ProviderCodex, generation: acct.Generation,
				method:     "account/rateLimits/updated",
				raw:        json.RawMessage(`{"ordinaryUsageAllowed":false,"rateLimits":{"primary":{"usedPercent":100,"windowDurationMins":300}}}`),
				receivedAt: tOld,
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			rt.applyCodexAccountUpdatedSignal(ctx, passiveQuotaSignal{
				accountID: acct.AccountID, provider: account.ProviderCodex, generation: acct.Generation,
				method:     "account/updated",
				raw:        json.RawMessage(`{"authMode":"chatgpt","planType":"pro"}`),
				receivedAt: tNew.Add(time.Second),
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			at := &activeTurn{owner: approval.CallerOwner{AccountID: acct.AccountID, Generation: acct.Generation}}
			rt.recordTurnQuota429(ctx, at, "HTTP 429 too many requests")
		}()
		close(start)
		wg.Wait()

		snaps, err := rt.GetQuotaSnapshot(ctx, acct.AccountID)
		if err != nil || len(snaps) != 1 {
			t.Fatalf("iter %d GetQuotaSnapshot = (%+v, %v)", iter, snaps, err)
		}
		if snaps[0].Cooldown == nil || snaps[0].Cooldown.Kind != model.CooldownQuota429 {
			t.Fatalf("iter %d lost QUOTA_429 cooldown: %+v", iter, snaps[0])
		}
		if len(snaps[0].Windows) == 0 || snaps[0].Windows[0].RemainingPct == nil || *snaps[0].Windows[0].RemainingPct != 45 {
			t.Fatalf("iter %d lost newer 45%% passive snapshot: %+v", iter, snaps[0])
		}
		if snaps[0].AccountStatus == nil || snaps[0].AccountStatus.PlanType == nil || *snaps[0].AccountStatus.PlanType != "pro" {
			t.Fatalf("iter %d lost planType=pro update: %+v", iter, snaps[0].AccountStatus)
		}
	}
}

func TestR1PreservesUpstreamExplicitStaleFlag(t *testing.T) {
	base := time.Unix(1767100600, 0).UTC()
	clk := state.NewFakeClock(base)
	runner := r1FakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{ExitCode: 1, Stderr: []byte("agy cli failed")}, nil
	}}
	rt := openR1Runtime(t, clk, runner)
	ctx := context.Background()

	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "agy-stale", Provider: account.ProviderAgy, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	sub := rt.Subscribe(activity.Filter{MaxLevel: activity.LevelL1, Kinds: []activity.Kind{activity.KindQuotaObserved}})
	defer sub.Close()

	pct := 70.0
	obsTime := base
	var pl r1StalePlugin
	pl.obs.Store(&quota.Observation{
		AccountID: acct.AccountID, Provider: account.ProviderAgy, Generation: acct.Generation,
		Source: quota.SourcePluginHTTP, Scope: quota.ScopeAccount, Availability: quota.AvailabilityObserved,
		ObservedAt: &obsTime, FetchedAt: base, TTL: 5 * time.Minute, Stale: true,
		Windows: []quota.QuotaWindow{{ID: "5h", Label: "5h", RemainingPct: &pct, Status: model.WindowAvailable}},
	})
	rt.RegisterQuotaPlugin(account.ProviderAgy, &pl)

	got, err := rt.ProbeAccount(ctx, acct.AccountID, ProbeOptions{TTL: 5 * time.Minute})
	if err != nil {
		t.Fatalf("ProbeAccount stale: %v", err)
	}
	if !got.Stale {
		t.Fatalf("returned Observation lost upstream Stale=true: %+v", got)
	}

	snaps, err := rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil || len(snaps) != 1 || !snaps[0].Stale {
		t.Fatalf("persisted snapshot lost upstream Stale=true: %+v err=%v", snaps, err)
	}

	select {
	case env := <-sub.Events():
		var decoded quota.Observation
		if err := json.Unmarshal(env.Payload, &decoded); err != nil || !decoded.Stale {
			t.Fatalf("activity payload lost Stale=true: %s err=%v", env.Payload, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for quota.observed event")
	}

	// Subsequent fresh observation clears Stale back to false.
	clk.Advance(10 * time.Second)
	freshTime := clk.Now()
	pctFresh := 82.0
	pl.obs.Store(&quota.Observation{
		AccountID: acct.AccountID, Provider: account.ProviderAgy, Generation: acct.Generation,
		Source: quota.SourcePluginHTTP, Scope: quota.ScopeAccount, Availability: quota.AvailabilityObserved,
		ObservedAt: &freshTime, FetchedAt: freshTime, TTL: 5 * time.Minute, Stale: false,
		Windows: []quota.QuotaWindow{{ID: "5h", Label: "5h", RemainingPct: &pctFresh, Status: model.WindowAvailable}},
	})
	freshGot, err := rt.ProbeAccount(ctx, acct.AccountID, ProbeOptions{TTL: 5 * time.Minute})
	if err != nil || freshGot.Stale || *freshGot.Windows[0].RemainingPct != 82 {
		t.Fatalf("fresh observation should clear Stale=true: %+v err=%v", freshGot, err)
	}
}

func TestR1ReadOnlyV1AndAgyLockPathPropagation(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	dbPath := filepath.Join(home, "runtime.db")

	// Seed minimal v1 DB.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)`,
		`CREATE TABLE accounts (account_id TEXT PRIMARY KEY, provider TEXT NOT NULL, isolation_mode INTEGER NOT NULL, profile_dir TEXT NOT NULL, generation INTEGER NOT NULL DEFAULT 1, auth_state INTEGER NOT NULL, identity_digest TEXT NOT NULL DEFAULT '', quarantined INTEGER NOT NULL DEFAULT 0, quarantine_note TEXT NOT NULL DEFAULT '', backend_env_ref TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL)`,
		`CREATE TABLE leases (lease_id TEXT PRIMARY KEY, server_id TEXT NOT NULL, turn_id TEXT, pid INTEGER NOT NULL, pgid INTEGER NOT NULL, os_start_time INTEGER NOT NULL, lock_key TEXT NOT NULL, status TEXT NOT NULL, acquired_at INTEGER NOT NULL, released_at INTEGER)`,
		`CREATE TABLE activities (seq INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, server_id TEXT NOT NULL DEFAULT '', session_id TEXT NOT NULL DEFAULT '', turn_id TEXT NOT NULL DEFAULT '', account_id TEXT NOT NULL DEFAULT '', provider TEXT NOT NULL DEFAULT '', dialect TEXT NOT NULL DEFAULT '', level INTEGER NOT NULL, kind TEXT NOT NULL, payload_json BLOB, raw_json BLOB, redacted INTEGER NOT NULL)`,
		`INSERT INTO schema_migrations(version, applied_at) VALUES (1, 1)`,
		`INSERT INTO accounts(account_id, provider, isolation_mode, profile_dir, generation, auth_state, created_at, updated_at) VALUES ('v1-agy', 'agy', 1, '/tmp/v1', 1, 1, 1, 1)`,
		`PRAGMA user_version = 1`,
	} {
		if _, err := rawDB.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("exec %q: %v", stmt, err)
		}
	}
	_ = rawDB.Close()

	lockPath := filepath.Join(t.TempDir(), "canonical", "locks", "agy-auth.lock")
	var sawLock bool
	runner := r1FakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		if _, statErr := os.Stat(lockPath); statErr == nil {
			sawLock = true
		}
		return quota.RunResult{ExitCode: 0, Stdout: r1AgyUsageJSON(55)}, nil
	}}

	cfg := DefaultConfig()
	cfg.HomeDir = home
	cfg.GOOS = "darwin"
	cfg.ReadOnly = true
	cfg.AgyLockPath = lockPath
	cfg.QuotaRunner = runner
	rt, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open ReadOnly: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	if rt.DBUserVersion() != 1 {
		t.Fatalf("DBUserVersion = %d, want 1", rt.DBUserVersion())
	}
	if _, err := rt.ProbeAccount(ctx, "v1-agy", ProbeOptions{NoPersist: false}); !errors.Is(err, journal.ErrInvalidInput) {
		t.Fatalf("persist probe on ReadOnly runtime err = %v, want ErrInvalidInput", err)
	}
	snaps, err := rt.GetQuotaSnapshot(ctx, "v1-agy")
	if err != nil || len(snaps) != 0 {
		t.Fatalf("GetQuotaSnapshot on v1 DB = (%+v, %v), want empty slice", snaps, err)
	}
	obs, err := rt.ProbeAccount(ctx, "v1-agy", ProbeOptions{NoPersist: true})
	if err != nil || *obs.Windows[0].RemainingPct != 55 {
		t.Fatalf("NoPersist probe on v1 DB = (%+v, %v)", obs, err)
	}
	if !sawLock {
		t.Fatalf("expected canonical AgyLockPath %s to be created/locked during native agy probe", lockPath)
	}
	// Verify DB stayed at v1.
	chkDB, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=ro", dbPath))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = chkDB.Close() }()
	var ver int
	if err := chkDB.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&ver); err != nil || ver != 1 {
		t.Fatalf("v1 DB user_version = %d err=%v, want 1", ver, err)
	}
}

func TestR2OlderTimeoutPreservesFresherRecordMetadata(t *testing.T) {
	ctx := context.Background()
	clk := state.NewFakeClock(time.Unix(1767000000, 0).UTC())
	home := t.TempDir()
	lockPath := filepath.Join(t.TempDir(), "locks", "agy-auth.lock")

	olderStarted := make(chan struct{})
	releaseOlder := make(chan struct{})
	var callNum atomic.Int32
	runner := r1FakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		if callNum.Add(1) == 1 {
			close(olderStarted)
			<-releaseOlder
			return quota.RunResult{ExitCode: -1, Stderr: []byte("timed out")}, context.DeadlineExceeded
		}
		return quota.RunResult{ExitCode: 0, Stdout: r1AgyUsageJSON(82)}, nil
	}}

	cfg := DefaultConfig()
	cfg.HomeDir = home
	cfg.GOOS = "darwin"
	cfg.Clock = clk
	cfg.AgyLockPath = lockPath
	cfg.QuotaRunner = runner
	rt, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	if _, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "r2-agy", Provider: account.ProviderAgy, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	}); err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, pErr := rt.ProbeAccount(ctx, "r2-agy", ProbeOptions{})
		errCh <- pErr
	}()
	<-olderStarted

	clk.Advance(10 * time.Second)
	fresh, err := rt.ProbeAccount(ctx, "r2-agy", ProbeOptions{})
	if err != nil || fresh.Availability != quota.AvailabilityObserved {
		t.Fatalf("fresh probe = (%+v, %v)", fresh, err)
	}

	close(releaseOlder)
	if pErr := <-errCh; pErr != nil {
		t.Fatalf("older timeout probe returned err=%v", pErr)
	}

	snaps, err := rt.GetQuotaSnapshot(ctx, "r2-agy")
	if err != nil || len(snaps) != 1 {
		t.Fatalf("GetQuotaSnapshot = (%+v, %v)", snaps, err)
	}
	got := snaps[0]
	if got.Availability != quota.AvailabilityObserved || got.Error != "" || got.Stale {
		t.Fatalf("older timeout overwrote fresher metadata: %+v", got)
	}
	if len(got.Windows) == 0 || got.Windows[0].RemainingPct == nil || *got.Windows[0].RemainingPct != 82 {
		t.Fatalf("older timeout clobbered fresher windows: %+v", got.Windows)
	}
	if got.Cooldown == nil || got.Cooldown.Kind != quota.CooldownTimeout {
		t.Fatalf("expected monotonic TIMEOUT cooldown preserved, got: %+v", got.Cooldown)
	}
}
