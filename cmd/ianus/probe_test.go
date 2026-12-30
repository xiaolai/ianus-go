package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type cliFakeRunner struct {
	fn func(ctx context.Context, spec quota.RunSpec) (quota.RunResult, error)
}

func (f cliFakeRunner) Run(ctx context.Context, spec quota.RunSpec) (quota.RunResult, error) {
	return f.fn(ctx, spec)
}

func TestCmdProbeSingleAccountCachedAndJSON(t *testing.T) {
	home := t.TempDir()
	ctx := context.Background()
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.Clock = state.NewFakeClock(time.Unix(1767000000, 0).UTC())
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "acct-claude-1", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, AuthState: state.AuthUnknown,
		},
	}); err != nil {
		t.Fatal(err)
	}
	_ = rt.Close(ctx)

	runner := cliFakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{ExitCode: 1, Stdout: []byte(`{"loggedIn":false,"authMethod":"none"}`)}, nil
	}}

	var out, errBuf bytes.Buffer
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--account", "acct-claude-1", "--json"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("cmdProbe json: %v (stderr=%s)", err, errBuf.String())
	}
	var obs []quota.Observation
	if err := json.Unmarshal(out.Bytes(), &obs); err != nil {
		t.Fatalf("decode JSON: %v (raw=%s)", err, out.String())
	}
	if len(obs) != 1 || obs[0].Availability != quota.AvailabilityObserved || obs[0].AccountStatus.PlanType != nil {
		t.Fatalf("unexpected obs: %+v", obs)
	}

	// Verify --cached returns persisted snapshot without invoking runner.
	out.Reset()
	errBuf.Reset()
	called := false
	noCallRunner := cliFakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		called = true
		return quota.RunResult{}, errors.New("runner must not be called with --cached")
	}}
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--account", "acct-claude-1", "--cached"}, noCallRunner, &out, &errBuf); err != nil {
		t.Fatalf("cmdProbe cached: %v", err)
	}
	if called {
		t.Fatal("expected --cached to skip runner")
	}
	table := out.String()
	for _, want := range []string{"ACCOUNT", "PROVIDER", "MODE", "WINDOWS", "FRESH", "COOLDOWN", "acct-claude-1", "isolated", "unknown", "FRESH"} {
		if !strings.Contains(table, want) {
			t.Fatalf("table missing %q:\n%s", want, table)
		}
	}
}

func TestCmdProbeStrictAndExitCodes(t *testing.T) {
	home := t.TempDir()
	ctx := context.Background()
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "acct-agy-err", Provider: account.ProviderAgy, Mode: state.IsolationNative, AuthState: state.AuthLoggedIn,
		},
	}); err != nil {
		t.Fatal(err)
	}
	_ = rt.Close(ctx)

	runner := cliFakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{ExitCode: 1, Stderr: []byte("boom <test>")}, nil
	}}

	var out, errBuf bytes.Buffer
	// Non-strict exits 0 even on individual error.
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--account", "acct-agy-err", "--no-persist"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("non-strict expected nil err, got %v", err)
	}
	// Strict exits 1 on error.
	out.Reset()
	err = cmdProbeWithRunner(ctx, []string{"--home", home, "--account", "acct-agy-err", "--no-persist", "--strict", "--json"}, runner, &out, &errBuf)
	var ec *exitCodeError
	if !errors.As(err, &ec) || ec.code != 1 {
		t.Fatalf("strict expected exitCodeError(1), got %v", err)
	}
	if strings.Contains(out.String(), `\u003c`) {
		t.Fatalf("expected SetEscapeHTML(false), got %s", out.String())
	}

	// Invalid flags return exit code 2.
	for _, bad := range [][]string{
		{"--provider", "bogus"},
		{"--mode", "container"},
		{"--timeout", "-1s"},
		{"--no-such-flag"},
		{"positional"},
		{"--mode", "native", "--cached"},
	} {
		out.Reset()
		errBuf.Reset()
		err := cmdProbeWithRunner(ctx, bad, runner, &out, &errBuf)
		if !errors.As(err, &ec) || ec.code != 2 {
			t.Fatalf("args %v expected exitCodeError(2), got %v", bad, err)
		}
	}
}

func TestCmdProbeEphemeralNativeFallbackDoesNotCreateDB(t *testing.T) {
	home := t.TempDir()
	runner := cliFakeRunner{fn: func(_ context.Context, spec quota.RunSpec) (quota.RunResult, error) {
		if spec.Binary == "claude" {
			return quota.RunResult{ExitCode: 1, Stdout: []byte(`{"loggedIn":false}`)}, nil
		}
		return quota.RunResult{ExitCode: 1, Stderr: []byte("Error: not signed in")}, nil
	}}
	var out, errBuf bytes.Buffer
	if err := cmdProbeWithRunner(context.Background(), []string{"--home", home, "--provider", "claude", "--json"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("cmdProbe fallback: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, "runtime.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected runtime.db not to be created on fallback, stat err=%v", err)
	}
	var obs []quota.Observation
	if err := json.Unmarshal(out.Bytes(), &obs); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	if len(obs) != 1 || obs[0].AccountID != "native-claude" {
		t.Fatalf("unexpected fallback obs: %+v", obs)
	}
}
