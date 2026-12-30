package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/ipc"
	"github.com/xiaolai/ianus-go/pkg/pty"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
	ianussync "github.com/xiaolai/ianus-go/pkg/sync"
)

type consumerRunner struct{}

func (consumerRunner) Run(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
	return quota.RunResult{
		ExitCode: 1,
		Stdout:   []byte(`{"loggedIn":false,"authMethod":"none"}`),
	}, nil
}

func main() {
	home, err := os.MkdirTemp("", "ianus-consumer-*")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(home) }()

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.Clock = state.NewFakeClock(time.Unix(1767000000, 0).UTC())
	cfg.QuotaRunner = consumerRunner{}

	fr := rpc.NewFramer(strings.NewReader(`{"ok":true}`+"\n"), cfg.MaxFrameBytes, cfg.MaxJSONDepth)
	frame, err := fr.ReadFrame()
	if err != nil {
		panic(err)
	}

	// Smoke-check v1.0 public API surfaces without internal/ imports.
	var (
		_                                                                         = rpc.MaxUnixSunPathLen
		_ func(context.Context, string, rpc.WebSocketOptions) (*rpc.Conn, error)  = rpc.DialWebSocket
		_ func(context.Context, string, ...ipc.ClientOption) (*ipc.Client, error) = ipc.Dial
		_ ipc.ServerConfig
		_ ipc.Handler
		_ pty.Options
		_ pty.LoginRequest
		_ func(context.Context, pty.LoginRequest) (pty.LoginResult, error) = pty.LoginInteractive
	)
	if _, err := account.NewSharedSwitchLock(filepath.Join(home, "locks", "slot.lock")); err != nil {
		panic(err)
	}
	disj, err := account.CheckNamespaceDisjointness(
		account.NamespaceSpec{AccountID: "a1", Provider: account.ProviderCodex, Mode: state.IsolationIsolated, ProfileDir: filepath.Join(home, "a1")},
		account.NamespaceSpec{AccountID: "a2", Provider: account.ProviderCodex, Mode: state.IsolationIsolated, ProfileDir: filepath.Join(home, "a2")},
	)
	if err != nil || !disj.PathsDisjoint {
		panic(fmt.Sprintf("unexpected disjointness report: %+v err=%v", disj, err))
	}
	drift := runtime.CheckWire(context.Background(), runtime.WireCheckOptions{
		Runner: func(context.Context, string, []string) (string, string, error) {
			return "", "", os.ErrNotExist
		},
	})
	if !drift.ReadOnly {
		panic("CheckWire report must be read-only")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		panic(err)
	}
	// Type-check ForkSession and smoke-call PreviewSync on empty native dir.
	var _ func(context.Context, runtime.ForkSessionRequest) (runtime.Session, error) = rt.ForkSession
	emptyNative := filepath.Join(home, "native-empty")
	if err := os.MkdirAll(emptyNative, 0o700); err != nil {
		_ = rt.Close(ctx)
		panic(err)
	}
	if _, err := rt.PreviewSync(ctx, ianussync.Request{
		Provider:  account.ProviderCodex,
		AccountID: "consumer-sync-1",
		NativeDir: emptyNative,
	}); err != nil {
		_ = rt.Close(ctx)
		panic(err)
	}
	if _, err := ipc.Dial(ctx, filepath.Join(home, "missing.sock")); err == nil {
		_ = rt.Close(ctx)
		panic("expected ipc.Dial on missing socket to fail closed")
	}
	if _, err := pty.LoginInteractive(ctx, pty.LoginRequest{}); err == nil {
		_ = rt.Close(ctx)
		panic("expected pty.LoginInteractive with empty binary to fail closed")
	}

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "consumer-claude-1",
			Provider:  account.ProviderClaude,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthUnknown,
		},
	})
	if err != nil {
		_ = rt.Close(ctx)
		panic(err)
	}
	obs, err := rt.ProbeAccount(ctx, acct.AccountID, runtime.ProbeOptions{})
	if err != nil {
		_ = rt.Close(ctx)
		panic(err)
	}
	var _ quota.Observation = obs
	if obs.Availability != quota.AvailabilityObserved {
		_ = rt.Close(ctx)
		panic(fmt.Sprintf("unexpected probe availability: %+v", obs))
	}
	snaps, err := rt.GetQuotaSnapshot(ctx, acct.AccountID)
	if err != nil || len(snaps) != 1 {
		_ = rt.Close(ctx)
		panic(fmt.Sprintf("unexpected snapshots: len=%d err=%v", len(snaps), err))
	}
	doc, err := rt.Doctor(ctx)
	if err != nil {
		_ = rt.Close(ctx)
		panic(err)
	}
	if doc.Version != runtime.Version || doc.ActiveLeases == nil {
		_ = rt.Close(ctx)
		panic(fmt.Sprintf("unexpected doctor report: %+v", doc))
	}
	if err := rt.Close(ctx); err != nil {
		panic(err)
	}

	fmt.Printf("ianus-go %s frame=%s leases=%d probes=%d redacted=%q\n",
		doc.Version, frame, len(doc.ActiveLeases), len(snaps), activity.RedactText("Bearer example-secret"))
}
