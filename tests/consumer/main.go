package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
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

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		panic(err)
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
