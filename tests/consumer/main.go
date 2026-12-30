package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func main() {
	home, err := os.MkdirTemp("", "ianus-consumer-*")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(home) }()

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.Clock = state.NewFakeClock(time.Unix(0, 0))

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

	fmt.Printf("ianus-go %s frame=%s leases=%d redacted=%q\n",
		doc.Version, frame, len(doc.ActiveLeases), activity.RedactText("Bearer example-secret"))
}
