package main

import (
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestPublicAPIOnly(t *testing.T) {
	cfg := runtime.DefaultConfig()
	if cfg.MaxFrameBytes != rpc.DefaultMaxFrameBytes {
		t.Fatalf("MaxFrameBytes=%d want %d", cfg.MaxFrameBytes, rpc.DefaultMaxFrameBytes)
	}

	clk := state.NewFakeClock(time.Unix(100, 0))
	clk.Advance(5 * time.Second)
	if !clk.Now().Equal(time.Unix(105, 0)) {
		t.Fatalf("unexpected clock time: %v", clk.Now())
	}

	fr := rpc.NewFramer(strings.NewReader(`{"ok":true}`+"\n"), cfg.MaxFrameBytes, cfg.MaxJSONDepth)
	frame, err := fr.ReadFrame()
	if err != nil || string(frame) != `{"ok":true}` {
		t.Fatalf("ReadFrame() = %q, %v", frame, err)
	}

	if got := activity.RedactText("Bearer abcdefghijklmnop"); strings.Contains(got, "abcdefghijklmnop") {
		t.Fatalf("secret leaked: %q", got)
	}
}
