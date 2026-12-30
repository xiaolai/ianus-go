package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func main() {
	cfg := runtime.DefaultConfig()
	clk := state.NewFakeClock(time.Unix(0, 0))
	cfg.Clock = clk

	fr := rpc.NewFramer(strings.NewReader(`{"ok":true}`+"\n"), cfg.MaxFrameBytes, cfg.MaxJSONDepth)
	frame, err := fr.ReadFrame()
	if err != nil {
		panic(err)
	}
	fmt.Printf("ianus-go %s frame=%s redacted=%q\n", runtime.Version, frame, activity.RedactText("Bearer example-secret"))
}
