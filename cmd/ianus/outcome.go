package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/ipc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func formatTurnHeader(turnID, sessionID, st, stopReason, outputSource, errorCode string, outputTrunc, summaryTrunc bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "turn=%s session=%s state=%s stop=%s", turnID, sessionID, st, stopReason)
	if outputSource != "" {
		fmt.Fprintf(&b, " source=%s", outputSource)
	}
	if errorCode != "" {
		fmt.Fprintf(&b, " error_code=%s", errorCode)
	}
	if outputTrunc {
		b.WriteString(" truncated=true")
	}
	if summaryTrunc {
		b.WriteString(" summary_truncated=true")
	}
	return b.String()
}

func resolveTurnDisplayText(ctx context.Context, rt *runtime.Runtime, res runtime.TurnResult) string {
	if res.State != state.TurnCompleted || res.Result.OutputSource == dialect.OutputConflict {
		return ""
	}
	if res.Result.Output != "" {
		return res.Result.Output
	}
	if res.Result.OutputSource != "" {
		return ""
	}
	if res.Result.Summary != "" {
		return res.Result.Summary
	}
	return collectTurnDeltas(ctx, rt, res.SessionID, res.TurnID)
}

func mapIPCConflict(c *dialect.OutputConflictDetail) *ipc.OutputConflict {
	if c == nil {
		return nil
	}
	return &ipc.OutputConflict{
		ThreadID:     c.ThreadID,
		NativeTurnID: c.NativeTurnID,
		ItemID:       c.ItemID,
		DeltaSHA256:  c.DeltaSHA256,
		DeltaBytes:   c.DeltaBytes,
		ItemSHA256:   c.ItemSHA256,
		ItemBytes:    c.ItemBytes,
	}
}
