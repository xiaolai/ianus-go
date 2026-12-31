package codexapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func (c *Client) handleNotification(n rpc.IncomingNotification) {
	switch n.Method {
	case "turn/started":
		var p turnEventParams
		if err := json.Unmarshal(n.Params, &p); err != nil {
			c.emitter.ProtocolErr("", "", fmt.Errorf("codexapp turn/started: %w", err), n.Raw)
			return
		}
		var matched *deferredCompletion
		var cancelMatched context.CancelFunc
		c.mu.Lock()
		sid, tid, ok := c.sessionAndTurnForNativeLocked(p.ThreadID, p.Turn.ID)
		if !ok {
			c.mu.Unlock()
			return
		}
		pt := c.activeTurns[p.ThreadID]
		if pt != nil && !pt.done && pt.nativeTurnID == "" && p.Turn.ID != "" {
			matched, cancelMatched = c.bindNativeTurnLocked(p.ThreadID, pt, p.Turn.ID)
		}
		c.mu.Unlock()
		if cancelMatched != nil {
			cancelMatched()
		}
		c.emitter.Event(activity.LevelL0, activity.KindTurnStarted, sid, tid, n.Params, n.Raw)
		if matched != nil {
			c.emitAndFinish(pt, sid, tid, *matched)
		}

	case "turn/completed":
		var p turnEventParams
		if err := json.Unmarshal(n.Params, &p); err != nil {
			c.emitter.ProtocolErr("", "", fmt.Errorf("codexapp turn/completed: %w", err), n.Raw)
			return
		}
		status, errCode, errMsg := turnStatusOutcome(p.Turn.Status)
		res := dialect.TurnResult{
			Status:     status,
			StopReason: p.Turn.Status,
			ErrorCode:  errCode,
		}
		if p.Turn.Error != nil && p.Turn.Error.Message != "" {
			res.Error = p.Turn.Error.Message
		} else if errMsg != "" {
			res.Error = errMsg
		}
		kind := activity.KindTurnFailed
		switch status {
		case "completed":
			kind = activity.KindTurnCompleted
		case "cancelled":
			kind = activity.KindTurnCancelled
		}
		c.completeTurn(p.ThreadID, p.Turn.ID, res, kind, n.Params, n.Raw)

	case "turn/plan/updated", "item/plan/delta":
		var p deltaEventParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid, ok := c.sessionAndTurnForNative(p.ThreadID, p.TurnID)
		if !ok {
			return
		}
		if n.Method == "item/plan/delta" {
			c.markFirstOutput(p.ThreadID, p.TurnID)
		}
		c.emitter.Event(activity.LevelL1, activity.KindPlanUpdated, sid, tid, n.Params, n.Raw)

	case "item/started":
		c.handleItemEvent(n, false)

	case "item/completed":
		c.handleItemEvent(n, true)

	case "item/agentMessage/delta":
		var p deltaEventParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid, ok := c.recordMessageDelta(p.ThreadID, p.TurnID, p.ItemID, p.Delta)
		if !ok {
			return
		}
		c.emitter.Event(activity.LevelL1, activity.KindMessageDelta, sid, tid, n.Params, n.Raw)

	case "item/reasoning/textDelta", "item/reasoning/summaryTextDelta", "item/reasoning/summaryPartAdded":
		var p deltaEventParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid, ok := c.sessionAndTurnForNative(p.ThreadID, p.TurnID)
		if !ok {
			return
		}
		c.markFirstOutput(p.ThreadID, p.TurnID)
		c.emitter.Event(activity.LevelL1, activity.KindThoughtDelta, sid, tid, n.Params, n.Raw)

	case "item/commandExecution/outputDelta",
		"item/commandExecution/terminalInteraction",
		"item/fileChange/outputDelta",
		"item/fileChange/patchUpdated",
		"item/mcpToolCall/progress":
		var p deltaEventParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid, ok := c.sessionAndTurnForNative(p.ThreadID, p.TurnID)
		if !ok {
			return
		}
		c.markFirstOutput(p.ThreadID, p.TurnID)
		c.emitter.Event(activity.LevelL1, activity.KindToolUpdated, sid, tid, n.Params, n.Raw)

	case "thread/tokenUsage/updated":
		var p tokenUsageEventParams
		_ = json.Unmarshal(n.Params, &p)
		usage := p.TokenUsage
		trimmed := bytes.TrimSpace(usage)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			usage = n.Params
		}
		sid, tid, ok := c.recordUsage(p.ThreadID, p.TurnID, usage)
		if !ok {
			return
		}
		c.emitter.Event(activity.LevelL1, activity.KindUsageUpdated, sid, tid, n.Params, n.Raw)

	case "thread/started", "thread/status/changed", "thread/closed", "thread/compacted":
		var p threadIDParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid, ok := c.sessionAndTurnForNative(p.ThreadID, p.TurnID)
		if !ok {
			return
		}
		c.emitter.Event(activity.LevelL0, activity.KindSessionState, sid, tid, n.Params, n.Raw)

	case "serverRequest/resolved":
		var p threadIDParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid, ok := c.sessionAndTurnForNative(p.ThreadID, p.TurnID)
		if !ok {
			return
		}
		c.emitter.Event(activity.LevelL0, activity.KindApprovalRes, sid, tid, n.Params, n.Raw)

	case "error":
		var p threadIDParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid, ok := c.sessionAndTurnForNative(p.ThreadID, p.TurnID)
		if !ok {
			return
		}
		c.emitter.Event(activity.LevelL0, activity.KindDiagnosticStderr, sid, tid, n.Params, n.Raw)

	case "account/rateLimits/updated", "account/updated", "account/login/completed":
		if c.cb.OnQuotaSignal != nil {
			c.cb.OnQuotaSignal(dialect.ProviderCodex, n.Method, dialect.CloneRaw(n.Params))
		}

	default:
		// Fail open: L2 raw frame was already emitted verbatim by OnFrame.
		// Known housekeeping notices (e.g., remoteControl/status/changed) and
		// future schema additions never crash the session.
	}
}

func (c *Client) handleItemEvent(n rpc.IncomingNotification, completed bool) {
	var p itemEventParams
	_ = json.Unmarshal(n.Params, &p)
	sid, tid, ok := c.sessionAndTurnForNative(p.ThreadID, p.TurnID)
	if !ok {
		return
	}
	switch p.Item.Type {
	case "commandExecution",
		"fileChange",
		"mcpToolCall",
		"dynamicToolCall",
		"webSearch",
		"imageView",
		"imageGeneration",
		"functionCallOutput":
		c.markFirstOutput(p.ThreadID, p.TurnID)
		kind := activity.KindToolStarted
		if completed {
			kind = activity.KindToolCompleted
		}
		c.emitter.Event(activity.LevelL1, kind, sid, tid, n.Params, n.Raw)
	case "collabAgentToolCall", "subAgentActivity":
		c.markFirstOutput(p.ThreadID, p.TurnID)
		kind := activity.KindSubagentStarted
		if completed {
			kind = activity.KindSubagentDone
		}
		c.emitter.Event(activity.LevelL1, kind, sid, tid, n.Params, n.Raw)
	case "plan":
		c.emitter.Event(activity.LevelL1, activity.KindPlanUpdated, sid, tid, n.Params, n.Raw)
	case "agentMessage":
		if hasItemContent(p.Item) {
			c.markFirstOutput(p.ThreadID, p.TurnID)
		}
		if !completed {
			c.recordItemStarted(p.ThreadID, p.TurnID, p.Item)
			return
		}
		mcSid, mcTid, payload, mcOK := c.recordItemCompleted(p.ThreadID, p.TurnID, p.Item)
		if mcOK && mcSid != "" && mcTid != "" {
			c.emitter.Event(activity.LevelL1, activity.KindMessageCompleted, mcSid, mcTid, payload, nil)
		}
	case "userMessage", "hookPrompt", "contextCompaction", "enteredReviewMode", "exitedReviewMode":
		// Non-output lifecycle items: never emit KindTool* or trigger first output.
	default:
		// Unknown item types stay preserved in L2 raw without misclassifying as KindTool*.
	}
}

func hasItemContent(item itemEnvelope) bool {
	if item.Text != nil && strings.TrimSpace(*item.Text) != "" {
		return true
	}
	trimmed := bytes.TrimSpace(item.Content)
	return len(trimmed) > 0 &&
		!bytes.Equal(trimmed, []byte("null")) &&
		!bytes.Equal(trimmed, []byte(`""`)) &&
		!bytes.Equal(trimmed, []byte("[]"))
}
