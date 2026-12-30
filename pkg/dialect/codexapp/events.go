package codexapp

import (
	"context"
	"encoding/json"
	"fmt"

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
		c.mu.Lock()
		if p.Turn.ID != "" && c.isAbandonedOrCompletedLocked(p.ThreadID, p.Turn.ID) {
			c.mu.Unlock()
			return
		}
		pt := c.activeTurns[p.ThreadID]
		sid, tid := c.sessionAndTurnLocked(p.ThreadID)
		var matched *deferredCompletion
		if pt != nil && !pt.done && pt.nativeTurnID == "" && p.Turn.ID != "" {
			matched = c.bindNativeTurnLocked(p.ThreadID, pt, p.Turn.ID)
		}
		c.mu.Unlock()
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
		status := mapTurnStatus(p.Turn.Status)
		res := dialect.TurnResult{Status: status}
		if p.Turn.Error != nil {
			res.Error = p.Turn.Error.Message
		}
		kind := activity.KindTurnCompleted
		switch status {
		case "failed":
			kind = activity.KindTurnFailed
		case "cancelled":
			kind = activity.KindTurnCancelled
		}
		c.completeTurn(p.ThreadID, p.Turn.ID, res, kind, n.Params, n.Raw)

	case "turn/plan/updated", "item/plan/delta":
		var p deltaEventParams
		_ = json.Unmarshal(n.Params, &p)
		if n.Method == "item/plan/delta" {
			c.markFirstOutput(p.ThreadID)
		}
		sid, tid := c.sessionAndTurn(p.ThreadID)
		c.emitter.Event(activity.LevelL1, activity.KindPlanUpdated, sid, tid, n.Params, n.Raw)

	case "item/started":
		var p itemEventParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid := c.sessionAndTurn(p.ThreadID)
		if p.Item.Type != "" && p.Item.Type != "userMessage" {
			c.markFirstOutput(p.ThreadID)
		}
		kind := activity.KindToolStarted
		if isSubagentItem(p.Item.Type) {
			kind = activity.KindSubagentStarted
		}
		c.emitter.Event(activity.LevelL1, kind, sid, tid, n.Params, n.Raw)

	case "item/completed":
		var p itemEventParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid := c.sessionAndTurn(p.ThreadID)
		kind := activity.KindToolCompleted
		if isSubagentItem(p.Item.Type) {
			kind = activity.KindSubagentDone
		}
		c.emitter.Event(activity.LevelL1, kind, sid, tid, n.Params, n.Raw)

	case "item/agentMessage/delta":
		var p deltaEventParams
		_ = json.Unmarshal(n.Params, &p)
		c.markFirstOutput(p.ThreadID)
		sid, tid := c.sessionAndTurn(p.ThreadID)
		c.emitter.Event(activity.LevelL1, activity.KindMessageDelta, sid, tid, n.Params, n.Raw)

	case "item/reasoning/textDelta", "item/reasoning/summaryTextDelta", "item/reasoning/summaryPartAdded":
		var p deltaEventParams
		_ = json.Unmarshal(n.Params, &p)
		c.markFirstOutput(p.ThreadID)
		sid, tid := c.sessionAndTurn(p.ThreadID)
		c.emitter.Event(activity.LevelL1, activity.KindThoughtDelta, sid, tid, n.Params, n.Raw)

	case "item/commandExecution/outputDelta",
		"item/commandExecution/terminalInteraction",
		"item/fileChange/outputDelta",
		"item/fileChange/patchUpdated",
		"item/mcpToolCall/progress":
		var p deltaEventParams
		_ = json.Unmarshal(n.Params, &p)
		c.markFirstOutput(p.ThreadID)
		sid, tid := c.sessionAndTurn(p.ThreadID)
		c.emitter.Event(activity.LevelL1, activity.KindToolUpdated, sid, tid, n.Params, n.Raw)

	case "thread/tokenUsage/updated":
		var p threadIDParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid := c.sessionAndTurn(p.ThreadID)
		c.emitter.Event(activity.LevelL1, activity.KindUsageUpdated, sid, tid, n.Params, n.Raw)

	case "thread/started", "thread/status/changed", "thread/closed", "thread/compacted":
		var p threadIDParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid := c.sessionAndTurn(p.ThreadID)
		c.emitter.Event(activity.LevelL0, activity.KindSessionState, sid, tid, n.Params, n.Raw)

	case "serverRequest/resolved":
		var p threadIDParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid := c.sessionAndTurn(p.ThreadID)
		c.emitter.Event(activity.LevelL0, activity.KindApprovalRes, sid, tid, n.Params, n.Raw)

	case "error":
		var p threadIDParams
		_ = json.Unmarshal(n.Params, &p)
		sid, tid := c.sessionAndTurn(p.ThreadID)
		c.emitter.Event(activity.LevelL0, activity.KindDiagnosticStderr, sid, tid, n.Params, n.Raw)

	default:
		// Fail open: L2 raw frame was already emitted verbatim by OnFrame.
		// Known housekeeping notices (e.g., remoteControl/status/changed) and
		// future schema additions never crash the session.
	}
}

func isSubagentItem(itemType string) bool {
	return itemType == "collabAgentToolCall" || itemType == "subAgentActivity"
}

func (c *Client) handleRequest(ctx context.Context, req rpc.IncomingRequest) (any, *rpc.RPCError) {
	switch req.Method {
	case "account/chatgptAuthTokens/refresh", "attestation/generate":
		// Fail closed: unimplemented reverse security/auth requests never auto-approve.
		return nil, &rpc.RPCError{
			Code:    rpc.CodeMethodNotFound,
			Message: "not implemented: " + req.Method,
		}
	case "item/commandExecution/requestApproval":
		return c.dispatchApproval(ctx, req, "command_exec", decisionResponse)
	case "item/fileChange/requestApproval":
		return c.dispatchApproval(ctx, req, "file_change", decisionResponse)
	case "execCommandApproval":
		return c.dispatchApproval(ctx, req, "command_exec", decisionResponse)
	case "applyPatchApproval":
		return c.dispatchApproval(ctx, req, "file_change", decisionResponse)
	case "item/permissions/requestApproval":
		return c.dispatchApproval(ctx, req, "permissions", permissionsResponse)
	case "item/tool/requestUserInput":
		return c.dispatchApproval(ctx, req, "user_input", userInputResponse)
	case "item/tool/call":
		return c.dispatchApproval(ctx, req, "tool_call", toolCallResponse)
	case "mcpServer/elicitation/request":
		return c.dispatchApproval(ctx, req, "elicitation", elicitationResponse)
	default:
		return nil, &rpc.RPCError{
			Code:    rpc.CodeMethodNotFound,
			Message: "method not found: " + req.Method,
		}
	}
}

type approvalResponder func(params approvalBaseParams, dec dialect.ApprovalDecision) (any, *rpc.RPCError)

func (c *Client) dispatchApproval(ctx context.Context, req rpc.IncomingRequest, kind string, respond approvalResponder) (any, *rpc.RPCError) {
	if c.cb.Approvals == nil {
		return nil, &rpc.RPCError{
			Code:    rpc.CodeMethodNotFound,
			Message: "no approval handler registered for " + req.Method,
		}
	}

	var p approvalBaseParams
	if len(req.Params) > 0 {
		_ = json.Unmarshal(req.Params, &p)
	}
	threadID := p.ThreadID
	if threadID == "" {
		threadID = p.ConversationID
	}
	sid, tid := c.sessionAndTurn(threadID)

	summary := p.Reason
	if summary == "" && len(p.Command) > 0 {
		summary = string(p.Command)
	}
	if summary == "" {
		summary = p.Message
	}
	if summary == "" {
		summary = req.Method
	}

	appReq := dialect.ApprovalRequest{
		TurnID:          tid,
		NativeRequestID: req.ID.String(),
		Kind:            kind,
		Summary:         summary,
		Raw:             dialect.CloneRaw(req.Raw),
	}
	c.emitter.Event(activity.LevelL0, activity.KindApprovalReq, sid, tid, struct {
		NativeRequestID string `json:"native_request_id"`
		Kind            string `json:"kind"`
		Summary         string `json:"summary"`
	}{NativeRequestID: appReq.NativeRequestID, Kind: appReq.Kind, Summary: appReq.Summary}, req.Raw)

	dec, err := c.cb.Approvals.HandleApproval(ctx, appReq)
	if err != nil {
		c.emitter.Event(activity.LevelL0, activity.KindApprovalRes, sid, tid, struct {
			NativeRequestID string `json:"native_request_id"`
			Error           string `json:"error"`
		}{NativeRequestID: req.ID.String(), Error: err.Error()}, nil)
		return nil, &rpc.RPCError{
			Code:    rpc.CodeRequestCancelled,
			Message: err.Error(),
		}
	}

	c.emitter.Event(activity.LevelL0, activity.KindApprovalRes, sid, tid, struct {
		NativeRequestID string                       `json:"native_request_id"`
		Kind            dialect.ApprovalDecisionKind `json:"kind"`
		Reason          string                       `json:"reason,omitempty"`
	}{NativeRequestID: req.ID.String(), Kind: dec.Kind, Reason: dec.Reason}, nil)

	return respond(p, dec)
}

func decisionResponse(_ approvalBaseParams, dec dialect.ApprovalDecision) (any, *rpc.RPCError) {
	var choice string
	switch dec.Kind {
	case dialect.ApprovalAllowOnce:
		choice = "accept"
	case dialect.ApprovalAllowSession:
		choice = "acceptForSession"
	case dialect.ApprovalDeny:
		choice = "decline"
	case dialect.ApprovalCancel:
		choice = "cancel"
	default:
		choice = "decline"
	}
	return map[string]string{"decision": choice}, nil
}

func permissionsResponse(p approvalBaseParams, dec dialect.ApprovalDecision) (any, *rpc.RPCError) {
	switch dec.Kind {
	case dialect.ApprovalAllowOnce:
		perms := p.Permissions
		if len(perms) == 0 {
			perms = json.RawMessage(`{}`)
		}
		return map[string]any{"permissions": perms}, nil
	case dialect.ApprovalAllowSession:
		perms := p.Permissions
		if len(perms) == 0 {
			perms = json.RawMessage(`{}`)
		}
		return map[string]any{"permissions": perms, "scope": "session"}, nil
	case dialect.ApprovalDeny, dialect.ApprovalCancel:
		return map[string]any{"permissions": json.RawMessage(`{}`)}, nil
	default:
		return map[string]any{"permissions": json.RawMessage(`{}`)}, nil
	}
}

func userInputResponse(_ approvalBaseParams, dec dialect.ApprovalDecision) (any, *rpc.RPCError) {
	switch dec.Kind {
	case dialect.ApprovalAllowOnce, dialect.ApprovalAllowSession:
		answers := dec.Answers
		if answers == nil {
			answers = map[string]any{}
		}
		return map[string]any{"answers": answers}, nil
	case dialect.ApprovalDeny, dialect.ApprovalCancel:
		return nil, &rpc.RPCError{Code: rpc.CodeRequestCancelled, Message: cancelReason(dec.Reason)}
	default:
		return nil, &rpc.RPCError{Code: rpc.CodeRequestCancelled, Message: "user input rejected"}
	}
}

func toolCallResponse(_ approvalBaseParams, dec dialect.ApprovalDecision) (any, *rpc.RPCError) {
	switch dec.Kind {
	case dialect.ApprovalAllowOnce, dialect.ApprovalAllowSession:
		if dec.Answers != nil {
			return dec.Answers, nil
		}
		return map[string]any{"errorMessage": "tool call approved without dynamic tool result"}, nil
	case dialect.ApprovalDeny, dialect.ApprovalCancel:
		return map[string]any{"errorMessage": cancelReason(dec.Reason)}, nil
	default:
		return map[string]any{"errorMessage": "tool call rejected"}, nil
	}
}

func elicitationResponse(_ approvalBaseParams, dec dialect.ApprovalDecision) (any, *rpc.RPCError) {
	switch dec.Kind {
	case dialect.ApprovalAllowOnce, dialect.ApprovalAllowSession:
		resp := map[string]any{"action": "accept"}
		if dec.Answers != nil {
			resp["content"] = dec.Answers
		}
		return resp, nil
	case dialect.ApprovalDeny:
		return map[string]any{"action": "decline"}, nil
	case dialect.ApprovalCancel:
		return map[string]any{"action": "cancel"}, nil
	default:
		return map[string]any{"action": "decline"}, nil
	}
}

func cancelReason(reason string) string {
	if reason == "" {
		return "request declined"
	}
	return reason
}
