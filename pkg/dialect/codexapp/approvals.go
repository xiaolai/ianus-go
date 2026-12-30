package codexapp

import (
	"context"
	"encoding/json"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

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

	sid, tid, turnCtx, rejected := c.resolveApprovalTarget(threadID, p.TurnID)
	if rejected {
		return nil, &rpc.RPCError{
			Code:    rpc.CodeRequestCancelled,
			Message: "turn closed or mismatched for " + req.Method,
		}
	}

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

	appCtx := ctx
	if turnCtx != nil {
		if err := turnCtx.Err(); err != nil {
			return nil, &rpc.RPCError{Code: rpc.CodeRequestCancelled, Message: err.Error()}
		}
		var cancel context.CancelFunc
		appCtx, cancel = context.WithCancel(ctx)
		stop := context.AfterFunc(turnCtx, cancel) //nolint:contextcheck // links per-turn approval context with rpc request context
		defer func() {
			stop()
			cancel()
		}()
	}

	dec, err := c.cb.Approvals.HandleApproval(appCtx, appReq)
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
	if turnCtx != nil && turnCtx.Err() != nil {
		return nil, &rpc.RPCError{
			Code:    rpc.CodeRequestCancelled,
			Message: turnCtx.Err().Error(),
		}
	}

	c.emitter.Event(activity.LevelL0, activity.KindApprovalRes, sid, tid, struct {
		NativeRequestID string                       `json:"native_request_id"`
		Kind            dialect.ApprovalDecisionKind `json:"kind"`
		Reason          string                       `json:"reason,omitempty"`
	}{NativeRequestID: req.ID.String(), Kind: dec.Kind, Reason: dec.Reason}, nil)

	return respond(p, dec)
}

func (c *Client) resolveApprovalTarget(threadID, nativeTurnID string) (sid, tid string, turnCtx context.Context, rejected bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if nativeTurnID != "" && c.isAbandonedOrCompletedLocked(threadID, nativeTurnID) {
		return "", "", nil, true
	}
	pt := c.activeTurns[threadID]
	if pt != nil {
		if pt.done {
			return "", "", nil, true
		}
		if nativeTurnID != "" && pt.nativeTurnID != "" && pt.nativeTurnID != nativeTurnID {
			return "", "", nil, true
		}
		return pt.sessionID, pt.turnID, pt.approvalCtx, false
	}
	if nativeTurnID != "" || c.taintedThreads[threadID] {
		return "", "", nil, true
	}
	return c.sessions[threadID], "", nil, false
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
