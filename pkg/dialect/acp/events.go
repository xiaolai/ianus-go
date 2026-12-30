package acp

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func (c *Client) handleNotification(n rpc.IncomingNotification) {
	if n.Method != "session/update" {
		// Fail open: L2 raw frame already emitted verbatim by OnFrame.
		return
	}
	var p sessionUpdateParams
	if err := json.Unmarshal(n.Params, &p); err != nil {
		c.emitter.ProtocolErr("", "", fmt.Errorf("acp session/update: %w", err), n.Raw)
		return
	}
	var hdr sessionUpdateHeader
	if len(p.Update) > 0 {
		if err := json.Unmarshal(p.Update, &hdr); err != nil {
			c.emitter.ProtocolErr(c.sessionID(p.SessionID), "", fmt.Errorf("acp session/update payload: %w", err), n.Raw)
			return
		}
	}

	sid, tid := c.sessionAndTurn(p.SessionID)
	switch hdr.SessionUpdate {
	case "user_message_chunk":
		// Keep L2 raw frame only; do not emit echoed user text as assistant KindMessageDelta.
	case "compaction_summary_chunk":
		c.emitter.Event(activity.LevelL1, activity.KindMessageDelta, sid, tid, p.Update, n.Raw)
	case "agent_message_chunk":
		c.recordMessageChunk(p.SessionID, p.Update)
		c.markFirstOutput(p.SessionID)
		c.emitter.Event(activity.LevelL1, activity.KindMessageDelta, sid, tid, p.Update, n.Raw)
	case "agent_thought_chunk":
		c.markFirstOutput(p.SessionID)
		c.emitter.Event(activity.LevelL1, activity.KindThoughtDelta, sid, tid, p.Update, n.Raw)
	case "tool_call":
		c.markFirstOutput(p.SessionID)
		c.emitter.Event(activity.LevelL1, activity.KindToolStarted, sid, tid, p.Update, n.Raw)
	case "tool_call_update":
		c.markFirstOutput(p.SessionID)
		kind := activity.KindToolUpdated
		if hdr.Status == "completed" || hdr.Status == "failed" {
			kind = activity.KindToolCompleted
		}
		c.emitter.Event(activity.LevelL1, kind, sid, tid, p.Update, n.Raw)
	case "plan", "plan_update", "plan_removed":
		c.emitter.Event(activity.LevelL1, activity.KindPlanUpdated, sid, tid, p.Update, n.Raw)
	case "usage_update":
		c.recordUsageUpdate(p.SessionID, p.Update)
		c.emitter.Event(activity.LevelL1, activity.KindUsageUpdated, sid, tid, p.Update, n.Raw)
	case "available_commands_update", "current_mode_update", "config_option_update", "session_info_update", "compaction_update":
		c.emitter.Event(activity.LevelL0, activity.KindSessionState, sid, tid, p.Update, n.Raw)
	default:
		// Fail open on unknown sessionUpdate variants; L2 raw is already preserved.
	}
}

func (c *Client) handleRequest(ctx context.Context, req rpc.IncomingRequest) (any, *rpc.RPCError) {
	if req.Method != "session/request_permission" {
		return nil, &rpc.RPCError{
			Code:    rpc.CodeMethodNotFound,
			Message: "method not found: " + req.Method,
		}
	}

	var p permissionRequestParams
	if err := json.Unmarshal(req.Params, &p); err != nil {
		return nil, &rpc.RPCError{
			Code:    rpc.CodeInvalidParams,
			Message: "invalid session/request_permission params: " + err.Error(),
		}
	}

	ap, sid, tid, promptActive, approvalCtx := c.promptForApproval(p.SessionID)
	opts := make([]dialect.ApprovalOption, 0, len(p.Options))
	for _, o := range p.Options {
		opts = append(opts, dialect.ApprovalOption{
			OptionID: o.OptionID,
			Label:    o.Name,
			Kind:     o.Kind,
		})
	}
	summary := p.ToolCall.Title
	if summary == "" {
		summary = req.Method
	}
	appReq := dialect.ApprovalRequest{
		TurnID:          tid,
		NativeRequestID: req.ID.String(),
		Kind:            "tool_permission",
		Summary:         summary,
		Options:         opts,
		Raw:             dialect.CloneRaw(req.Raw),
	}
	c.emitter.Event(activity.LevelL0, activity.KindApprovalReq, sid, tid, struct {
		NativeRequestID string                   `json:"native_request_id"`
		Kind            string                   `json:"kind"`
		Summary         string                   `json:"summary"`
		Options         []dialect.ApprovalOption `json:"options,omitempty"`
	}{NativeRequestID: appReq.NativeRequestID, Kind: appReq.Kind, Summary: appReq.Summary, Options: appReq.Options}, req.Raw)

	if c.cb.Approvals == nil {
		return c.emitCancelledApproval(sid, tid, appReq.NativeRequestID, "no approval handler configured"), nil
	}
	if !promptActive || approvalCtx == nil {
		return c.emitCancelledApproval(sid, tid, appReq.NativeRequestID, "prompt no longer active"), nil
	}

	reqCtx, cancelReq := context.WithCancel(ctx)
	defer cancelReq()
	stopApproval := context.AfterFunc(approvalCtx, cancelReq) //nolint:contextcheck // approvalCtx is the per-turn cancellation signal derived from c.ctx; reqCtx inherits ctx
	defer stopApproval()

	dec, err := c.cb.Approvals.HandleApproval(reqCtx, appReq)
	if err != nil {
		c.emitter.Event(activity.LevelL0, activity.KindApprovalRes, sid, tid, struct {
			NativeRequestID string `json:"native_request_id"`
			Error           string `json:"error"`
		}{NativeRequestID: appReq.NativeRequestID, Error: err.Error()}, nil)
		return cancelledOutcome(), nil //nolint:nilerr // ACP permission failures fail closed with cancelled outcome
	}
	if !c.isPromptStillActive(p.SessionID, ap) {
		return c.emitCancelledApproval(sid, tid, appReq.NativeRequestID, "prompt no longer active"), nil
	}

	outcome := selectPermissionOutcome(p.Options, dec)
	c.emitter.Event(activity.LevelL0, activity.KindApprovalRes, sid, tid, struct {
		NativeRequestID string                       `json:"native_request_id"`
		Kind            dialect.ApprovalDecisionKind `json:"kind"`
		Outcome         any                          `json:"outcome"`
	}{NativeRequestID: appReq.NativeRequestID, Kind: dec.Kind, Outcome: outcome}, nil)
	return outcome, nil
}

func (c *Client) promptForApproval(nativeID string) (ap *activePrompt, sid, tid string, active bool, approvalCtx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur := c.activePrompts[nativeID]; cur != nil {
		return cur, cur.sessionID, cur.turnID, !cur.abandoned && !cur.done, cur.approvalCtx
	}
	return nil, c.sessions[nativeID], "", false, nil
}

func (c *Client) isPromptStillActive(nativeID string, ap *activePrompt) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return ap != nil && c.activePrompts[nativeID] == ap && !ap.abandoned && !ap.done
}

func (c *Client) emitCancelledApproval(sid, tid, reqID, reason string) map[string]any {
	outcome := cancelledOutcome()
	c.emitter.Event(activity.LevelL0, activity.KindApprovalRes, sid, tid, struct {
		NativeRequestID string `json:"native_request_id"`
		Error           string `json:"error"`
		Outcome         any    `json:"outcome"`
	}{NativeRequestID: reqID, Error: reason, Outcome: outcome}, nil)
	return outcome
}

func cancelledOutcome() map[string]any {
	return map[string]any{"outcome": map[string]string{"outcome": "cancelled"}}
}

func selectPermissionOutcome(options []PermissionOption, dec dialect.ApprovalDecision) map[string]any {
	if dec.Kind == dialect.ApprovalCancel {
		return cancelledOutcome()
	}
	if dec.OptionID != "" {
		for _, o := range options {
			if o.OptionID == dec.OptionID {
				return map[string]any{"outcome": map[string]string{"outcome": "selected", "optionId": o.OptionID}}
			}
		}
		return cancelledOutcome()
	}
	var wantKinds []string
	switch dec.Kind {
	case dialect.ApprovalAllowOnce:
		wantKinds = []string{"allow_once"}
	case dialect.ApprovalAllowSession:
		wantKinds = []string{"allow_always"}
	case dialect.ApprovalDeny:
		wantKinds = []string{"reject_once", "reject_always"}
	case dialect.ApprovalCancel:
		return cancelledOutcome()
	default:
		return cancelledOutcome()
	}
	for _, want := range wantKinds {
		for _, o := range options {
			if o.Kind == want {
				return map[string]any{"outcome": map[string]string{"outcome": "selected", "optionId": o.OptionID}}
			}
		}
	}
	return cancelledOutcome()
}
