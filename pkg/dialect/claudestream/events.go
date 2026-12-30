package claudestream

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func (c *Client) readLoop() {
	defer c.wg.Done()
	for {
		raw, err := c.framer.ReadFrame()
		if err != nil {
			if errors.Is(err, rpc.ErrFrameTooLarge) || errors.Is(err, rpc.ErrDepthExceeded) || errors.Is(err, rpc.ErrInvalidJSON) {
				sid, tid := c.sessionAndTurn()
				c.emitter.ProtocolErr(sid, tid, err, nil)
				continue
			}
			_ = c.shutdown()
			return
		}

		sid, tid := c.sessionAndTurn()
		c.emitter.RawFrame(sid, tid, dialect.DirectionServerToClient, raw)

		var env inboundEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			c.emitter.ProtocolErr(sid, tid, fmt.Errorf("claudestream decode: %w", err), raw)
			continue
		}
		c.dispatch(env, raw)
	}
}

func (c *Client) dispatch(env inboundEnvelope, raw json.RawMessage) {
	switch env.Type {
	case "system":
		if env.Subtype == "init" {
			c.mu.Lock()
			if env.SessionID != "" {
				c.nativeSession = env.SessionID
			}
			if env.ClaudeCodeVersion != "" {
				c.agentVersion = env.ClaudeCodeVersion
			}
			if env.Model != "" {
				c.model = env.Model
			}
			c.mu.Unlock()
			sid, tid := c.sessionAndTurn()
			c.emitter.Event(activity.LevelL0, activity.KindSessionState, sid, tid, raw, raw)
		}
		// system:ui_invalidate (which can precede system:init under --bare)
		// and other system subtypes stay safely preserved as L2 raw.

	case "control_response":
		var resp controlResponseBody
		if err := json.Unmarshal(env.Response, &resp); err != nil {
			sid, tid := c.sessionAndTurn()
			c.emitter.ProtocolErr(sid, tid, fmt.Errorf("claudestream control_response: %w", err), raw)
			return
		}
		c.mu.Lock()
		ch, ok := c.pendingCtrl[resp.RequestID]
		if ok {
			delete(c.pendingCtrl, resp.RequestID)
		}
		c.mu.Unlock()
		if ok {
			ch <- resp
			close(ch)
		}

	case "control_request":
		task := controlTask{
			requestID: env.RequestID,
			request:   dialect.CloneRaw(env.Request),
			raw:       dialect.CloneRaw(raw),
		}
		select {
		case c.reqQueue <- task:
		case <-c.closedCh:
		default:
			c.writeControlError(env.RequestID, "control request queue full")
		}

	case "assistant":
		c.handleAssistant(env, raw)

	case "user":
		c.handleUser(env, raw)

	case "result":
		sid, tid := c.sessionAndTurn()
		status := mapResultStatus(env.Subtype, env.IsError, env.StopReason)
		if status == "failed" && c.isInterruptRequested() {
			status = "cancelled"
		}
		res := dialect.TurnResult{
			Status:            status,
			Summary:           env.Result,
			StopReason:        env.StopReason,
			Usage:             dialect.CloneRaw(env.Usage),
			PermissionDenials: dialect.CloneRaw(env.PermissionDenials),
		}
		if status == "failed" {
			if env.Subtype != "" && env.Subtype != "success" {
				res.Error = env.Subtype
			} else {
				res.Error = env.Result
			}
		}
		kind := activity.KindTurnCompleted
		switch status {
		case "failed":
			kind = activity.KindTurnFailed
		case "cancelled":
			kind = activity.KindTurnCancelled
		}
		c.emitter.Event(activity.LevelL0, kind, sid, tid, raw, raw)
		c.completeTurn(res)

	default:
		// Fail open on unknown frame types; L2 raw is already emitted verbatim.
	}
}

func (c *Client) handleAssistant(env inboundEnvelope, raw json.RawMessage) {
	var msg messagePayload
	if err := json.Unmarshal(env.Message, &msg); err != nil || len(msg.Content) == 0 {
		return
	}
	var blocks []contentBlock
	if err := json.Unmarshal(msg.Content, &blocks); err != nil {
		return
	}
	sid, tid := c.sessionAndTurn()
	for _, blk := range blocks {
		switch blk.Type {
		case "text":
			c.markFirstOutput()
			c.emitter.Event(activity.LevelL1, activity.KindMessageDelta, sid, tid, blk, raw)
		case "thinking":
			c.markFirstOutput()
			c.emitter.Event(activity.LevelL1, activity.KindThoughtDelta, sid, tid, blk, raw)
		case "tool_use":
			c.markFirstOutput()
			c.emitter.Event(activity.LevelL1, activity.KindToolStarted, sid, tid, blk, raw)
		}
	}
}

func (c *Client) handleUser(env inboundEnvelope, raw json.RawMessage) {
	var msg messagePayload
	if err := json.Unmarshal(env.Message, &msg); err != nil || len(msg.Content) == 0 {
		return
	}
	var blocks []contentBlock
	if err := json.Unmarshal(msg.Content, &blocks); err != nil {
		return
	}
	sid, tid := c.sessionAndTurn()
	for _, blk := range blocks {
		if blk.Type != "tool_result" {
			continue
		}
		c.emitter.Event(activity.LevelL1, activity.KindToolCompleted, sid, tid, struct {
			ToolUseID      string          `json:"tool_use_id"`
			Content        json.RawMessage `json:"content,omitempty"`
			IsError        bool            `json:"is_error"`
			ToolUseResult  json.RawMessage `json:"tool_use_result,omitempty"`
			ToolResultMeta json.RawMessage `json:"tool_result_meta,omitempty"`
		}{
			ToolUseID:      blk.ToolUseID,
			Content:        blk.Content,
			IsError:        blk.IsError,
			ToolUseResult:  env.ToolUseResult,
			ToolResultMeta: env.ToolResultMeta,
		}, raw)
	}
}

func (c *Client) controlWorker() {
	defer c.wg.Done()
	for {
		select {
		case <-c.closedCh:
			return
		case task := <-c.reqQueue:
			c.handleControlRequest(task)
		}
	}
}

func (c *Client) handleControlRequest(task controlTask) {
	var hdr controlSubtypeHeader
	if err := json.Unmarshal(task.request, &hdr); err != nil {
		c.writeControlError(task.requestID, "invalid control_request payload")
		return
	}
	if hdr.Subtype != "can_use_tool" {
		// Fail closed on unknown control_request subtypes (L2 raw already emitted).
		c.writeControlError(task.requestID, "unsupported control_request subtype: "+hdr.Subtype)
		return
	}

	var req canUseToolRequest
	if err := json.Unmarshal(task.request, &req); err != nil {
		c.writeControlError(task.requestID, "invalid can_use_tool payload")
		return
	}
	sid, tid := c.sessionAndTurn()
	summary := req.ToolName
	if req.Description != "" {
		summary = req.ToolName + ": " + req.Description
	}
	appReq := dialect.ApprovalRequest{
		TurnID:          tid,
		NativeRequestID: task.requestID,
		Kind:            "tool_permission",
		Summary:         summary,
		Raw:             dialect.CloneRaw(task.raw),
	}
	c.emitter.Event(activity.LevelL0, activity.KindApprovalReq, sid, tid, struct {
		NativeRequestID string `json:"native_request_id"`
		Kind            string `json:"kind"`
		ToolName        string `json:"tool_name"`
		Summary         string `json:"summary"`
		ToolUseID       string `json:"tool_use_id,omitempty"`
	}{
		NativeRequestID: task.requestID,
		Kind:            appReq.Kind,
		ToolName:        req.ToolName,
		Summary:         summary,
		ToolUseID:       req.ToolUseID,
	}, task.raw)

	if c.cb.Approvals == nil {
		c.writePermissionDeny(sid, tid, task.requestID, "no approval handler registered")
		return
	}

	dec, err := c.cb.Approvals.HandleApproval(c.ctx, appReq)
	if err != nil {
		c.writePermissionDeny(sid, tid, task.requestID, err.Error())
		return
	}

	switch dec.Kind {
	case dialect.ApprovalAllowOnce, dialect.ApprovalAllowSession:
		input := req.Input
		if len(input) == 0 {
			input = json.RawMessage(`{}`)
		}
		c.emitter.Event(activity.LevelL0, activity.KindApprovalRes, sid, tid, struct {
			NativeRequestID string `json:"native_request_id"`
			Behavior        string `json:"behavior"`
		}{NativeRequestID: task.requestID, Behavior: "allow"}, nil)
		_ = c.writeJSON(sid, tid, outboundControlResponse{
			Type: "control_response",
			Response: outboundControlResponseBody{
				Subtype:   "success",
				RequestID: task.requestID,
				Response: map[string]any{
					"behavior":     "allow",
					"updatedInput": input,
				},
			},
		})
	case dialect.ApprovalDeny, dialect.ApprovalCancel:
		reason := dec.Reason
		if reason == "" {
			reason = "permission denied"
		}
		c.writePermissionDeny(sid, tid, task.requestID, reason)
	default:
		c.writePermissionDeny(sid, tid, task.requestID, "permission denied")
	}
}

func (c *Client) writePermissionDeny(sid, tid, reqID, reason string) {
	c.emitter.Event(activity.LevelL0, activity.KindApprovalRes, sid, tid, struct {
		NativeRequestID string `json:"native_request_id"`
		Behavior        string `json:"behavior"`
		Message         string `json:"message"`
	}{NativeRequestID: reqID, Behavior: "deny", Message: reason}, nil)
	_ = c.writeJSON(sid, tid, outboundControlResponse{
		Type: "control_response",
		Response: outboundControlResponseBody{
			Subtype:   "success",
			RequestID: reqID,
			Response: map[string]any{
				"behavior": "deny",
				"message":  reason,
			},
		},
	})
}

func (c *Client) writeControlError(reqID, msg string) {
	sid, tid := c.sessionAndTurn()
	_ = c.writeJSON(sid, tid, outboundControlResponse{
		Type: "control_response",
		Response: outboundControlResponseBody{
			Subtype:   "error",
			RequestID: reqID,
			Error:     msg,
		},
	})
}
