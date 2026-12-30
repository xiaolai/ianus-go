package claudestream

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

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
			_ = c.shutdown(errors.Is(err, io.EOF))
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
			c.emitter.Event(activity.LevelL0, activity.KindSessionState, sid, tid, raw, nil)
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
		c.mu.Lock()
		turn := c.activeTurn
		c.mu.Unlock()
		task := controlTask{
			requestID: env.RequestID,
			request:   dialect.CloneRaw(env.Request),
			raw:       dialect.CloneRaw(raw),
			turn:      turn,
		}
		select {
		case c.reqQueue <- task:
		case <-c.closedCh:
		default:
			c.writeControlError(env.RequestID, "control request queue full")
		}

	case "assistant":
		c.handleAssistant(env)

	case "user":
		c.handleUser(env)

	case "result":
		c.handleResult(env, raw)

	default:
		// Fail open on unknown frame types; L2 raw is already emitted verbatim.
	}
}

func (c *Client) handleAssistant(env inboundEnvelope) {
	var msg messagePayload
	if err := json.Unmarshal(env.Message, &msg); err != nil {
		return
	}
	sid, tid := c.sessionAndTurn()
	if hasJSONPayload(msg.Usage) {
		c.emitter.Event(activity.LevelL1, activity.KindUsageUpdated, sid, tid, msg.Usage, nil)
	}
	if len(msg.Content) == 0 {
		return
	}
	var blocks []contentBlock
	if err := json.Unmarshal(msg.Content, &blocks); err != nil {
		return
	}
	for _, blk := range blocks {
		switch blk.Type {
		case "text":
			c.markFirstOutput()
			c.emitter.Event(activity.LevelL1, activity.KindMessageDelta, sid, tid, blk, nil)
		case "thinking":
			c.markFirstOutput()
			c.emitter.Event(activity.LevelL1, activity.KindThoughtDelta, sid, tid, blk, nil)
		case "tool_use":
			c.markFirstOutput()
			c.emitter.Event(activity.LevelL1, activity.KindToolStarted, sid, tid, blk, nil)
		}
	}
}

func (c *Client) handleUser(env inboundEnvelope) {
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
		}, nil)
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
	pt, sid, tid, appCtx, inactive := c.approvalTarget()
	if task.turn == nil || task.turn != pt {
		inactive = true
	}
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
	}, nil)

	if inactive {
		c.writePermissionDeny(sid, tid, task.requestID, "no active turn")
		return
	}
	if c.cb.Approvals == nil {
		c.writePermissionDeny(sid, tid, task.requestID, "no approval handler registered")
		return
	}
	if err := appCtx.Err(); err != nil {
		c.writePermissionDeny(sid, tid, task.requestID, err.Error())
		return
	}

	dec, err := c.cb.Approvals.HandleApproval(appCtx, appReq)
	if err != nil {
		c.writePermissionDeny(sid, tid, task.requestID, err.Error())
		return
	}
	c.mu.Lock()
	stale := c.activeTurn != pt || pt.done || pt.abandoned
	c.mu.Unlock()
	if stale {
		c.writePermissionDeny(sid, tid, task.requestID, "turn no longer active")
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
		_ = c.writeJSON(c.ctx, sid, tid, outboundControlResponse{
			Type: "control_response",
			Response: outboundControlResponseBody{
				Subtype:   "success",
				RequestID: task.requestID,
				Response: map[string]any{
					"behavior":     "allow",
					"updatedInput": input,
				},
			},
		}, nil)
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
	_ = c.writeJSON(c.ctx, sid, tid, outboundControlResponse{
		Type: "control_response",
		Response: outboundControlResponseBody{
			Subtype:   "success",
			RequestID: reqID,
			Response: map[string]any{
				"behavior": "deny",
				"message":  reason,
			},
		},
	}, nil)
}

func (c *Client) writeControlError(reqID, msg string) {
	sid, tid := c.sessionAndTurn()
	_ = c.writeJSON(c.ctx, sid, tid, outboundControlResponse{
		Type: "control_response",
		Response: outboundControlResponseBody{
			Subtype:   "error",
			RequestID: reqID,
			Error:     msg,
		},
	}, nil)
}
