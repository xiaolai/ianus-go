package acp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

const (
	maxSummaryBytes     = 64 * 1024
	drainNotifTimeout   = 2 * time.Second
	abandonCancelTimeout = 2 * time.Second
)

type activePrompt struct {
	sessionID      string
	turnID         string
	firstOutput    bool
	abandoned      bool
	done           bool
	wireDone       bool
	approvalCtx    context.Context
	cancelApproval context.CancelFunc
	summary        strings.Builder
	usage          json.RawMessage
}

type promptCallResult struct {
	resp promptResponse
	err  error
}

// StartTurn sends session/prompt on a connection-scoped background call and
// treats its RPC response as the sole completion frame.
func (c *Client) StartTurn(ctx context.Context, req dialect.StartTurnRequest) (dialect.TurnResult, error) {
	if err := ctx.Err(); err != nil {
		return dialect.TurnResult{}, err
	}
	if req.NativeID == "" {
		return dialect.TurnResult{}, fmt.Errorf("%w: empty native session id", dialect.ErrProtocol)
	}

	ap, err := c.registerPrompt(req)
	if err != nil {
		return dialect.TurnResult{}, err
	}

	c.emitter.Event(activity.LevelL0, activity.KindTurnStarted, req.SessionID, req.TurnID, struct {
		NativeID string `json:"native_id"`
	}{NativeID: req.NativeID}, nil)

	resCh := make(chan promptCallResult, 1)
	go c.runPromptCall(req, ap, resCh)

	var callRes promptCallResult
	select {
	case callRes = <-resCh:
	case <-ctx.Done():
		c.abandonPrompt(ctx, req.NativeID, ap)
		return dialect.TurnResult{}, ctx.Err()
	case <-c.doneCh:
		// rpc.Conn unblocks Call immediately once closedCh closes; wait so
		// activePrompts and any in-flight response are settled consistently.
		callRes = <-resCh
	}

	c.drainNotifications() //nolint:contextcheck // drains against connection ctx so completed turns are not truncated by caller ctx
	summary, fallbackUsage := c.finalizePrompt(req.NativeID, ap)
	if callRes.err != nil {
		return c.handlePromptError(req, callRes.err, summary, fallbackUsage)
	}

	usage := dialect.CloneRaw(callRes.resp.Usage)
	if isEmptyOrNullJSON(usage) {
		usage = fallbackUsage
	}
	status := mapStopReason(callRes.resp.StopReason)
	kind := activity.KindTurnCompleted
	if status == "cancelled" {
		kind = activity.KindTurnCancelled
	}
	c.emitter.Event(activity.LevelL0, kind, req.SessionID, req.TurnID, callRes.resp, nil)
	return dialect.TurnResult{
		Status:     status,
		Summary:    summary,
		StopReason: callRes.resp.StopReason,
		Usage:      usage,
	}, nil
}

func (c *Client) registerPrompt(req dialect.StartTurnRequest) (*activePrompt, error) {
	c.cancelMu.Lock()
	defer c.cancelMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, dialect.ErrClientClosed
	}
	if _, exists := c.activePrompts[req.NativeID]; exists {
		return nil, dialect.ErrTurnInProgress
	}
	approvalCtx, cancelApproval := context.WithCancel(c.ctx) //nolint:gosec // canceled in finalizePrompt, abandonPrompt, runPromptCall, or Close
	ap := &activePrompt{
		sessionID:      req.SessionID,
		turnID:         req.TurnID,
		approvalCtx:    approvalCtx,
		cancelApproval: cancelApproval,
	}
	c.activePrompts[req.NativeID] = ap
	if req.SessionID != "" {
		c.sessions[req.NativeID] = req.SessionID
	}
	c.wg.Add(1)
	return ap, nil
}

func (c *Client) runPromptCall(req dialect.StartTurnRequest, ap *activePrompt, resCh chan<- promptCallResult) {
	defer c.wg.Done()
	var resp promptResponse
	err := c.conn.Call(c.ctx, "session/prompt", promptParams{
		SessionID: req.NativeID,
		Prompt:    []contentBlock{{Type: "text", Text: req.Prompt}},
	}, &resp)

	c.mu.Lock()
	ap.wireDone = true
	shouldDelete := ap.abandoned && c.activePrompts[req.NativeID] == ap
	if shouldDelete {
		delete(c.activePrompts, req.NativeID)
	}
	c.mu.Unlock()
	if shouldDelete {
		ap.cancelApproval()
	}
	resCh <- promptCallResult{resp: resp, err: err}
}

func (c *Client) abandonPrompt(ctx context.Context, nativeID string, ap *activePrompt) {
	c.mu.Lock()
	ap.abandoned = true
	if ap.wireDone && c.activePrompts[nativeID] == ap {
		delete(c.activePrompts, nativeID)
	}
	c.mu.Unlock()
	ap.cancelApproval()

	c.cancelMu.Lock()
	c.mu.Lock()
	stillActive := !c.closed && c.activePrompts[nativeID] == ap && !ap.wireDone
	c.mu.Unlock()
	if stillActive {
		cancelCtx, cancelTimeout := context.WithTimeout(context.WithoutCancel(ctx), abandonCancelTimeout)
		_ = c.conn.Notify(cancelCtx, "session/cancel", sessionIDParams{SessionID: nativeID})
		cancelTimeout()
	}
	c.cancelMu.Unlock()
}

func (c *Client) drainNotifications() {
	drainCtx, cancel := context.WithTimeout(c.ctx, drainNotifTimeout)
	defer cancel()
	_ = c.conn.DrainNotifications(drainCtx)
}

func (c *Client) finalizePrompt(nativeID string, ap *activePrompt) (string, json.RawMessage) {
	c.mu.Lock()
	ap.done = true
	summary := ap.summary.String()
	usage := dialect.CloneRaw(ap.usage)
	if c.activePrompts[nativeID] == ap {
		delete(c.activePrompts, nativeID)
	}
	c.mu.Unlock()
	ap.cancelApproval()
	return summary, usage
}

func (c *Client) handlePromptError(req dialect.StartTurnRequest, err error, summary string, usage json.RawMessage) (dialect.TurnResult, error) {
	var rpcErr *rpc.RPCError
	if errors.As(err, &rpcErr) && rpcErr.Code == rpc.CodeRequestCancelled {
		res := dialect.TurnResult{
			Status:     "cancelled",
			Summary:    summary,
			StopReason: "cancelled",
			Usage:      usage,
		}
		c.emitter.Event(activity.LevelL0, activity.KindTurnCancelled, req.SessionID, req.TurnID, res, nil)
		return res, nil
	}
	mapped := c.wrapCallError("session/prompt", err)
	if errors.Is(mapped, dialect.ErrClientClosed) {
		res := dialect.TurnResult{
			Status:  "lost",
			Summary: summary,
			Error:   mapped.Error(),
			Usage:   usage,
		}
		c.emitter.Event(activity.LevelL0, activity.KindTurnLost, req.SessionID, req.TurnID, struct {
			Error string `json:"error"`
		}{Error: mapped.Error()}, nil)
		return res, dialect.ErrClientClosed
	}
	c.emitter.Event(activity.LevelL0, activity.KindTurnFailed, req.SessionID, req.TurnID, struct {
		Error string `json:"error"`
	}{Error: mapped.Error()}, nil)
	return dialect.TurnResult{
		Status:  "failed",
		Summary: summary,
		Error:   mapped.Error(),
		Usage:   usage,
	}, mapped
}

// CancelTurn sends the ACP session/cancel notification for nativeID.
// When turnID is non-empty, it rejects stale or mismatched turn IDs before
// dispatching session/cancel and serializes targeting against turn replacement.
func (c *Client) CancelTurn(ctx context.Context, nativeID, turnID string) error {
	c.cancelMu.Lock()
	defer c.cancelMu.Unlock()
	c.mu.Lock()
	closed := c.closed
	ap := c.activePrompts[nativeID]
	match := ap != nil && ap.turnID == turnID && !ap.abandoned && !ap.done
	c.mu.Unlock()
	if closed {
		return dialect.ErrClientClosed
	}
	if turnID != "" && !match {
		return fmt.Errorf("%w: %s", dialect.ErrTurnNotFound, turnID)
	}
	return c.wrapCallError("session/cancel", c.conn.Notify(ctx, "session/cancel", sessionIDParams{SessionID: nativeID}))
}

func (c *Client) markFirstOutput(nativeID string) {
	if c.cb.OnFirstOutput == nil {
		return
	}
	var turnID string
	c.mu.Lock()
	if ap, ok := c.activePrompts[nativeID]; ok && !ap.firstOutput && !ap.abandoned && !ap.done {
		ap.firstOutput = true
		turnID = ap.turnID
	}
	c.mu.Unlock()
	if turnID != "" {
		c.cb.OnFirstOutput(turnID)
	}
}

func (c *Client) recordMessageChunk(nativeID string, raw json.RawMessage) {
	text := extractChunkText(raw)
	if text == "" {
		return
	}
	c.mu.Lock()
	if ap, ok := c.activePrompts[nativeID]; ok && !ap.abandoned && !ap.done {
		appendBounded(&ap.summary, text, maxSummaryBytes)
	}
	c.mu.Unlock()
}

func (c *Client) recordUsageUpdate(nativeID string, raw json.RawMessage) {
	if isEmptyOrNullJSON(raw) {
		return
	}
	c.mu.Lock()
	if ap, ok := c.activePrompts[nativeID]; ok && !ap.abandoned && !ap.done {
		ap.usage = dialect.CloneRaw(raw)
	}
	c.mu.Unlock()
}

func appendBounded(b *strings.Builder, s string, limit int) {
	rem := limit - b.Len()
	if rem <= 0 || s == "" {
		return
	}
	if len(s) > rem {
		cut := rem
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut]
	}
	b.WriteString(s)
}

func isEmptyOrNullJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}
