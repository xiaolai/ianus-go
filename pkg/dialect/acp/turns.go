package acp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

const (
	drainNotifTimeout    = 2 * time.Second
	abandonCancelTimeout = 2 * time.Second
)

type activePrompt struct {
	sessionID      string
	turnID         string
	firstOutput    bool
	abandoned      bool
	done           bool
	wireDone       bool
	cleanedUp      bool
	sent           chan struct{}
	sentOnce       sync.Once
	wireDoneCh     chan struct{}
	approvalCtx    context.Context
	cancelApproval context.CancelFunc
	summary        dialect.BoundedUTF8
	output         dialect.BoundedUTF8
	outputBytes    int64
	usage          json.RawMessage
}

type promptSnapshot struct {
	summary      string
	summaryTrunc bool
	output       string
	outputTrunc  bool
	outputBytes  int64
	usage        json.RawMessage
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
	if err := c.launchPrompt(req, ap, resCh); err != nil { //nolint:contextcheck // prompt RPC intentionally uses connection ctx so caller ctx abandonment drains cleanly
		return dialect.TurnResult{}, err
	}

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

	drainErr := c.drainNotifications() //nolint:contextcheck // drains against connection ctx so completed turns are not truncated by caller ctx
	snap := c.finalizePrompt(req.NativeID, ap, drainErr)
	if callRes.err != nil {
		return c.handlePromptError(req, callRes.err, snap)
	}

	usage := dialect.CloneRaw(callRes.resp.Usage)
	if isEmptyOrNullJSON(usage) {
		usage = snap.usage
	}
	status := mapStopReason(callRes.resp.StopReason)
	kind := activity.KindTurnCompleted
	if status == "cancelled" {
		kind = activity.KindTurnCancelled
	}
	c.emitter.Event(activity.LevelL0, kind, req.SessionID, req.TurnID, callRes.resp, nil)
	res := dialect.TurnResult{
		Status:           status,
		Summary:          snap.summary,
		SummaryTruncated: snap.summaryTrunc,
		OutputSource:     dialect.OutputNone,
		StopReason:       callRes.resp.StopReason,
		Usage:            usage,
	}
	switch status {
	case "completed", "max_tokens", "max_turn_requests", "refusal":
		if snap.output != "" {
			res.Output = snap.output
			res.OutputBytes = snap.outputBytes
			res.OutputTruncated = snap.outputTrunc
			res.OutputSource = dialect.OutputDeltaOnly
		}
	}
	return res, nil
}

func (c *Client) registerPrompt(req dialect.StartTurnRequest) (*activePrompt, error) {
	c.cancelMu.Lock()
	defer c.cancelMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, dialect.ErrClientClosed
	}
	if c.taintedSessions[req.NativeID] {
		return nil, dialect.ErrTurnInProgress
	}
	if _, exists := c.activePrompts[req.NativeID]; exists {
		return nil, dialect.ErrTurnInProgress
	}
	approvalCtx, cancelApproval := context.WithCancel(c.ctx) //nolint:gosec // canceled in finalizePrompt, abandonPrompt, runPromptCall, or Close
	ap := &activePrompt{
		sessionID:      req.SessionID,
		turnID:         req.TurnID,
		sent:           make(chan struct{}),
		wireDoneCh:     make(chan struct{}),
		approvalCtx:    approvalCtx,
		cancelApproval: cancelApproval,
		summary:        dialect.NewBoundedUTF8(dialect.MaxSummaryBytes),
		output:         dialect.NewBoundedUTF8(dialect.MaxOutputBytes),
	}
	c.activePrompts[req.NativeID] = ap
	if req.SessionID != "" {
		c.sessions[req.NativeID] = req.SessionID
	}
	return ap, nil
}

func (c *Client) launchPrompt(req dialect.StartTurnRequest, ap *activePrompt, resCh chan<- promptCallResult) error {
	c.mu.Lock()
	if c.closed {
		if c.activePrompts[req.NativeID] == ap {
			delete(c.activePrompts, req.NativeID)
		}
		ap.done = true
		c.mu.Unlock()
		ap.cancelApproval()
		return dialect.ErrClientClosed
	}
	c.wg.Add(1)
	go c.runPromptCall(req, ap, resCh)
	c.mu.Unlock()
	return nil
}

func (c *Client) markPromptSent(raw json.RawMessage) {
	var frame struct {
		Method string `json:"method"`
		Params struct {
			SessionID string `json:"sessionId"`
		} `json:"params"`
	}
	if json.Unmarshal(raw, &frame) != nil || frame.Method != "session/prompt" || frame.Params.SessionID == "" {
		return
	}
	c.mu.Lock()
	ap := c.activePrompts[frame.Params.SessionID]
	c.mu.Unlock()
	if ap != nil {
		ap.sentOnce.Do(func() { close(ap.sent) })
	}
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
	close(ap.wireDoneCh)
	needCleanup := ap.abandoned && !ap.cleanedUp && c.activePrompts[req.NativeID] == ap
	if needCleanup {
		ap.cleanedUp = true
	}
	c.mu.Unlock()
	if needCleanup {
		c.cleanupAbandonedPrompt(req.NativeID, ap)
	}
	resCh <- promptCallResult{resp: resp, err: err}
}

func (c *Client) cleanupAbandonedPrompt(nativeID string, ap *activePrompt) {
	drainErr := c.drainNotifications()
	c.mu.Lock()
	if drainErr != nil && !errors.Is(drainErr, rpc.ErrConnClosed) {
		c.taintedSessions[nativeID] = true
	}
	if c.activePrompts[nativeID] == ap {
		delete(c.activePrompts, nativeID)
	}
	c.mu.Unlock()
	ap.cancelApproval()
}

func (c *Client) abandonPrompt(ctx context.Context, nativeID string, ap *activePrompt) {
	c.mu.Lock()
	ap.abandoned = true
	needCleanup := ap.wireDone && !ap.cleanedUp && c.activePrompts[nativeID] == ap
	if needCleanup {
		ap.cleanedUp = true
	}
	c.mu.Unlock()
	ap.cancelApproval()
	if needCleanup {
		c.cleanupAbandonedPrompt(nativeID, ap) //nolint:contextcheck // drains against connection ctx so abandoned cleanup is not skipped by caller ctx
		return
	}

	// Wait until session/prompt has actually finished writing to the wire
	// before dispatching session/cancel so cancel cannot precede prompt.
	cancelCtx, cancelTimeout := context.WithTimeout(context.WithoutCancel(ctx), abandonCancelTimeout)
	defer cancelTimeout()
	select {
	case <-ap.sent:
	case <-ap.wireDoneCh:
		return
	case <-c.doneCh:
		return
	case <-cancelCtx.Done():
		return
	}

	c.cancelMu.Lock()
	c.mu.Lock()
	stillActive := !c.closed && c.activePrompts[nativeID] == ap && !ap.wireDone
	c.mu.Unlock()
	if stillActive {
		_ = c.conn.Notify(cancelCtx, "session/cancel", sessionIDParams{SessionID: nativeID})
	}
	c.cancelMu.Unlock()
}

func (c *Client) drainNotifications() error {
	drainCtx, cancel := context.WithTimeout(c.ctx, drainNotifTimeout)
	defer cancel()
	return c.conn.DrainNotifications(drainCtx)
}

func (c *Client) finalizePrompt(nativeID string, ap *activePrompt, drainErr error) promptSnapshot {
	c.mu.Lock()
	ap.done = true
	snap := promptSnapshot{
		summary:      ap.summary.String(),
		summaryTrunc: ap.summary.Truncated(),
		output:       ap.output.String(),
		outputTrunc:  ap.output.Truncated(),
		outputBytes:  ap.outputBytes,
		usage:        dialect.CloneRaw(ap.usage),
	}
	if drainErr != nil && !errors.Is(drainErr, rpc.ErrConnClosed) {
		c.taintedSessions[nativeID] = true
	}
	if c.activePrompts[nativeID] == ap {
		delete(c.activePrompts, nativeID)
	}
	c.mu.Unlock()
	ap.cancelApproval()
	return snap
}

func (c *Client) handlePromptError(req dialect.StartTurnRequest, err error, snap promptSnapshot) (dialect.TurnResult, error) {
	var rpcErr *rpc.RPCError
	if errors.As(err, &rpcErr) && rpcErr.Code == rpc.CodeRequestCancelled {
		res := dialect.TurnResult{
			Status:           "cancelled",
			Summary:          snap.summary,
			SummaryTruncated: snap.summaryTrunc,
			OutputSource:     dialect.OutputNone,
			StopReason:       "cancelled",
			Usage:            snap.usage,
		}
		c.emitter.Event(activity.LevelL0, activity.KindTurnCancelled, req.SessionID, req.TurnID, res, nil)
		return res, nil
	}
	mapped := c.wrapCallError("session/prompt", err)
	if errors.Is(mapped, dialect.ErrClientClosed) {
		res := dialect.TurnResult{
			Status:           "lost",
			Summary:          snap.summary,
			SummaryTruncated: snap.summaryTrunc,
			OutputSource:     dialect.OutputNone,
			Error:            mapped.Error(),
			Usage:            snap.usage,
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
		Status:           "failed",
		Summary:          snap.summary,
		SummaryTruncated: snap.summaryTrunc,
		OutputSource:     dialect.OutputNone,
		Error:            mapped.Error(),
		Usage:            snap.usage,
	}, mapped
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
		ap.summary.WriteString(text)
		ap.output.WriteString(text)
		ap.outputBytes += int64(len(text))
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

func isEmptyOrNullJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}
