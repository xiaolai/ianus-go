package claudestream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
)

// CancelTurn sends control_request subtype=interrupt and waits for control_response.
// When turnID is non-empty, it rejects stale or mismatched turn IDs before
// marking interruptRequested or writing on the wire, and serializes targeting
// against new turn admission.
func (c *Client) CancelTurn(ctx context.Context, _, turnID string) error {
	reqID := fmt.Sprintf("req_intr_%d", c.reqSeq.Add(1))
	ch := make(chan controlResponseBody, 1)

	c.cancelMu.Lock()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.cancelMu.Unlock()
		return dialect.ErrClientClosed
	}
	var pt *pendingTurn
	var sid, tid string
	if turnID != "" {
		if c.activeTurn == nil || c.activeTurn.turnID != turnID {
			c.mu.Unlock()
			c.cancelMu.Unlock()
			return fmt.Errorf("%w: %s", dialect.ErrTurnNotFound, turnID)
		}
		pt = c.activeTurn
		sid, tid = pt.sessionID, pt.turnID
	} else if c.activeTurn != nil {
		pt = c.activeTurn
		sid, tid = pt.sessionID, pt.turnID
	} else {
		sid = c.logicalSession
	}
	if err := ctx.Err(); err != nil {
		c.mu.Unlock()
		c.cancelMu.Unlock()
		return err
	}
	if pt != nil {
		pt.interruptRequested = true
	}
	c.pendingCtrl[reqID] = ch
	c.mu.Unlock()

	writeErr := c.writeJSON(sid, tid, outboundControlRequest{
		Type:      "control_request",
		RequestID: reqID,
		Request:   map[string]string{"subtype": "interrupt"},
	})
	c.cancelMu.Unlock()

	if writeErr != nil {
		c.deletePendingCtrl(reqID)
		c.clearInterruptRequested(pt)
		return writeErr
	}

	_, err := c.awaitControlResponse(ctx, reqID, ch)
	if err != nil && errors.Is(err, dialect.ErrProtocol) {
		c.clearInterruptRequested(pt)
	}
	return err
}

// Close closes the transport streams and waits for all internal goroutines.
func (c *Client) Close() error {
	err := c.shutdown(false)
	c.wg.Wait()
	return err
}

// Done returns a channel closed once shutdown begins.
func (c *Client) Done() <-chan struct{} {
	return c.closedCh
}

func (c *Client) shutdown(drainCompleted bool) error {
	var closeErr error
	c.closeOnce.Do(func() {
		var cancelApproval context.CancelFunc
		var dropped []firstOutputTask
		c.mu.Lock()
		c.closed = true
		for reqID, ch := range c.pendingCtrl {
			close(ch)
			delete(c.pendingCtrl, reqID)
		}
		if c.activeTurn != nil {
			cancelApproval = c.activeTurn.cancelApproval
			if !c.activeTurn.done {
				c.activeTurn.done = true
				c.activeTurn.ch <- turnOutcome{
					res: dialect.TurnResult{Status: "lost", Error: "connection closed"},
					err: dialect.ErrClientClosed,
				}
				close(c.activeTurn.ch)
			}
			c.activeTurn = nil
		}
		if drainCompleted && len(c.firstOutputQueue) > 0 {
			kept := c.firstOutputQueue[:0]
			for _, task := range c.firstOutputQueue {
				if task.completed && task.pt != nil && !task.pt.abandoned {
					kept = append(kept, task)
				} else {
					dropped = append(dropped, task)
				}
			}
			c.firstOutputQueue = kept
		} else {
			dropped = c.firstOutputQueue
			c.firstOutputQueue = nil
		}
		c.mu.Unlock()

		if cancelApproval != nil {
			cancelApproval()
		}
		for _, task := range dropped {
			close(task.done)
		}

		c.cancel()
		close(c.closedCh)

		if c.r != nil {
			closeErr = errors.Join(closeErr, c.r.Close())
		}
		if c.w != nil && any(c.w) != any(c.r) {
			closeErr = errors.Join(closeErr, c.w.Close())
		}
	})
	return closeErr
}

func (c *Client) removeTurn(pt *pendingTurn) {
	var cancelApproval context.CancelFunc
	c.mu.Lock()
	if c.activeTurn == pt {
		c.activeTurn = nil
	}
	if !pt.done {
		pt.done = true
		cancelApproval = pt.cancelApproval
		close(pt.ch)
	}
	c.mu.Unlock()
	if cancelApproval != nil {
		cancelApproval()
	}
}

// abandonTurn marks an active turn whose caller exited on ctx.Done() as
// abandoned while keeping c.activeTurn occupied until its wire result frame
// drains, preventing a subsequent StartTurn from misattributing that late result.
func (c *Client) abandonTurn(pt *pendingTurn) {
	var cancelApproval context.CancelFunc
	c.mu.Lock()
	if !pt.done {
		pt.done = true
		pt.abandoned = true
		cancelApproval = pt.cancelApproval
		close(pt.ch)
	}
	c.mu.Unlock()
	if cancelApproval != nil {
		cancelApproval()
	}
}

func (c *Client) handleResult(env inboundEnvelope, raw json.RawMessage) {
	c.mu.Lock()
	pt := c.activeTurn
	if pt == nil {
		c.mu.Unlock()
		return
	}
	sid, tid := pt.sessionID, pt.turnID
	abandoned := pt.abandoned
	interrupted := pt.interruptRequested
	alreadyDone := pt.done
	cancelApproval := pt.cancelApproval
	c.activeTurn = nil
	if !abandoned && !alreadyDone {
		pt.done = true
		for i := range c.firstOutputQueue {
			if c.firstOutputQueue[i].pt == pt {
				c.firstOutputQueue[i].completed = true
			}
		}
	}
	c.mu.Unlock()
	if cancelApproval != nil {
		cancelApproval()
	}

	origStatus := mapResultStatus(env.Subtype, env.IsError, env.StopReason)
	status := origStatus
	var authErr *dialect.AuthError
	if origStatus == "failed" {
		if code, ok := parseHTTPStatus(env.APIErrorStatus); ok && (code == 401 || code == 403) {
			msg := env.Result
			if msg == "" {
				msg = env.Subtype
			}
			if msg == "" {
				msg = fmt.Sprintf("HTTP %d", code)
			}
			authErr = &dialect.AuthError{
				Provider: dialect.ProviderClaude,
				Code:     code,
				Message:  msg,
			}
		} else if interrupted {
			status = "cancelled"
		}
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
	if hasJSONPayload(env.Usage) {
		c.emitter.Event(activity.LevelL1, activity.KindUsageUpdated, sid, tid, env.Usage, nil)
	}
	kind := activity.KindTurnCompleted
	switch status {
	case "failed":
		kind = activity.KindTurnFailed
	case "cancelled":
		kind = activity.KindTurnCancelled
	}
	c.emitter.Event(activity.LevelL0, kind, sid, tid, raw, nil)

	if authErr != nil && c.cb.OnAuthError != nil {
		c.cb.OnAuthError(dialect.ProviderClaude, authErr)
	}
	if abandoned || alreadyDone {
		return
	}
	var outErr error
	if authErr != nil {
		outErr = authErr
	}
	pt.ch <- turnOutcome{res: res, err: outErr}
	close(pt.ch)
}

func (c *Client) approvalTarget() (pt *pendingTurn, sid, tid string, appCtx context.Context, inactive bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pt = c.activeTurn
	if pt == nil || pt.done || pt.abandoned || pt.approvalCtx == nil {
		if pt != nil {
			return pt, pt.sessionID, pt.turnID, nil, true
		}
		return nil, c.logicalSession, "", nil, true
	}
	return pt, pt.sessionID, pt.turnID, pt.approvalCtx, false
}

func (c *Client) sessionAndTurn() (sessionID, turnID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeTurn != nil {
		return c.activeTurn.sessionID, c.activeTurn.turnID
	}
	return c.logicalSession, ""
}

func (c *Client) clearInterruptRequested(pt *pendingTurn) {
	if pt == nil {
		return
	}
	c.mu.Lock()
	if c.activeTurn == pt {
		pt.interruptRequested = false
	}
	c.mu.Unlock()
}

func (c *Client) markFirstOutput() {
	if c.cb.OnFirstOutput == nil {
		return
	}
	c.mu.Lock()
	if c.closed || c.activeTurn == nil || c.activeTurn.abandoned || c.activeTurn.firstOutput {
		c.mu.Unlock()
		return
	}
	done := make(chan struct{})
	c.activeTurn.firstOutput = true
	c.activeTurn.firstOutDone = done
	c.firstOutputQueue = append(c.firstOutputQueue, firstOutputTask{
		turnID: c.activeTurn.turnID,
		pt:     c.activeTurn,
		done:   done,
	})
	c.mu.Unlock()

	select {
	case c.firstOutputCh <- struct{}{}:
	default:
	}
}

func (c *Client) firstOutputWorker() {
	defer c.wg.Done()
	defer c.dropFirstOutputQueue()
	for {
		select {
		case <-c.closedCh:
			c.drainFirstOutputQueue(true)
			return
		case <-c.firstOutputCh:
			c.drainFirstOutputQueue(false)
		}
	}
}

func (c *Client) drainFirstOutputQueue(closing bool) {
	for {
		c.mu.Lock()
		if len(c.firstOutputQueue) == 0 {
			c.mu.Unlock()
			return
		}
		task := c.firstOutputQueue[0]
		if !closing && c.closed && !task.completed {
			c.mu.Unlock()
			return
		}
		c.firstOutputQueue[0] = firstOutputTask{}
		c.firstOutputQueue = c.firstOutputQueue[1:]
		skip := (task.pt != nil && task.pt.abandoned) || ((closing || c.closed) && !task.completed)
		task.pt = nil
		c.mu.Unlock()

		if !skip {
			c.cb.OnFirstOutput(task.turnID)
		}
		close(task.done)
	}
}

func (c *Client) dropFirstOutputQueue() {
	c.mu.Lock()
	dropped := c.firstOutputQueue
	c.firstOutputQueue = nil
	c.mu.Unlock()
	for _, task := range dropped {
		close(task.done)
	}
}

func (c *Client) waitFirstOutput(ctx context.Context, pt *pendingTurn) {
	c.mu.Lock()
	done := pt.firstOutDone
	c.mu.Unlock()
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
}
