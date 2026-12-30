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
	err := c.shutdown()
	c.wg.Wait()
	return err
}

// Done returns a channel closed once shutdown begins.
func (c *Client) Done() <-chan struct{} {
	return c.closedCh
}

func (c *Client) shutdown() error {
	var closeErr error
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		for reqID, ch := range c.pendingCtrl {
			close(ch)
			delete(c.pendingCtrl, reqID)
		}
		if c.activeTurn != nil {
			if !c.activeTurn.done {
				c.activeTurn.done = true
				c.activeTurn.ch <- dialect.TurnResult{Status: "lost", Error: "connection closed"}
				close(c.activeTurn.ch)
			}
			c.activeTurn = nil
		}
		dropped := c.firstOutputQueue
		c.firstOutputQueue = nil
		c.mu.Unlock()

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
	c.mu.Lock()
	if c.activeTurn == pt {
		c.activeTurn = nil
	}
	if !pt.done {
		pt.done = true
		close(pt.ch)
	}
	c.mu.Unlock()
}

// abandonTurn marks an active turn whose caller exited on ctx.Done() as
// abandoned while keeping c.activeTurn occupied until its wire result frame
// drains, preventing a subsequent StartTurn from misattributing that late result.
func (c *Client) abandonTurn(pt *pendingTurn) {
	c.mu.Lock()
	if !pt.done {
		pt.done = true
		pt.abandoned = true
		close(pt.ch)
	}
	c.mu.Unlock()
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
	c.activeTurn = nil
	if !abandoned && !alreadyDone {
		pt.done = true
	}
	c.mu.Unlock()

	status := mapResultStatus(env.Subtype, env.IsError, env.StopReason)
	if status == "failed" && interrupted {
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

	if abandoned || alreadyDone {
		return
	}
	pt.ch <- res
	close(pt.ch)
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
			return
		case <-c.firstOutputCh:
			for {
				c.mu.Lock()
				if c.closed || len(c.firstOutputQueue) == 0 {
					c.mu.Unlock()
					break
				}
				task := c.firstOutputQueue[0]
				c.firstOutputQueue[0] = firstOutputTask{}
				c.firstOutputQueue = c.firstOutputQueue[1:]
				c.mu.Unlock()

				c.cb.OnFirstOutput(task.turnID)
				close(task.done)
			}
		}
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
	case <-c.closedCh:
	}
}
