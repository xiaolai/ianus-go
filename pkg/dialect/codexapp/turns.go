package codexapp

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
)

type deferredCompletion struct {
	res    dialect.TurnResult
	kind   activity.Kind
	params json.RawMessage
	raw    json.RawMessage
}

func (c *Client) removeTurnResult(threadID string, pt *pendingTurn) (dialect.TurnResult, bool) {
	c.removeTurn(threadID, pt)
	res, ok := <-pt.ch
	return res, ok
}

func (c *Client) removeTurn(threadID string, pt *pendingTurn) {
	var cancel context.CancelFunc
	c.mu.Lock()
	if cur, ok := c.activeTurns[threadID]; ok && cur == pt {
		delete(c.activeTurns, threadID)
	}
	if !pt.done {
		pt.done = true
		pt.interruptRequested = false
		cancel = pt.cancelApproval
		close(pt.ch)
	}
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// abandonTurn records an abandoned turn's nativeTurnID so delayed notifications
// for it can never match a subsequent turn. If the nativeTurnID is still unknown,
// the thread is tainted to reject admitting another turn onto an ambiguous wire.
func (c *Client) abandonTurn(threadID string, pt *pendingTurn) {
	var cancel context.CancelFunc
	c.mu.Lock()
	if cur, ok := c.activeTurns[threadID]; ok && cur == pt {
		delete(c.activeTurns, threadID)
	}
	if !pt.done {
		pt.done = true
		pt.interruptRequested = false
		cancel = pt.cancelApproval
		close(pt.ch)
		if pt.nativeTurnID != "" {
			if c.abandonedNative[threadID] == nil {
				c.abandonedNative[threadID] = make(map[string]struct{})
			}
			c.abandonedNative[threadID][pt.nativeTurnID] = struct{}{}
		} else {
			c.taintedThreads[threadID] = true
		}
	}
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *Client) isAbandonedOrCompletedLocked(threadID, nativeTurnID string) bool {
	if c.lastCompleted[threadID] == nativeTurnID {
		return true
	}
	_, abandoned := c.abandonedNative[threadID][nativeTurnID]
	return abandoned
}

func (c *Client) bindNativeTurnLocked(threadID string, pt *pendingTurn, nativeTurnID string) (*deferredCompletion, context.CancelFunc) {
	if pt.nativeTurnID != "" {
		return nil, nil
	}
	pt.nativeTurnID = nativeTurnID
	dc, ok := pt.deferred[nativeTurnID]
	pt.deferred = nil
	if ok {
		dcCopy := dc
		dcCopy.res, dcCopy.kind = finalizeResultLocked(pt, dcCopy.res, dcCopy.kind)
		pt.done = true
		pt.interruptRequested = false
		c.lastCompleted[threadID] = nativeTurnID
		delete(c.activeTurns, threadID)
		return &dcCopy, pt.cancelApproval
	}
	if pt.interruptRequested && !c.closed {
		pt.interruptRequested = false
		c.wg.Add(1)
		go c.sendDeferredInterrupt(threadID, nativeTurnID)
	}
	return nil, nil
}

func (c *Client) completeTurn(
	threadID, nativeTurnID string,
	res dialect.TurnResult,
	kind activity.Kind,
	params, raw json.RawMessage,
) {
	c.mu.Lock()
	pt, ok := c.activeTurns[threadID]
	if !ok || pt.done {
		c.mu.Unlock()
		return
	}
	if nativeTurnID != "" {
		if c.isAbandonedOrCompletedLocked(threadID, nativeTurnID) {
			c.mu.Unlock()
			return
		}
		if pt.nativeTurnID == "" {
			if pt.deferred == nil {
				pt.deferred = make(map[string]deferredCompletion)
			}
			pt.deferred[nativeTurnID] = deferredCompletion{
				res:    res,
				kind:   kind,
				params: dialect.CloneRaw(params),
				raw:    dialect.CloneRaw(raw),
			}
			c.mu.Unlock()
			return
		}
		if pt.nativeTurnID != nativeTurnID {
			c.mu.Unlock()
			return
		}
		c.lastCompleted[threadID] = nativeTurnID
	} else if pt.nativeTurnID != "" || len(c.abandonedNative[threadID]) > 0 || c.taintedThreads[threadID] {
		c.mu.Unlock()
		return
	}
	sid, tid := pt.sessionID, pt.turnID
	res, kind = finalizeResultLocked(pt, res, kind)
	pt.done = true
	pt.interruptRequested = false
	cancel := pt.cancelApproval
	delete(c.activeTurns, threadID)
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}

	c.emitAndFinish(pt, sid, tid, deferredCompletion{
		res:    res,
		kind:   kind,
		params: params,
		raw:    raw,
	})
}

func finalizeResultLocked(pt *pendingTurn, res dialect.TurnResult, kind activity.Kind) (dialect.TurnResult, activity.Kind) {
	if pt.items != nil {
		if conflict := pt.items.firstConflict(); conflict != nil {
			res.Status = "failed"
			res.ErrorCode = "output_conflict"
			res.OutputSource = dialect.OutputConflict
			res.Conflict = conflict
			res.Output = ""
			res.Summary = ""
			res.OutputItemID = ""
			res.OutputBytes = 0
			res.OutputTruncated = false
			res.SummaryTruncated = false
			if res.Error == "" {
				res.Error = outputConflictMsg
			} else {
				res.Error = res.Error + "; " + outputConflictMsg
			}
			kind = activity.KindTurnFailed
		} else {
			if res.Status == "completed" {
				win, hasWin := pt.items.winner()
				if hasWin {
					res.Output = win.output
					res.OutputSource = win.source
					res.OutputItemID = win.itemID
					res.OutputBytes = win.outputBytes
					res.OutputTruncated = win.outputTruncated
					res.Summary = win.summary
					res.SummaryTruncated = win.summaryTruncated
				} else {
					res.Output = ""
					res.OutputSource = dialect.OutputNone
					res.OutputItemID = ""
					res.OutputBytes = 0
					res.OutputTruncated = false
					res.Summary = ""
					res.SummaryTruncated = false
				}
			} else {
				res.Output = ""
				res.OutputSource = dialect.OutputNone
				res.OutputItemID = ""
				res.OutputBytes = 0
				res.OutputTruncated = false
				res.Summary = ""
				res.SummaryTruncated = false
			}
		}
	}
	if res.Status != "completed" {
		res.Summary = ""
		res.SummaryTruncated = false
	}
	if len(res.Usage) == 0 && len(pt.lastUsage) > 0 {
		res.Usage = dialect.CloneRaw(pt.lastUsage)
	}
	return res, kind
}

func (c *Client) emitAndFinish(pt *pendingTurn, sid, tid string, dc deferredCompletion) {
	c.emitter.Event(activity.LevelL0, dc.kind, sid, tid, dc.params, dc.raw)
	pt.ch <- dc.res
	close(pt.ch)
}

func (c *Client) failAllTurns(reason string) {
	var cancels []context.CancelFunc
	c.mu.Lock()
	for tid, pt := range c.activeTurns {
		if !pt.done {
			pt.done = true
			pt.interruptRequested = false
			if pt.cancelApproval != nil {
				cancels = append(cancels, pt.cancelApproval)
			}
			pt.ch <- dialect.TurnResult{Status: "lost", Error: reason}
			close(pt.ch)
		}
		delete(c.activeTurns, tid)
	}
	c.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (c *Client) sessionAndTurnForNative(threadID, nativeTurnID string) (sessionID, turnID string, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionAndTurnForNativeLocked(threadID, nativeTurnID)
}

func (c *Client) sessionAndTurnForNativeLocked(threadID, nativeTurnID string) (sessionID, turnID string, ok bool) {
	if nativeTurnID != "" && c.isAbandonedOrCompletedLocked(threadID, nativeTurnID) {
		return "", "", false
	}
	if pt := c.activeTurns[threadID]; pt != nil && !pt.done {
		if nativeTurnID != "" && pt.nativeTurnID != "" && pt.nativeTurnID != nativeTurnID {
			return "", "", false
		}
		return pt.sessionID, pt.turnID, true
	}
	return c.sessions[threadID], "", true
}

func (c *Client) markFirstOutput(threadID, nativeTurnID string) {
	if c.cb.OnFirstOutput == nil {
		return
	}
	var turnID string
	c.mu.Lock()
	if nativeTurnID != "" && c.isAbandonedOrCompletedLocked(threadID, nativeTurnID) {
		c.mu.Unlock()
		return
	}
	if pt := c.activeTurns[threadID]; pt != nil && !pt.done && !pt.firstOutput {
		if nativeTurnID == "" || pt.nativeTurnID == "" || pt.nativeTurnID == nativeTurnID {
			pt.firstOutput = true
			turnID = pt.turnID
		}
	}
	c.mu.Unlock()
	if turnID != "" {
		c.cb.OnFirstOutput(turnID)
	}
}

func (c *Client) recordMessageDelta(threadID, nativeTurnID, itemID, delta string) (sessionID, turnID string, ok bool) {
	var firstTurnID string
	c.mu.Lock()
	sessionID, turnID, ok = c.sessionAndTurnForNativeLocked(threadID, nativeTurnID)
	if !ok {
		c.mu.Unlock()
		return "", "", false
	}
	if pt := c.activeTurns[threadID]; pt != nil && !pt.done {
		if pt.items == nil {
			pt.items = newItemTracker()
		}
		effTurnID := nativeTurnID
		if effTurnID == "" {
			effTurnID = pt.nativeTurnID
		}
		pt.items.recordDelta(threadID, effTurnID, itemID, delta)
		if c.cb.OnFirstOutput != nil && !pt.firstOutput {
			pt.firstOutput = true
			firstTurnID = pt.turnID
		}
	}
	c.mu.Unlock()
	if firstTurnID != "" {
		c.cb.OnFirstOutput(firstTurnID)
	}
	return sessionID, turnID, true
}

func (c *Client) recordItemStarted(threadID, nativeTurnID string, item itemEnvelope) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, _, ok := c.sessionAndTurnForNativeLocked(threadID, nativeTurnID); !ok {
		return
	}
	if pt := c.activeTurns[threadID]; pt != nil && !pt.done {
		if pt.items == nil {
			pt.items = newItemTracker()
		}
		pt.items.recordStarted(item)
	}
}

func (c *Client) recordItemCompleted(threadID, nativeTurnID string, item itemEnvelope) (sessionID, turnID string, payload messageCompletedPayload, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sessionID, turnID, ok = c.sessionAndTurnForNativeLocked(threadID, nativeTurnID)
	if !ok {
		return "", "", messageCompletedPayload{}, false
	}
	pt := c.activeTurns[threadID]
	if pt == nil || pt.done {
		return "", "", messageCompletedPayload{}, false
	}
	if pt.items == nil {
		pt.items = newItemTracker()
	}
	effTurnID := nativeTurnID
	if effTurnID == "" {
		effTurnID = pt.nativeTurnID
	}
	payload = pt.items.recordCompleted(threadID, effTurnID, item)
	return sessionID, turnID, payload, true
}

func (c *Client) recordUsage(threadID, nativeTurnID string, usage json.RawMessage) (sessionID, turnID string, ok bool) {
	trimmed := bytes.TrimSpace(usage)
	c.mu.Lock()
	sessionID, turnID, ok = c.sessionAndTurnForNativeLocked(threadID, nativeTurnID)
	if !ok {
		c.mu.Unlock()
		return "", "", false
	}
	if pt := c.activeTurns[threadID]; pt != nil && !pt.done && len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		pt.lastUsage = dialect.CloneRaw(trimmed)
	}
	c.mu.Unlock()
	return sessionID, turnID, true
}
