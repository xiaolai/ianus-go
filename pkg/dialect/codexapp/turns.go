package codexapp

import (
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

func (c *Client) removeTurn(threadID string, pt *pendingTurn) {
	c.mu.Lock()
	if cur, ok := c.activeTurns[threadID]; ok && cur == pt {
		delete(c.activeTurns, threadID)
	}
	if !pt.done {
		pt.done = true
		close(pt.ch)
	}
	c.mu.Unlock()
}

// abandonTurn records an abandoned turn's nativeTurnID so delayed notifications
// for it can never match a subsequent turn. If the nativeTurnID is still unknown,
// the thread is tainted to reject admitting another turn onto an ambiguous wire.
func (c *Client) abandonTurn(threadID string, pt *pendingTurn) {
	c.mu.Lock()
	if cur, ok := c.activeTurns[threadID]; ok && cur == pt {
		delete(c.activeTurns, threadID)
	}
	if !pt.done {
		pt.done = true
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
}

func (c *Client) isAbandonedOrCompletedLocked(threadID, nativeTurnID string) bool {
	if c.lastCompleted[threadID] == nativeTurnID {
		return true
	}
	_, abandoned := c.abandonedNative[threadID][nativeTurnID]
	return abandoned
}

func (c *Client) bindNativeTurnLocked(threadID string, pt *pendingTurn, nativeTurnID string) *deferredCompletion {
	pt.nativeTurnID = nativeTurnID
	dc, ok := pt.deferred[nativeTurnID]
	pt.deferred = nil
	if !ok {
		return nil
	}
	dcCopy := dc
	pt.done = true
	c.lastCompleted[threadID] = nativeTurnID
	delete(c.activeTurns, threadID)
	return &dcCopy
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
	pt.done = true
	delete(c.activeTurns, threadID)
	c.mu.Unlock()

	c.emitAndFinish(pt, sid, tid, deferredCompletion{
		res:    res,
		kind:   kind,
		params: params,
		raw:    raw,
	})
}

func (c *Client) emitAndFinish(pt *pendingTurn, sid, tid string, dc deferredCompletion) {
	c.emitter.Event(activity.LevelL0, dc.kind, sid, tid, dc.params, dc.raw)
	pt.ch <- dc.res
	close(pt.ch)
}

func (c *Client) failAllTurns(reason string) {
	c.mu.Lock()
	for tid, pt := range c.activeTurns {
		if !pt.done {
			pt.done = true
			pt.ch <- dialect.TurnResult{Status: "lost", Error: reason}
			close(pt.ch)
		}
		delete(c.activeTurns, tid)
	}
	c.mu.Unlock()
}

func (c *Client) sessionAndTurn(threadID string) (sessionID, turnID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionAndTurnLocked(threadID)
}

func (c *Client) sessionAndTurnLocked(threadID string) (sessionID, turnID string) {
	if pt, ok := c.activeTurns[threadID]; ok {
		return pt.sessionID, pt.turnID
	}
	return c.sessions[threadID], ""
}

func (c *Client) markFirstOutput(threadID string) {
	if c.cb.OnFirstOutput == nil {
		return
	}
	var turnID string
	c.mu.Lock()
	if pt, ok := c.activeTurns[threadID]; ok && !pt.firstOutput {
		pt.firstOutput = true
		turnID = pt.turnID
	}
	c.mu.Unlock()
	if turnID != "" {
		c.cb.OnFirstOutput(turnID)
	}
}
