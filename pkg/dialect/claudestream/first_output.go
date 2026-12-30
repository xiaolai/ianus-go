package claudestream

import "context"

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
