package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

func (c *Conn) readLoop() {
	gid := c.registerWorker()
	defer c.unregisterWorker(gid)
	for {
		raw, err := c.framer.ReadFrame()
		if err != nil {
			if errors.Is(err, ErrFrameTooLarge) || errors.Is(err, ErrDepthExceeded) || errors.Is(err, ErrInvalidJSON) {
				c.reportMalformed(err, nil)
				continue
			}
			c.shutdown(err, true)
			return
		}

		if c.opts.OnFrame != nil {
			cp := make([]byte, len(raw))
			copy(cp, raw)
			c.opts.OnFrame(ServerToClient, cp)
			select {
			case <-c.closedCh:
				return
			default:
			}
		}

		parsed, perr := classifyFrame(raw, c.opts.CodecMode)
		if perr != nil {
			c.reportMalformed(perr, raw)
			continue
		}

		switch parsed.kind {
		case frameResponse:
			c.handleResponse(parsed, raw)
		case frameRequest:
			c.handleRequest(parsed, raw)
		case frameNotification:
			if c.opts.OnNotification != nil {
				notif := IncomingNotification{
					Method: parsed.method,
					Params: parsed.params,
					Raw:    raw,
				}
				select {
				case c.notifQueue <- notifItem{notif: notif}:
				case <-c.closedCh:
					return
				default:
					c.reportMalformed(ErrInboundQueueFull, raw)
					c.shutdown(ErrInboundQueueFull, true)
					return
				}
			}
		}
		select {
		case <-c.closedCh:
			return
		default:
		}
	}
}

func (c *Conn) handleResponse(parsed parsedFrame, raw []byte) {
	key := CorrelationKey{Direction: ClientToServer, ID: parsed.id}
	c.mu.Lock()
	entry, ok := c.inFlight[key]
	if ok {
		delete(c.inFlight, key)
	}
	c.mu.Unlock()

	if !ok || entry == nil {
		c.reportMalformed(fmt.Errorf("%w: %s", ErrUnmatchedResponse, parsed.id.String()), raw)
		return
	}

	var res callResult
	if parsed.rpcErr != nil {
		res.err = parsed.rpcErr
	} else {
		res.result = parsed.result
	}
	select {
	case entry.ch <- res:
	default:
	}
	close(entry.ch)
}

func (c *Conn) handleRequest(parsed parsedFrame, raw []byte) {
	if c.opts.OnRequest == nil {
		c.sendErrorResponseNonBlocking(parsed.id, &RPCError{
			Code:    CodeMethodNotFound,
			Message: "method not found: " + parsed.method,
		})
		return
	}

	key := CorrelationKey{Direction: ServerToClient, ID: parsed.id}
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return
	}
	if _, exists := c.inFlight[key]; exists {
		c.mu.Unlock()
		c.reportMalformed(ErrDuplicateID, raw)
		return
	}
	c.inFlight[key] = nil
	c.mu.Unlock()

	task := inboundTask{
		key: key,
		req: IncomingRequest{
			ID:     parsed.id,
			Method: parsed.method,
			Params: parsed.params,
			Raw:    raw,
		},
	}

	select {
	case c.reqQueue <- task:
	case <-c.closedCh:
		c.deleteInFlight(key)
	default:
		c.deleteInFlight(key)
		c.reportMalformed(ErrInboundQueueFull, raw)
		c.sendErrorResponseNonBlocking(parsed.id, &RPCError{
			Code:    CodeInternalError,
			Message: "inbound request queue full",
		})
	}
}

func (c *Conn) sendErrorResponseNonBlocking(id ID, rpcErr *RPCError) {
	payload, err := json.Marshal(outboundErrorResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   rpcErr,
	})
	if err != nil {
		c.shutdown(err, true)
		return
	}
	if err := c.enqueueWrite(writeItem{data: payload, done: make(chan error, 1)}); err != nil {
		if !errors.Is(err, ErrConnClosed) {
			c.shutdown(err, true)
		}
	}
}

// DrainNotifications waits until all notifications queued before this call
// have finished executing in OnNotification. It returns nil immediately when
// no OnNotification handler is configured.
func (c *Conn) DrainNotifications(ctx context.Context) error {
	if c.notifQueue == nil {
		return nil
	}
	if gid, ok := currentGoroutineID(); ok && gid != 0 && gid == c.notifWorkerGID.Load() {
		return errors.New("rpc: cannot drain notifications from notification worker")
	}
	select {
	case <-c.closedCh:
		return ErrConnClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	barrier := make(chan struct{})
	select {
	case c.notifQueue <- notifItem{barrier: barrier}:
	case <-c.closedCh:
		return ErrConnClosed
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case <-barrier:
		return nil
	case <-c.closedCh:
		return ErrConnClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Conn) notifWorker() {
	gid := c.registerWorker()
	c.notifWorkerGID.Store(gid)
	defer func() {
		c.notifWorkerGID.Store(0)
		c.unregisterWorker(gid)
	}()
	for {
		select {
		case <-c.closedCh:
			return
		case item := <-c.notifQueue:
			select {
			case <-c.closedCh:
				return
			default:
			}
			if item.barrier != nil {
				close(item.barrier)
				continue
			}
			c.opts.OnNotification(item.notif)
		}
	}
}

func (c *Conn) inboundWorker() {
	gid := c.registerWorker()
	defer c.unregisterWorker(gid)
	for {
		select {
		case <-c.closedCh:
			return
		case task := <-c.reqQueue:
			select {
			case <-c.closedCh:
				c.deleteInFlight(task.key)
				return
			default:
			}

			res, rpcErr := c.opts.OnRequest(c.ctx, task.req)
			c.deleteInFlight(task.key)

			payload := marshalResponse(task.req.ID, res, rpcErr)
			item := writeItem{data: payload, done: make(chan error, 1)}
			select {
			case c.writeCh <- item:
			case <-c.closedCh:
				return
			}
			select {
			case werr := <-item.done:
				if werr != nil {
					c.reportMalformed(werr, payload)
				}
			case <-c.closedCh:
				return
			}
		}
	}
}

func (c *Conn) writeLoop() {
	gid := c.registerWorker()
	defer c.unregisterWorker(gid)
	for {
		select {
		case <-c.closedCh:
			c.drainWriteQueue()
			return
		case item := <-c.writeCh:
			select {
			case <-c.closedCh:
				item.done <- ErrConnClosed
				c.drainWriteQueue()
				return
			default:
			}
			if err := c.writeFrame(item.data); err != nil {
				item.done <- err
				c.shutdown(err, true)
				c.drainWriteQueue()
				return
			}
			item.done <- nil
		}
	}
}

func (c *Conn) writeFrame(data []byte) error {
	line := make([]byte, len(data)+1)
	copy(line, data)
	line[len(data)] = '\n'

	n, err := c.rw.Write(line)
	if err != nil {
		return err
	}
	if n < len(line) {
		return io.ErrShortWrite
	}
	if c.opts.OnFrame != nil {
		cp := make([]byte, len(data))
		copy(cp, data)
		c.opts.OnFrame(ClientToServer, cp)
	}
	return nil
}

func (c *Conn) drainWriteQueue() {
	for {
		select {
		case item := <-c.writeCh:
			item.done <- ErrConnClosed
		default:
			return
		}
	}
}

func (c *Conn) reportMalformed(err error, raw []byte) {
	if c.opts.OnMalformed == nil {
		return
	}
	var cp []byte
	if len(raw) > 0 {
		cp = make([]byte, len(raw))
		copy(cp, raw)
	}
	c.opts.OnMalformed(err, cp)
}
