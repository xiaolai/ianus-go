package claudestream

import (
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/xiaolai/ianus-go/pkg/dialect"
)

type writeDeadliner interface {
	SetWriteDeadline(time.Time) error
}

func (c *Client) writeJSON(ctx context.Context, sessionID, turnID string, v any, onBeforeWrite func()) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	line := make([]byte, len(payload)+1)
	copy(line, payload)
	line[len(payload)] = '\n'

	select {
	case c.writeSem <- struct{}{}:
	case <-c.closedCh:
		return dialect.ErrClientClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-c.writeSem }()

	select {
	case <-c.closedCh:
		return dialect.ErrClientClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if onBeforeWrite != nil {
		onBeforeWrite()
	}

	stopAfter := context.AfterFunc(ctx, func() {
		_ = c.shutdown(false)
	})
	var resetDeadline bool
	if wd, ok := c.w.(writeDeadliner); ok {
		if dl, hasDL := ctx.Deadline(); hasDL {
			if wd.SetWriteDeadline(dl) == nil {
				resetDeadline = true
			}
		}
	}

	n, err := c.w.Write(line)
	stopped := stopAfter()
	if resetDeadline && stopped && err == nil {
		if wd, ok := c.w.(writeDeadliner); ok {
			_ = wd.SetWriteDeadline(time.Time{})
		}
	}

	if err != nil || n < len(line) || !stopped {
		_ = c.shutdown(false)
		if cErr := ctx.Err(); cErr != nil {
			return cErr
		}
		if err != nil {
			select {
			case <-c.closedCh:
				return dialect.ErrClientClosed
			default:
			}
			return err
		}
		if n < len(line) {
			return io.ErrShortWrite
		}
		return dialect.ErrClientClosed
	}

	c.emitter.RawFrame(sessionID, turnID, dialect.DirectionClientToServer, payload)
	return nil
}
