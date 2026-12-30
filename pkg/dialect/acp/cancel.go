package acp

import (
	"context"
	"fmt"

	"github.com/xiaolai/ianus-go/pkg/dialect"
)

// CancelTurn sends the ACP session/cancel notification for nativeID.
// When an active prompt has not yet finished writing session/prompt to the
// wire, CancelTurn waits for ap.sent (or prompt completion, connection close,
// or caller ctx) and revalidates prompt identity before dispatching
// session/cancel so cancel never precedes prompt on the wire.
func (c *Client) CancelTurn(ctx context.Context, nativeID, turnID string) error {
	var waited *activePrompt
	for {
		c.cancelMu.Lock()
		c.mu.Lock()
		closed := c.closed
		ap := c.activePrompts[nativeID]
		if closed {
			c.mu.Unlock()
			c.cancelMu.Unlock()
			return dialect.ErrClientClosed
		}
		if err := ctx.Err(); err != nil {
			c.mu.Unlock()
			c.cancelMu.Unlock()
			return err
		}
		if turnID != "" {
			if ap == nil || ap.turnID != turnID || ap.abandoned || ap.done || (waited != nil && ap != waited) {
				c.mu.Unlock()
				c.cancelMu.Unlock()
				return fmt.Errorf("%w: %s", dialect.ErrTurnNotFound, turnID)
			}
		} else if waited != nil && (ap == nil || ap != waited || ap.abandoned || ap.done) {
			c.mu.Unlock()
			c.cancelMu.Unlock()
			return nil
		}
		if ap != nil && !ap.abandoned && !ap.done {
			if ap.wireDone {
				c.mu.Unlock()
				c.cancelMu.Unlock()
				return nil
			}
			select {
			case <-ap.sent:
			default:
				waited = ap
				sentCh := ap.sent
				wireDoneCh := ap.wireDoneCh
				c.mu.Unlock()
				c.cancelMu.Unlock()
				select {
				case <-sentCh:
					continue
				case <-wireDoneCh:
					return nil
				case <-c.doneCh:
					return dialect.ErrClientClosed
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		c.mu.Unlock()
		defer c.cancelMu.Unlock()
		return c.wrapCallError("session/cancel", c.conn.Notify(ctx, "session/cancel", sessionIDParams{SessionID: nativeID}))
	}
}
