//go:build windows

package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
)

// Subscription streams Event and LagNotice items from events.subscribe.
type Subscription struct {
	client *Client
	conn   *pipeConn
	ch     chan StreamMessage
	stopCh chan struct{}

	mu     sync.Mutex
	closed bool
	err    error
	done   chan struct{}
}

// Subscribe opens a dedicated Named Pipe streaming subscription for events.subscribe.
func (c *Client) Subscribe(ctx context.Context, req SubscribeRequest) (*Subscription, error) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, ErrClientClosed
	}

	conn, err := dialNamedPipeOwner(ctx, c.pipeName, c.cfg)
	if err != nil {
		return nil, err
	}
	rawParams, err := json.Marshal(req)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("ipc: marshal subscribe params: %w", err)
	}
	id := strconv.FormatUint(c.nextID.Add(1), 10)
	if err := writeNDJSONFrame(conn, Request{
		ID:     id,
		Method: MethodEventsSubscribe,
		Params: rawParams,
	}); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("ipc: write subscribe request: %w", err)
	}

	sub := &Subscription{
		client: c,
		conn:   conn,
		ch:     make(chan StreamMessage, DefaultSubscribeBuffer),
		stopCh: make(chan struct{}),
		done:   make(chan struct{}),
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = conn.Close()
		return nil, ErrClientClosed
	}
	c.subs[sub] = struct{}{}
	c.mu.Unlock()

	go sub.readLoop(ctx, NewFramer(conn, c.cfg.maxFrameBytes, c.cfg.maxJSONDepth))
	return sub, nil
}

func (s *Subscription) readLoop(ctx context.Context, framer *Framer) {
	defer close(s.done)
	defer close(s.ch)
	defer s.removeFromClient()
	defer func() { _ = s.conn.Close() }()

	stopAfter := context.AfterFunc(ctx, func() {
		_ = s.conn.Close()
	})
	defer stopAfter()

	for {
		raw, err := framer.ReadFrame()
		if err != nil {
			s.mu.Lock()
			manuallyClosed := s.closed
			if !manuallyClosed && !errors.Is(err, io.EOF) {
				if ctx.Err() != nil {
					s.err = ctx.Err()
				} else {
					s.err = err
				}
			}
			s.mu.Unlock()
			return
		}
		var resp Response
		if err := json.Unmarshal(raw, &resp); err != nil {
			s.setErr(fmt.Errorf("%w: %w", ErrInvalidJSON, err))
			return
		}
		if resp.Error != nil {
			s.setErr(resp.Error)
			return
		}
		if resp.Done {
			return
		}
		msg := StreamMessage{Event: resp.Event, Lagged: resp.Lagged}
		if msg.Event == nil && msg.Lagged == nil {
			continue
		}
		select {
		case s.ch <- msg:
		case <-s.stopCh:
			return
		case <-ctx.Done():
			s.setErr(ctx.Err())
			return
		}
	}
}

func (s *Subscription) setErr(err error) {
	s.mu.Lock()
	if s.err == nil && !s.closed {
		s.err = err
	}
	s.mu.Unlock()
}

func (s *Subscription) removeFromClient() {
	if s.client == nil {
		return
	}
	s.client.mu.Lock()
	delete(s.client.subs, s)
	s.client.mu.Unlock()
}

// Messages returns the channel delivering Event and LagNotice frames until the
// subscription ends or closes.
func (s *Subscription) Messages() <-chan StreamMessage { return s.ch }

// Err returns the terminal stream error, if any, after Messages() closes.
func (s *Subscription) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close terminates the subscription and waits for its reader goroutine to exit.
func (s *Subscription) Close() error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.stopCh)
		_ = s.conn.Close()
	}
	s.mu.Unlock()
	<-s.done
	return nil
}
