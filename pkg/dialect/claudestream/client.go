package claudestream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

const (
	controlQueueSize   = 64
	controlWorkerCount = 4
)

type pendingTurn struct {
	sessionID          string
	turnID             string
	firstOutput        bool
	interruptRequested bool
	done               bool
	ch                 chan dialect.TurnResult
}

type controlTask struct {
	requestID string
	request   json.RawMessage
	raw       json.RawMessage
}

// Client drives one attached Claude Code stream-json v1 stdio connection.
type Client struct {
	r       io.ReadCloser
	w       io.WriteCloser
	framer  *rpc.Framer
	emitter *dialect.Emitter
	cb      dialect.Callbacks

	ctx       context.Context
	cancel    context.CancelFunc
	closedCh  chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	writeMu  sync.Mutex
	reqSeq   atomic.Int64
	reqQueue chan controlTask

	mu             sync.Mutex
	closed         bool
	nativeSession  string
	logicalSession string
	agentVersion   string
	model          string
	pendingCtrl    map[string]chan controlResponseBody
	activeTurn     *pendingTurn
}

func newClient(tr dialect.Transport, cb dialect.Callbacks, opts dialect.AttachOptions) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		r:           tr.ReadCloser,
		w:           tr.WriteCloser,
		framer:      rpc.NewFramer(tr.ReadCloser, opts.MaxFrameBytes, opts.MaxJSONDepth),
		emitter:     dialect.NewEmitter(dialect.ProviderClaude, dialect.DialectClaudeStream, cb, opts),
		cb:          cb,
		ctx:         ctx,
		cancel:      cancel,
		closedCh:    make(chan struct{}),
		reqQueue:    make(chan controlTask, controlQueueSize),
		pendingCtrl: make(map[string]chan controlResponseBody),
	}

	c.wg.Add(1 + controlWorkerCount)
	for range controlWorkerCount {
		go c.controlWorker()
	}
	go c.readLoop()
	return c
}

// Initialize sends control_request initialize and tolerates system:ui_invalidate
// and system:init arriving before or after the control response.
func (c *Client) Initialize(ctx context.Context) (dialect.ServerInfo, error) {
	reqID := fmt.Sprintf("req_init_%d", c.reqSeq.Add(1))
	resp, err := c.sendControlRequest(ctx, reqID, map[string]string{"subtype": "initialize"})
	if err != nil {
		return dialect.ServerInfo{}, err
	}
	c.mu.Lock()
	ver := c.agentVersion
	c.mu.Unlock()
	if ver == "" {
		ver = protocolVersion
	}
	return dialect.ServerInfo{
		Name:            string(dialect.ProviderClaude),
		Version:         ver,
		ProtocolVersion: protocolVersion,
		Capabilities:    (&Dialect{}).Capabilities(),
		Meta:            dialect.CloneRaw(resp.Response),
	}, nil
}

// StartSession binds the logical session ID and returns any session_id already
// announced by system:init (otherwise req.SessionID until init arrives).
func (c *Client) StartSession(_ context.Context, req dialect.StartSessionRequest) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", dialect.ErrClientClosed
	}
	c.logicalSession = req.SessionID
	if c.nativeSession != "" {
		return c.nativeSession, nil
	}
	return req.SessionID, nil
}

// ResumeSession is unsupported in isolated --bare --no-session-persistence mode.
func (*Client) ResumeSession(_ context.Context, _ dialect.ResumeSessionRequest) error {
	return dialect.ErrUnsupported
}

// CloseSession clears local session tracking.
func (c *Client) CloseSession(_ context.Context, _ string) error {
	c.mu.Lock()
	c.logicalSession = ""
	c.mu.Unlock()
	return nil
}

// StartTurn writes a user NDJSON frame and waits strictly for the result frame.
func (c *Client) StartTurn(ctx context.Context, req dialect.StartTurnRequest) (dialect.TurnResult, error) {
	pt := &pendingTurn{
		sessionID: req.SessionID,
		turnID:    req.TurnID,
		ch:        make(chan dialect.TurnResult, 1),
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return dialect.TurnResult{}, dialect.ErrClientClosed
	}
	if c.activeTurn != nil {
		c.mu.Unlock()
		return dialect.TurnResult{}, dialect.ErrTurnInProgress
	}
	c.activeTurn = pt
	if req.SessionID != "" {
		c.logicalSession = req.SessionID
	}
	c.mu.Unlock()

	c.emitter.Event(activity.LevelL0, activity.KindTurnStarted, req.SessionID, req.TurnID, struct {
		NativeID string `json:"native_id,omitempty"`
	}{NativeID: req.NativeID}, nil)

	if err := c.writeJSON(req.SessionID, req.TurnID, outboundUserMessage{
		Type:    "user",
		Message: outboundMessageBody{Role: "user", Content: req.Prompt},
	}); err != nil {
		c.removeTurn(pt)
		return dialect.TurnResult{}, err
	}

	select {
	case res := <-pt.ch:
		return res, nil
	case <-ctx.Done():
		c.removeTurn(pt)
		return dialect.TurnResult{}, ctx.Err()
	case <-c.closedCh:
		select {
		case res := <-pt.ch:
			return res, nil
		default:
			return dialect.TurnResult{Status: "lost", Error: "connection closed"}, dialect.ErrClientClosed
		}
	}
}

// CancelTurn sends control_request subtype=interrupt and waits for control_response.
func (c *Client) CancelTurn(ctx context.Context, _, turnID string) error {
	pt := c.markInterruptRequested(turnID)
	reqID := fmt.Sprintf("req_intr_%d", c.reqSeq.Add(1))
	_, err := c.sendControlRequest(ctx, reqID, map[string]string{"subtype": "interrupt"})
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
		if c.activeTurn != nil && !c.activeTurn.done {
			c.activeTurn.done = true
			c.activeTurn.ch <- dialect.TurnResult{Status: "lost", Error: "connection closed"}
			close(c.activeTurn.ch)
			c.activeTurn = nil
		}
		c.mu.Unlock()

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

func (c *Client) sendControlRequest(ctx context.Context, reqID string, body any) (controlResponseBody, error) {
	ch := make(chan controlResponseBody, 1)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return controlResponseBody{}, dialect.ErrClientClosed
	}
	c.pendingCtrl[reqID] = ch
	c.mu.Unlock()

	sid, tid := c.sessionAndTurn()
	if err := c.writeJSON(sid, tid, outboundControlRequest{
		Type:      "control_request",
		RequestID: reqID,
		Request:   body,
	}); err != nil {
		c.deletePendingCtrl(reqID)
		return controlResponseBody{}, err
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			return controlResponseBody{}, dialect.ErrClientClosed
		}
		if resp.Subtype == "error" {
			return resp, fmt.Errorf("%w: control_request %s failed: %s", dialect.ErrProtocol, reqID, resp.Error)
		}
		return resp, nil
	case <-ctx.Done():
		c.deletePendingCtrl(reqID)
		return controlResponseBody{}, ctx.Err()
	case <-c.closedCh:
		c.deletePendingCtrl(reqID)
		return controlResponseBody{}, dialect.ErrClientClosed
	}
}

func (c *Client) writeJSON(sessionID, turnID string, v any) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	line := make([]byte, len(payload)+1)
	copy(line, payload)
	line[len(payload)] = '\n'

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	select {
	case <-c.closedCh:
		return dialect.ErrClientClosed
	default:
	}
	n, err := c.w.Write(line)
	if err != nil {
		return err
	}
	if n < len(line) {
		return io.ErrShortWrite
	}
	c.emitter.RawFrame(sessionID, turnID, dialect.DirectionClientToServer, payload)
	return nil
}

func (c *Client) deletePendingCtrl(reqID string) {
	c.mu.Lock()
	delete(c.pendingCtrl, reqID)
	c.mu.Unlock()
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

func (c *Client) completeTurn(res dialect.TurnResult) {
	c.mu.Lock()
	pt := c.activeTurn
	if pt == nil || pt.done {
		c.mu.Unlock()
		return
	}
	pt.done = true
	c.activeTurn = nil
	pt.ch <- res
	close(pt.ch)
	c.mu.Unlock()
}

func (c *Client) sessionAndTurn() (sessionID, turnID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeTurn != nil {
		return c.activeTurn.sessionID, c.activeTurn.turnID
	}
	return c.logicalSession, ""
}

func (c *Client) markInterruptRequested(turnID string) *pendingTurn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.activeTurn == nil || (turnID != "" && c.activeTurn.turnID != turnID) {
		return nil
	}
	c.activeTurn.interruptRequested = true
	return c.activeTurn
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

func (c *Client) isInterruptRequested() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.activeTurn != nil && c.activeTurn.interruptRequested
}

func (c *Client) markFirstOutput() {
	if c.cb.OnFirstOutput == nil {
		return
	}
	var turnID string
	c.mu.Lock()
	if c.activeTurn != nil && !c.activeTurn.firstOutput {
		c.activeTurn.firstOutput = true
		turnID = c.activeTurn.turnID
	}
	c.mu.Unlock()
	if turnID != "" {
		c.cb.OnFirstOutput(turnID)
	}
}
