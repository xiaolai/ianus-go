package claudestream

import (
	"context"
	"encoding/json"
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

type turnOutcome struct {
	res dialect.TurnResult
	err error
}

type pendingTurn struct {
	sessionID          string
	turnID             string
	firstOutput        bool
	interruptRequested bool
	abandoned          bool
	done               bool
	sent               chan struct{}
	sentOnce           sync.Once
	approvalCtx        context.Context
	cancelApproval     context.CancelFunc
	firstOutDone       chan struct{}
	ch                 chan turnOutcome
}

func (pt *pendingTurn) markSent() {
	if pt != nil {
		pt.sentOnce.Do(func() { close(pt.sent) })
	}
}

type firstOutputTask struct {
	turnID    string
	pt        *pendingTurn
	completed bool
	done      chan struct{}
}

type controlTask struct {
	requestID string
	request   json.RawMessage
	raw       json.RawMessage
	turn      *pendingTurn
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

	writeSem      chan struct{}
	reqSeq        atomic.Int64
	reqQueue      chan controlTask
	firstOutputCh chan struct{}

	cancelMu         sync.Mutex
	mu               sync.Mutex
	closed           bool
	used             bool
	nativeSession    string
	logicalSession   string
	agentVersion     string
	model            string
	hasInitMeta      bool
	initMeta         InitMetadata
	pendingCtrl      map[string]chan controlResponseBody
	activeTurn       *pendingTurn
	firstOutputQueue []firstOutputTask
}

func newClient(tr dialect.Transport, cb dialect.Callbacks, opts dialect.AttachOptions) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		r:             tr.ReadCloser,
		w:             tr.WriteCloser,
		framer:        rpc.NewFramer(tr.ReadCloser, opts.MaxFrameBytes, opts.MaxJSONDepth),
		emitter:       dialect.NewEmitter(dialect.ProviderClaude, dialect.DialectClaudeStream, cb, opts),
		cb:            cb,
		ctx:           ctx,
		cancel:        cancel,
		closedCh:      make(chan struct{}),
		writeSem:      make(chan struct{}, 1),
		reqQueue:      make(chan controlTask, controlQueueSize),
		firstOutputCh: make(chan struct{}, 1),
		pendingCtrl:   make(map[string]chan controlResponseBody),
	}

	extraWorkers := 0
	if cb.OnFirstOutput != nil {
		extraWorkers = 1
	}
	c.wg.Add(1 + controlWorkerCount + extraWorkers)
	for range controlWorkerCount {
		go c.controlWorker()
	}
	if cb.OnFirstOutput != nil {
		go c.firstOutputWorker()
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
	meta, hasMeta := extractInitMetadata(resp.Response)
	c.mu.Lock()
	ver := c.agentVersion
	if hasMeta {
		c.initMeta = meta
		c.hasInitMeta = true
	}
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
// Re-starting with the same req.SessionID is idempotent; opening a second
// distinct session before CloseSession returns dialect.ErrTurnInProgress.
func (c *Client) StartSession(_ context.Context, req dialect.StartSessionRequest) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", dialect.ErrClientClosed
	}
	if c.logicalSession != "" && c.logicalSession != req.SessionID {
		return "", dialect.ErrTurnInProgress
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

// CloseSession clears local session tracking and retires the subprocess once
// a turn has been started or sent on the stream so a subsequent distinct
// logical session cannot inherit prior conversation context. Non-empty id
// mismatches and unbound idle closes are no-ops.
func (c *Client) CloseSession(_ context.Context, id string) error {
	c.mu.Lock()
	if id != "" && ((c.logicalSession != "" && id != c.logicalSession && id != c.nativeSession) || (c.logicalSession == "" && c.activeTurn == nil && !c.used)) {
		c.mu.Unlock()
		return nil
	}
	c.logicalSession = ""
	shouldClose := c.used || c.activeTurn != nil
	c.mu.Unlock()
	if shouldClose {
		return c.Close()
	}
	return nil
}

// StartTurn writes a user NDJSON frame and waits strictly for the result frame.
func (c *Client) StartTurn(ctx context.Context, req dialect.StartTurnRequest) (dialect.TurnResult, error) {
	if err := ctx.Err(); err != nil {
		return dialect.TurnResult{}, err
	}

	c.cancelMu.Lock()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.cancelMu.Unlock()
		return dialect.TurnResult{}, dialect.ErrClientClosed
	}
	if c.activeTurn != nil {
		c.mu.Unlock()
		c.cancelMu.Unlock()
		return dialect.TurnResult{}, dialect.ErrTurnInProgress
	}
	approvalCtx, cancelApproval := context.WithCancel(c.ctx)
	pt := &pendingTurn{
		sessionID:      req.SessionID,
		turnID:         req.TurnID,
		sent:           make(chan struct{}),
		approvalCtx:    approvalCtx,
		cancelApproval: cancelApproval,
		ch:             make(chan turnOutcome, 1),
	}
	c.activeTurn = pt
	if req.SessionID != "" {
		c.logicalSession = req.SessionID
	}
	c.mu.Unlock()
	c.cancelMu.Unlock()

	c.emitter.Event(activity.LevelL0, activity.KindTurnStarted, req.SessionID, req.TurnID, struct {
		NativeID string `json:"native_id,omitempty"`
	}{NativeID: req.NativeID}, nil)

	if err := c.writeJSON(ctx, req.SessionID, req.TurnID, outboundUserMessage{
		Type:    "user",
		Message: outboundMessageBody{Role: "user", Content: req.Prompt},
	}, func() {
		c.mu.Lock()
		c.used = true
		c.mu.Unlock()
	}); err != nil {
		c.removeTurn(pt)
		return dialect.TurnResult{}, err
	}
	pt.markSent()

	select {
	case out := <-pt.ch:
		c.waitFirstOutput(ctx, pt)
		return finishOutcome(out)
	case <-ctx.Done():
		c.abandonTurn(pt)
		return dialect.TurnResult{}, ctx.Err()
	case <-c.closedCh:
		select {
		case out := <-pt.ch:
			c.waitFirstOutput(ctx, pt)
			return finishOutcome(out)
		default:
			return dialect.TurnResult{Status: "lost", Error: "connection closed"}, dialect.ErrClientClosed
		}
	}
}

func finishOutcome(out turnOutcome) (dialect.TurnResult, error) {
	if out.err != nil {
		return out.res, out.err
	}
	if out.res.Status == "lost" {
		return out.res, dialect.ErrClientClosed
	}
	return out.res, nil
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
	if err := c.writeJSON(ctx, sid, tid, outboundControlRequest{
		Type:      "control_request",
		RequestID: reqID,
		Request:   body,
	}, nil); err != nil {
		c.deletePendingCtrl(reqID)
		return controlResponseBody{}, err
	}
	return c.awaitControlResponse(ctx, reqID, ch)
}

func (c *Client) awaitControlResponse(ctx context.Context, reqID string, ch <-chan controlResponseBody) (controlResponseBody, error) {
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

func (c *Client) deletePendingCtrl(reqID string) {
	c.mu.Lock()
	delete(c.pendingCtrl, reqID)
	c.mu.Unlock()
}
