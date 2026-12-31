package codexapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

const deferredInterruptTimeout = 5 * time.Second

type pendingTurn struct {
	sessionID          string
	turnID             string
	nativeTurnID       string
	firstOutput        bool
	interruptRequested bool
	done               bool
	approvalCtx        context.Context
	cancelApproval     context.CancelFunc
	items              *itemTracker
	lastUsage          json.RawMessage
	deferred           map[string]deferredCompletion
	ch                 chan dialect.TurnResult
}

// Client drives one attached codex app-server stdio connection.
type Client struct {
	conn          *rpc.Conn
	connCtx       context.Context
	cancelConn    context.CancelFunc
	emitter       *dialect.Emitter
	cb            dialect.Callbacks
	clientName    string
	clientVer     string
	frameScrubber accountFrameScrubber
	wg            sync.WaitGroup

	mu              sync.Mutex
	sessions        map[string]string // nativeThreadID -> sessionID
	activeTurns     map[string]*pendingTurn
	lastCompleted   map[string]string              // nativeThreadID -> last completed nativeTurnID
	abandonedNative map[string]map[string]struct{} // nativeThreadID -> abandoned nativeTurnIDs
	taintedThreads  map[string]bool                // threads with an abandoned turn of unknown nativeTurnID
	closed          bool
	closeOnce       sync.Once
	doneCh          chan struct{}
}

func newClient(tr dialect.Transport, cb dialect.Callbacks, opts dialect.AttachOptions) *Client {
	name, ver := dialect.ClientIdentity(opts)
	connCtx, cancelConn := context.WithCancel(context.Background())
	c := &Client{
		connCtx:         connCtx,
		cancelConn:      cancelConn,
		emitter:         dialect.NewEmitter(dialect.ProviderCodex, dialect.DialectCodexApp, cb, opts),
		cb:              cb,
		clientName:      name,
		clientVer:       ver,
		sessions:        make(map[string]string),
		activeTurns:     make(map[string]*pendingTurn),
		lastCompleted:   make(map[string]string),
		abandonedNative: make(map[string]map[string]struct{}),
		taintedThreads:  make(map[string]bool),
		doneCh:          make(chan struct{}),
	}

	c.conn = rpc.NewConn(transportRWC{r: tr.ReadCloser, w: tr.WriteCloser}, rpc.ConnOptions{
		CodecMode:      rpc.AllowOmittedVersion,
		MaxFrameBytes:  opts.MaxFrameBytes,
		MaxJSONDepth:   opts.MaxJSONDepth,
		OnRequest:      c.handleRequest,
		OnNotification: c.handleNotification,
		OnFrame: func(dir rpc.Direction, raw json.RawMessage) {
			label := dialect.DirectionServerToClient
			if dir == rpc.ClientToServer {
				label = dialect.DirectionClientToServer
			}
			scrubbed := c.frameScrubber.scrub(dir, raw)
			sid, tid := c.rawFrameScope(dir, scrubbed)
			c.emitter.RawFrame(sid, tid, label, scrubbed)
		},
		OnMalformed: func(err error, raw json.RawMessage) {
			c.emitter.ProtocolErr("", "", err, scrubDiagnosticAccountFrame(raw))
		},
	})

	go c.watchDone()
	return c
}

func (c *Client) watchDone() {
	<-c.conn.Done()
	c.cancelConn()
	c.failAllTurns("connection closed")
	c.closeOnce.Do(func() {
		close(c.doneCh)
	})
}

// Initialize performs the codex app-server initialize -> initialized handshake.
func (c *Client) Initialize(ctx context.Context) (dialect.ServerInfo, error) {
	var resp InitializeResponse
	err := c.conn.Call(ctx, "initialize", initializeParams{
		ClientInfo:   clientInfo{Name: c.clientName, Version: c.clientVer},
		Capabilities: initializeCapabilities{ExperimentalAPI: false},
	}, &resp)
	if err != nil {
		return dialect.ServerInfo{}, c.wrapCallError("initialize", err)
	}
	if err := c.conn.Notify(ctx, "initialized", nil); err != nil {
		return dialect.ServerInfo{}, err
	}
	return dialect.ServerInfo{
		Name:            resp.UserAgent,
		Version:         resp.UserAgent,
		ProtocolVersion: protocolVersion,
		Capabilities:    (&Dialect{}).Capabilities(),
		CodexHome:       resp.CodexHome,
		PlatformFamily:  resp.PlatformFamily,
		PlatformOS:      resp.PlatformOS,
	}, nil
}

// AccountRead calls account/read on codex app-server.
func (c *Client) AccountRead(ctx context.Context, refreshToken bool) (AccountReadResponse, error) {
	var resp AccountReadResponse
	if err := c.conn.Call(ctx, "account/read", accountReadParams{RefreshToken: refreshToken}, &resp); err != nil {
		return AccountReadResponse{}, c.wrapCallError("account/read", err)
	}
	return resp, nil
}

// ListThreads calls thread/list on codex app-server.
func (c *Client) ListThreads(ctx context.Context) (ThreadListResponse, error) {
	var resp ThreadListResponse
	if err := c.conn.Call(ctx, "thread/list", struct{}{}, &resp); err != nil {
		return ThreadListResponse{}, c.wrapCallError("thread/list", err)
	}
	return resp, nil
}

// Call sends an arbitrary RPC method through the codex dialect error mapper.
// Useful for probing unknown methods (-32600 -> dialect.ErrMethodNotFound).
func (c *Client) Call(ctx context.Context, method string, params, out any) error {
	return c.wrapCallError(method, c.conn.Call(ctx, method, params, out))
}

// StartSession starts a new thread via thread/start.
func (c *Client) StartSession(ctx context.Context, req dialect.StartSessionRequest) (string, error) {
	var resp threadResponse
	err := c.conn.Call(ctx, "thread/start", threadStartParams{
		CWD:   req.CWD,
		Model: req.Model,
	}, &resp)
	if err != nil {
		return "", c.wrapCallError("thread/start", err)
	}
	if resp.Thread.ID == "" {
		return "", fmt.Errorf("%w: thread/start returned empty thread id", dialect.ErrProtocol)
	}
	c.mu.Lock()
	c.sessions[resp.Thread.ID] = req.SessionID
	c.mu.Unlock()
	return resp.Thread.ID, nil
}

// ResumeSession reattaches to an existing thread via thread/resume.
func (c *Client) ResumeSession(ctx context.Context, req dialect.ResumeSessionRequest) error {
	var resp threadResponse
	err := c.conn.Call(ctx, "thread/resume", threadResumeParams{
		ThreadID: req.NativeID,
		CWD:      req.CWD,
	}, &resp)
	if err != nil {
		return c.wrapCallError("thread/resume", err)
	}
	c.mu.Lock()
	c.sessions[req.NativeID] = req.SessionID
	c.mu.Unlock()
	return nil
}

// CloseSession untracks nativeID locally (codex app-server has no thread/close RPC).
// Tracking maps for abandoned and completed turns are cleared when no turn is
// currently active on nativeID; unresolved taintedThreads stay intact until the
// connection is replaced so delayed turn/started frames cannot cross-bind.
func (c *Client) CloseSession(_ context.Context, nativeID string) error {
	c.mu.Lock()
	delete(c.sessions, nativeID)
	if _, active := c.activeTurns[nativeID]; !active {
		delete(c.lastCompleted, nativeID)
		delete(c.abandonedNative, nativeID)
	}
	c.mu.Unlock()
	return nil
}

// StartTurn sends turn/start and waits strictly for turn/completed.
func (c *Client) StartTurn(ctx context.Context, req dialect.StartTurnRequest) (dialect.TurnResult, error) {
	if err := ctx.Err(); err != nil {
		return dialect.TurnResult{}, err
	}
	if req.NativeID == "" {
		return dialect.TurnResult{}, fmt.Errorf("%w: empty native thread id", dialect.ErrProtocol)
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return dialect.TurnResult{}, dialect.ErrClientClosed
	}
	if _, exists := c.activeTurns[req.NativeID]; exists || c.taintedThreads[req.NativeID] {
		c.mu.Unlock()
		return dialect.TurnResult{}, dialect.ErrTurnInProgress
	}
	approvalCtx, cancelApproval := context.WithCancel(c.connCtx)
	pt := &pendingTurn{
		sessionID:      req.SessionID,
		turnID:         req.TurnID,
		approvalCtx:    approvalCtx,
		cancelApproval: cancelApproval,
		items:          newItemTracker(),
		ch:             make(chan dialect.TurnResult, 1),
	}
	c.activeTurns[req.NativeID] = pt
	if req.SessionID != "" {
		c.sessions[req.NativeID] = req.SessionID
	}
	c.mu.Unlock()

	var resp turnResponse
	err := c.conn.Call(ctx, "turn/start", turnStartParams{
		ThreadID: req.NativeID,
		Input:    []userInput{{Type: "text", Text: req.Prompt}},
		Model:    req.Model,
	}, &resp)
	if err != nil {
		mapped := c.wrapCallError("turn/start", err)
		if ctx.Err() != nil {
			c.abandonTurn(req.NativeID, pt)
			return dialect.TurnResult{}, mapped
		}
		res, hasRes := c.removeTurnResult(req.NativeID, pt)
		if errors.Is(mapped, dialect.ErrClientClosed) {
			if hasRes {
				if res.Status == "lost" {
					return res, dialect.ErrClientClosed
				}
				return res, nil
			}
			return dialect.TurnResult{Status: "lost", Error: "connection closed"}, dialect.ErrClientClosed
		}
		return dialect.TurnResult{}, mapped
	}

	var matched *deferredCompletion
	var cancelMatched context.CancelFunc
	sid, tid := pt.sessionID, pt.turnID
	c.mu.Lock()
	if !pt.done && pt.nativeTurnID == "" && resp.Turn.ID != "" {
		matched, cancelMatched = c.bindNativeTurnLocked(req.NativeID, pt, resp.Turn.ID) //nolint:contextcheck // deferred interrupt uses connection lifetime context
	}
	c.mu.Unlock()
	if cancelMatched != nil {
		cancelMatched()
	}
	if matched != nil {
		c.emitAndFinish(pt, sid, tid, *matched)
	}

	select {
	case res := <-pt.ch:
		if res.Status == "lost" {
			return res, dialect.ErrClientClosed
		}
		return res, nil
	case <-ctx.Done():
		c.abandonTurn(req.NativeID, pt)
		return dialect.TurnResult{}, ctx.Err()
	case <-c.doneCh:
		select {
		case res := <-pt.ch:
			if res.Status == "lost" {
				return res, dialect.ErrClientClosed
			}
			return res, nil
		default:
			return dialect.TurnResult{Status: "lost", Error: "connection closed"}, dialect.ErrClientClosed
		}
	}
}

// CancelTurn sends turn/interrupt for the active turn on nativeID.
// When turnID matches the active turn before nativeTurnID binds, it records
// interruptRequested and dispatches turn/interrupt asynchronously on bind.
func (c *Client) CancelTurn(ctx context.Context, nativeID, turnID string) error {
	var targetTurnID string
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return dialect.ErrClientClosed
	}
	pt := c.activeTurns[nativeID]
	if turnID != "" {
		if pt == nil || pt.done || pt.turnID != turnID {
			c.mu.Unlock()
			return fmt.Errorf("%w: %s", dialect.ErrTurnNotFound, turnID)
		}
		if pt.nativeTurnID == "" {
			if err := ctx.Err(); err != nil {
				c.mu.Unlock()
				return err
			}
			pt.interruptRequested = true
			c.mu.Unlock()
			return nil
		}
		targetTurnID = pt.nativeTurnID
	} else if pt != nil && !pt.done {
		if pt.nativeTurnID == "" {
			if err := ctx.Err(); err != nil {
				c.mu.Unlock()
				return err
			}
			pt.interruptRequested = true
			c.mu.Unlock()
			return nil
		}
		targetTurnID = pt.nativeTurnID
	}
	c.mu.Unlock()

	var resp json.RawMessage
	err := c.conn.Call(ctx, "turn/interrupt", turnInterruptParams{
		ThreadID: nativeID,
		TurnID:   targetTurnID,
	}, &resp)
	return c.wrapCallError("turn/interrupt", err)
}

func (c *Client) sendDeferredInterrupt(threadID, nativeTurnID string) {
	defer c.wg.Done()
	ctx, cancel := context.WithTimeout(c.connCtx, deferredInterruptTimeout)
	defer cancel()
	var resp json.RawMessage
	_ = c.conn.Call(ctx, "turn/interrupt", turnInterruptParams{
		ThreadID: threadID,
		TurnID:   nativeTurnID,
	}, &resp)
}

// Close shuts down the underlying RPC connection and waits for all goroutines.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.cancelConn()
	err := c.conn.Close()
	c.failAllTurns("client closed")
	<-c.doneCh
	c.wg.Wait()
	return err
}

// Done returns a channel closed when the connection shuts down.
func (c *Client) Done() <-chan struct{} {
	return c.doneCh
}

func (c *Client) wrapCallError(method string, err error) error {
	mapped := mapRPCError(method, err)
	if errors.Is(mapped, dialect.ErrAuthRequired) && c.cb.OnAuthError != nil {
		c.cb.OnAuthError(dialect.ProviderCodex, mapped)
	}
	return mapped
}
