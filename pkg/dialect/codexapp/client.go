package codexapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

type pendingTurn struct {
	sessionID    string
	turnID       string
	nativeTurnID string
	firstOutput  bool
	done         bool
	ch           chan dialect.TurnResult
}

// Client drives one attached codex app-server stdio connection.
type Client struct {
	conn       *rpc.Conn
	emitter    *dialect.Emitter
	cb         dialect.Callbacks
	clientName string
	clientVer  string

	mu            sync.Mutex
	sessions      map[string]string // nativeThreadID -> sessionID
	activeTurns   map[string]*pendingTurn
	lastCompleted map[string]string // nativeThreadID -> last completed nativeTurnID
	closed        bool
	closeOnce     sync.Once
	doneCh        chan struct{}
}

func newClient(tr dialect.Transport, cb dialect.Callbacks, opts dialect.AttachOptions) *Client {
	name, ver := dialect.ClientIdentity(opts)
	c := &Client{
		emitter:       dialect.NewEmitter(dialect.ProviderCodex, dialect.DialectCodexApp, cb, opts),
		cb:            cb,
		clientName:    name,
		clientVer:     ver,
		sessions:      make(map[string]string),
		activeTurns:   make(map[string]*pendingTurn),
		lastCompleted: make(map[string]string),
		doneCh:        make(chan struct{}),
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
			c.emitter.RawFrame("", "", label, raw)
		},
		OnMalformed: func(err error, raw json.RawMessage) {
			c.emitter.ProtocolErr("", "", err, raw)
		},
	})

	go c.watchDone()
	return c
}

func (c *Client) watchDone() {
	<-c.conn.Done()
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
func (c *Client) CloseSession(_ context.Context, nativeID string) error {
	c.mu.Lock()
	delete(c.sessions, nativeID)
	c.mu.Unlock()
	return nil
}

// StartTurn sends turn/start and waits strictly for turn/completed.
func (c *Client) StartTurn(ctx context.Context, req dialect.StartTurnRequest) (dialect.TurnResult, error) {
	if req.NativeID == "" {
		return dialect.TurnResult{}, fmt.Errorf("%w: empty native thread id", dialect.ErrProtocol)
	}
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
	if _, exists := c.activeTurns[req.NativeID]; exists {
		c.mu.Unlock()
		return dialect.TurnResult{}, dialect.ErrTurnInProgress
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
		c.removeTurn(req.NativeID, pt)
		return dialect.TurnResult{}, c.wrapCallError("turn/start", err)
	}

	c.mu.Lock()
	if !pt.done && resp.Turn.ID != "" {
		pt.nativeTurnID = resp.Turn.ID
	}
	c.mu.Unlock()

	select {
	case res := <-pt.ch:
		return res, nil
	case <-ctx.Done():
		c.removeTurn(req.NativeID, pt)
		return dialect.TurnResult{}, ctx.Err()
	case <-c.doneCh:
		select {
		case res := <-pt.ch:
			return res, nil
		default:
			return dialect.TurnResult{Status: "lost", Error: "connection closed"}, dialect.ErrClientClosed
		}
	}
}

// CancelTurn sends turn/interrupt for the active turn on nativeID.
func (c *Client) CancelTurn(ctx context.Context, nativeID, turnID string) error {
	targetTurnID := turnID
	c.mu.Lock()
	if pt, ok := c.activeTurns[nativeID]; ok && pt.nativeTurnID != "" {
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

// Close shuts down the underlying RPC connection and waits for all goroutines.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	err := c.conn.Close()
	c.failAllTurns("client closed")
	<-c.doneCh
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

func (c *Client) completeTurn(threadID, nativeTurnID string, res dialect.TurnResult) {
	c.mu.Lock()
	pt, ok := c.activeTurns[threadID]
	if !ok || pt.done {
		c.mu.Unlock()
		return
	}
	if nativeTurnID != "" {
		if c.lastCompleted[threadID] == nativeTurnID {
			c.mu.Unlock()
			return
		}
		if pt.nativeTurnID != "" && pt.nativeTurnID != nativeTurnID {
			c.mu.Unlock()
			return
		}
		c.lastCompleted[threadID] = nativeTurnID
	}
	pt.done = true
	delete(c.activeTurns, threadID)
	pt.ch <- res
	close(pt.ch)
	c.mu.Unlock()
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
