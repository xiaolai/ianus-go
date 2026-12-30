package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

// Client drives one attached ACP v1 stdio connection.
type Client struct {
	provider   dialect.Provider
	dialectID  dialect.DialectID
	conn       *rpc.Conn
	emitter    *dialect.Emitter
	cb         dialect.Callbacks
	clientName string
	clientVer  string

	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	cancelMu        sync.Mutex
	mu              sync.Mutex
	closed          bool
	initialized     bool
	caps            dialect.Capabilities
	sessions        map[string]string // nativeSessionID -> logical sessionID
	activePrompts   map[string]*activePrompt
	taintedSessions map[string]bool
	hasCatalog      bool
	catalog         SessionCatalog
	doneCh          chan struct{}
	closeOnce       sync.Once
}

func newClient(provider dialect.Provider, dialectID dialect.DialectID, tr dialect.Transport, cb dialect.Callbacks, opts dialect.AttachOptions) *Client {
	if dialectID == "" {
		dialectID = dialect.DialectACP
	}
	name, ver := dialect.ClientIdentity(opts)
	connCtx, cancel := context.WithCancel(context.Background())
	c := &Client{
		provider:        provider,
		dialectID:       dialectID,
		emitter:         dialect.NewEmitter(provider, dialectID, cb, opts),
		cb:              cb,
		clientName:      name,
		clientVer:       ver,
		ctx:             connCtx,
		cancel:          cancel,
		sessions:        make(map[string]string),
		activePrompts:   make(map[string]*activePrompt),
		taintedSessions: make(map[string]bool),
		doneCh:          make(chan struct{}),
	}

	c.conn = rpc.NewConn(transportRWC{r: tr.ReadCloser, w: tr.WriteCloser}, rpc.ConnOptions{
		CodecMode:      rpc.StrictJSONRPC2,
		MaxFrameBytes:  opts.MaxFrameBytes,
		MaxJSONDepth:   opts.MaxJSONDepth,
		OnRequest:      c.handleRequest,
		OnNotification: c.handleNotification,
		OnFrame: func(dir rpc.Direction, raw json.RawMessage) {
			label := dialect.DirectionServerToClient
			if dir == rpc.ClientToServer {
				label = dialect.DirectionClientToServer
				c.markPromptSent(raw)
			}
			c.emitter.RawFrame("", "", label, raw)
		},
		OnMalformed: func(err error, raw json.RawMessage) {
			c.emitter.ProtocolErr("", "", err, raw)
		},
	})

	go func() {
		<-c.conn.Done()
		c.cancel()
		c.closeOnce.Do(func() { close(c.doneCh) })
	}()
	return c
}

// Initialize performs the ACP v1 initialize handshake and normalizes agy/grok identity.
func (c *Client) Initialize(ctx context.Context) (dialect.ServerInfo, error) {
	if err := c.checkClosed(); err != nil {
		return dialect.ServerInfo{}, err
	}
	var resp InitializeResponse
	err := c.conn.Call(ctx, "initialize", initializeParams{
		ProtocolVersion:    1,
		ClientCapabilities: map[string]any{},
		ClientInfo:         clientInfo{Name: c.clientName, Version: c.clientVer},
	}, &resp)
	if err != nil {
		return dialect.ServerInfo{}, c.wrapCallError("initialize", err)
	}

	infoName := string(c.provider)
	infoVer := ""
	if resp.AgentInfo != nil {
		if resp.AgentInfo.Name != "" {
			infoName = resp.AgentInfo.Name
		}
		infoVer = resp.AgentInfo.Version
	}
	if infoVer == "" && len(resp.Meta) > 0 {
		var meta initializeMeta
		if uerr := json.Unmarshal(resp.Meta, &meta); uerr == nil && meta.AgentVersion != "" {
			infoVer = meta.AgentVersion
		}
	}

	caps := resp.normalizedCapabilities()
	c.mu.Lock()
	c.initialized = true
	c.caps = caps
	c.mu.Unlock()
	return dialect.ServerInfo{
		Name:            infoName,
		Version:         infoVer,
		ProtocolVersion: fmt.Sprintf("%d", resp.ProtocolVersion),
		Capabilities:    caps,
		AuthMethods:     caps.AuthMethods,
		Meta:            dialect.CloneRaw(resp.Meta),
	}, nil
}

// StartSession creates a new session via session/new.
func (c *Client) StartSession(ctx context.Context, req dialect.StartSessionRequest) (string, error) {
	if err := c.checkClosed(); err != nil {
		return "", err
	}
	nativeID, _, err := c.callSessionNew(ctx, req.CWD)
	if err != nil {
		return "", err
	}
	c.mu.Lock()
	c.sessions[nativeID] = req.SessionID
	c.mu.Unlock()
	return nativeID, nil
}

// LoadSession loads an existing session via session/load.
func (c *Client) LoadSession(ctx context.Context, req dialect.ResumeSessionRequest) error {
	if err := c.checkClosed(); err != nil {
		return err
	}
	var resp json.RawMessage
	err := c.conn.Call(ctx, "session/load", sessionLoadParams{
		SessionID:  req.NativeID,
		CWD:        req.CWD,
		MCPServers: []mcpServerEntry{},
	}, &resp)
	if err != nil {
		return c.wrapCallError("session/load", err)
	}
	c.mu.Lock()
	c.sessions[req.NativeID] = req.SessionID
	c.mu.Unlock()
	return nil
}

// ResumeSession resumes an existing session via session/resume.
func (c *Client) ResumeSession(ctx context.Context, req dialect.ResumeSessionRequest) error {
	if err := c.checkClosed(); err != nil {
		return err
	}
	var resp json.RawMessage
	err := c.conn.Call(ctx, "session/resume", sessionResumeParams{
		SessionID:  req.NativeID,
		CWD:        req.CWD,
		MCPServers: []mcpServerEntry{},
	}, &resp)
	if err != nil {
		return c.wrapCallError("session/resume", err)
	}
	c.mu.Lock()
	c.sessions[req.NativeID] = req.SessionID
	c.mu.Unlock()
	return nil
}

// ListSessions calls session/list on the ACP server.
func (c *Client) ListSessions(ctx context.Context, cwd string) (SessionListResponse, error) {
	if err := c.checkClosed(); err != nil {
		return SessionListResponse{}, err
	}
	var resp SessionListResponse
	err := c.conn.Call(ctx, "session/list", sessionListParams{CWD: cwd}, &resp)
	if err != nil {
		return SessionListResponse{}, c.wrapCallError("session/list", err)
	}
	return resp, nil
}

// CloseSession closes an idle ACP session via session/close and removes it
// from the session map only after session/close succeeds.
func (c *Client) CloseSession(ctx context.Context, nativeID string) error {
	c.cancelMu.Lock()
	defer c.cancelMu.Unlock()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return dialect.ErrClientClosed
	}
	if _, exists := c.activePrompts[nativeID]; exists {
		c.mu.Unlock()
		return dialect.ErrTurnInProgress
	}
	c.mu.Unlock()

	var resp json.RawMessage
	if err := c.conn.Call(ctx, "session/close", sessionIDParams{SessionID: nativeID}, &resp); err != nil {
		return c.wrapCallError("session/close", err)
	}
	c.mu.Lock()
	delete(c.sessions, nativeID)
	c.mu.Unlock()
	return nil
}

// Call invokes an arbitrary ACP method through the dialect error mapper.
func (c *Client) Call(ctx context.Context, method string, params, out any) error {
	if err := c.checkClosed(); err != nil {
		return err
	}
	return c.wrapCallError(method, c.conn.Call(ctx, method, params, out))
}

// Close closes the underlying RPC connection and waits for all goroutines.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	for _, ap := range c.activePrompts {
		ap.cancelApproval()
	}
	c.mu.Unlock()

	c.cancel()
	err := c.conn.Close()
	<-c.doneCh
	c.wg.Wait()
	return err
}

// Done returns a channel closed once the connection shuts down.
func (c *Client) Done() <-chan struct{} {
	return c.doneCh
}

func (c *Client) checkClosed() error {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return dialect.ErrClientClosed
	}
	return nil
}

func (c *Client) wrapCallError(method string, err error) error {
	mapped := mapACPError(c.provider, method, err)
	if errors.Is(mapped, dialect.ErrAuthRequired) && c.cb.OnAuthError != nil {
		c.cb.OnAuthError(c.provider, mapped)
	}
	return mapped
}

func (c *Client) sessionID(nativeID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessions[nativeID]
}

func (c *Client) sessionAndTurn(nativeID string) (sessionID, turnID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ap, ok := c.activePrompts[nativeID]; ok {
		return ap.sessionID, ap.turnID
	}
	return c.sessions[nativeID], ""
}
