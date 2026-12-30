package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

type activePrompt struct {
	sessionID   string
	turnID      string
	firstOutput bool
}

// Client drives one attached ACP v1 stdio connection (agy or grok).
type Client struct {
	provider   dialect.Provider
	conn       *rpc.Conn
	emitter    *dialect.Emitter
	cb         dialect.Callbacks
	clientName string
	clientVer  string

	cancelMu      sync.Mutex
	mu            sync.Mutex
	sessions      map[string]string // nativeSessionID -> logical sessionID
	activePrompts map[string]*activePrompt
	doneCh        chan struct{}
	closeOnce     sync.Once
}

func newClient(provider dialect.Provider, tr dialect.Transport, cb dialect.Callbacks, opts dialect.AttachOptions) *Client {
	name, ver := dialect.ClientIdentity(opts)
	c := &Client{
		provider:      provider,
		emitter:       dialect.NewEmitter(provider, dialect.DialectACP, cb, opts),
		cb:            cb,
		clientName:    name,
		clientVer:     ver,
		sessions:      make(map[string]string),
		activePrompts: make(map[string]*activePrompt),
		doneCh:        make(chan struct{}),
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
			}
			c.emitter.RawFrame("", "", label, raw)
		},
		OnMalformed: func(err error, raw json.RawMessage) {
			c.emitter.ProtocolErr("", "", err, raw)
		},
	})

	go func() {
		<-c.conn.Done()
		c.closeOnce.Do(func() { close(c.doneCh) })
	}()
	return c
}

// Initialize performs the ACP v1 initialize handshake and normalizes agy/grok identity.
func (c *Client) Initialize(ctx context.Context) (dialect.ServerInfo, error) {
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
	var resp sessionNewResponse
	err := c.conn.Call(ctx, "session/new", sessionNewParams{
		CWD:        req.CWD,
		MCPServers: []mcpServerEntry{},
	}, &resp)
	if err != nil {
		return "", c.wrapCallError("session/new", err)
	}
	if resp.SessionID == "" {
		return "", fmt.Errorf("%w: session/new returned empty sessionId", dialect.ErrProtocol)
	}
	c.mu.Lock()
	c.sessions[resp.SessionID] = req.SessionID
	c.mu.Unlock()
	return resp.SessionID, nil
}

// LoadSession loads an existing session via session/load.
func (c *Client) LoadSession(ctx context.Context, req dialect.ResumeSessionRequest) error {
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
	var resp SessionListResponse
	err := c.conn.Call(ctx, "session/list", sessionListParams{CWD: cwd}, &resp)
	if err != nil {
		return SessionListResponse{}, c.wrapCallError("session/list", err)
	}
	return resp, nil
}

// CloseSession closes an ACP session via session/close.
func (c *Client) CloseSession(ctx context.Context, nativeID string) error {
	c.mu.Lock()
	delete(c.sessions, nativeID)
	c.mu.Unlock()
	var resp json.RawMessage
	return c.wrapCallError("session/close", c.conn.Call(ctx, "session/close", sessionIDParams{SessionID: nativeID}, &resp))
}

// Call invokes an arbitrary ACP method through the dialect error mapper.
func (c *Client) Call(ctx context.Context, method string, params, out any) error {
	return c.wrapCallError(method, c.conn.Call(ctx, method, params, out))
}

// StartTurn sends session/prompt and treats its RPC response as the sole completion frame.
func (c *Client) StartTurn(ctx context.Context, req dialect.StartTurnRequest) (dialect.TurnResult, error) {
	if req.NativeID == "" {
		return dialect.TurnResult{}, fmt.Errorf("%w: empty native session id", dialect.ErrProtocol)
	}
	c.cancelMu.Lock()
	c.mu.Lock()
	if _, exists := c.activePrompts[req.NativeID]; exists {
		c.mu.Unlock()
		c.cancelMu.Unlock()
		return dialect.TurnResult{}, dialect.ErrTurnInProgress
	}
	c.activePrompts[req.NativeID] = &activePrompt{sessionID: req.SessionID, turnID: req.TurnID}
	if req.SessionID != "" {
		c.sessions[req.NativeID] = req.SessionID
	}
	c.mu.Unlock()
	c.cancelMu.Unlock()

	c.emitter.Event(activity.LevelL0, activity.KindTurnStarted, req.SessionID, req.TurnID, struct {
		NativeID string `json:"native_id"`
	}{NativeID: req.NativeID}, nil)

	defer func() {
		c.mu.Lock()
		delete(c.activePrompts, req.NativeID)
		c.mu.Unlock()
	}()

	var resp promptResponse
	err := c.conn.Call(ctx, "session/prompt", promptParams{
		SessionID: req.NativeID,
		Prompt:    []contentBlock{{Type: "text", Text: req.Prompt}},
	}, &resp)
	if err != nil {
		mapped := c.wrapCallError("session/prompt", err)
		c.emitter.Event(activity.LevelL0, activity.KindTurnFailed, req.SessionID, req.TurnID, struct {
			Error string `json:"error"`
		}{Error: mapped.Error()}, nil)
		return dialect.TurnResult{Status: "failed", Error: mapped.Error()}, mapped
	}

	status := mapStopReason(resp.StopReason)
	kind := activity.KindTurnCompleted
	if status == "cancelled" {
		kind = activity.KindTurnCancelled
	}
	c.emitter.Event(activity.LevelL0, kind, req.SessionID, req.TurnID, resp, nil)
	return dialect.TurnResult{
		Status:     status,
		StopReason: resp.StopReason,
		Usage:      dialect.CloneRaw(resp.Usage),
	}, nil
}

// CancelTurn sends the ACP session/cancel notification for nativeID.
// When turnID is non-empty, it rejects stale or mismatched turn IDs before
// dispatching session/cancel and serializes targeting against turn replacement.
func (c *Client) CancelTurn(ctx context.Context, nativeID, turnID string) error {
	c.cancelMu.Lock()
	defer c.cancelMu.Unlock()
	if turnID != "" {
		c.mu.Lock()
		ap := c.activePrompts[nativeID]
		match := ap != nil && ap.turnID == turnID
		c.mu.Unlock()
		if !match {
			return fmt.Errorf("%w: %s", dialect.ErrTurnNotFound, turnID)
		}
	}
	return c.conn.Notify(ctx, "session/cancel", sessionIDParams{SessionID: nativeID})
}

// Close closes the underlying RPC connection and waits for all goroutines.
func (c *Client) Close() error {
	err := c.conn.Close()
	<-c.doneCh
	return err
}

// Done returns a channel closed once the connection shuts down.
func (c *Client) Done() <-chan struct{} {
	return c.doneCh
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

func (c *Client) markFirstOutput(nativeID string) {
	if c.cb.OnFirstOutput == nil {
		return
	}
	var turnID string
	c.mu.Lock()
	if ap, ok := c.activePrompts[nativeID]; ok && !ap.firstOutput {
		ap.firstOutput = true
		turnID = ap.turnID
	}
	c.mu.Unlock()
	if turnID != "" {
		c.cb.OnFirstOutput(turnID)
	}
}
