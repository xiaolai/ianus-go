package acp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/xiaolai/ianus-go/pkg/dialect"
)

const probeCloseTimeout = 2 * time.Second

// SessionCatalog captures model, mode, config option, and _meta metadata
// returned by ACP session/new.
type SessionCatalog struct {
	Models        json.RawMessage `json:"models,omitempty"`
	Modes         json.RawMessage `json:"modes,omitempty"`
	ConfigOptions json.RawMessage `json:"config_options,omitempty"`
	Meta          json.RawMessage `json:"_meta,omitempty"`
	Raw           json.RawMessage `json:"raw,omitempty"`
}

// SessionCatalog returns a cloned copy of the latest captured session/new
// catalog metadata, or false if session/new has not succeeded yet.
func (c *Client) SessionCatalog() (SessionCatalog, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasCatalog {
		return SessionCatalog{}, false
	}
	return cloneSessionCatalog(c.catalog), true
}

// ProbeCatalog returns cached SessionCatalog if already captured; otherwise it
// issues a clean session/new and best-effort session/close without registering
// a dangling session entry.
func (c *Client) ProbeCatalog(ctx context.Context, cwd string) (SessionCatalog, error) {
	if err := c.checkClosed(); err != nil {
		return SessionCatalog{}, err
	}
	if cat, ok := c.SessionCatalog(); ok {
		return cat, nil
	}
	nativeID, cat, err := c.callSessionNew(ctx, cwd)
	if err != nil {
		return SessionCatalog{}, err
	}

	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), probeCloseTimeout)
	defer cancel()
	var closeResp json.RawMessage
	_ = c.conn.Call(closeCtx, "session/close", sessionIDParams{SessionID: nativeID}, &closeResp)

	return cat, nil
}

func (c *Client) callSessionNew(ctx context.Context, cwd string) (string, SessionCatalog, error) {
	var rawResp json.RawMessage
	err := c.conn.Call(ctx, "session/new", sessionNewParams{
		CWD:        cwd,
		MCPServers: []mcpServerEntry{},
	}, &rawResp)
	if err != nil {
		return "", SessionCatalog{}, c.wrapCallError("session/new", err)
	}
	var resp sessionNewResponse
	if err := json.Unmarshal(rawResp, &resp); err != nil {
		return "", SessionCatalog{}, fmt.Errorf("%w: decode session/new: %w", dialect.ErrProtocol, err)
	}
	if resp.SessionID == "" {
		return "", SessionCatalog{}, fmt.Errorf("%w: session/new returned empty sessionId", dialect.ErrProtocol)
	}

	cfg := cloneOptionalRaw(resp.ConfigOptions)
	if len(cfg) == 0 {
		cfg = cloneOptionalRaw(resp.ConfigOptionsSnake)
	}
	cat := SessionCatalog{
		Models:        cloneOptionalRaw(resp.Models),
		Modes:         cloneOptionalRaw(resp.Modes),
		ConfigOptions: cfg,
		Meta:          cloneOptionalRaw(resp.Meta),
		Raw:           dialect.CloneRaw(rawResp),
	}

	c.mu.Lock()
	c.catalog = cloneSessionCatalog(cat)
	c.hasCatalog = true
	c.mu.Unlock()

	return resp.SessionID, cat, nil
}

func cloneOptionalRaw(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	return dialect.CloneRaw(raw)
}

func cloneSessionCatalog(src SessionCatalog) SessionCatalog {
	return SessionCatalog{
		Models:        dialect.CloneRaw(src.Models),
		Modes:         dialect.CloneRaw(src.Modes),
		ConfigOptions: dialect.CloneRaw(src.ConfigOptions),
		Meta:          dialect.CloneRaw(src.Meta),
		Raw:           dialect.CloneRaw(src.Raw),
	}
}
