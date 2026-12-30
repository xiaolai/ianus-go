package acp

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/xiaolai/ianus-go/pkg/dialect"
)

// ErrUnsupportedCapability indicates the ACP server did not advertise the
// requested capability (for example session/fork) in its initialize response.
var ErrUnsupportedCapability = dialect.ErrUnsupportedCapability

var _ dialect.ForkClient = (*Client)(nil)

type sessionForkParams struct {
	SessionID  string           `json:"sessionId"`
	CWD        string           `json:"cwd,omitempty"`
	MCPServers []mcpServerEntry `json:"mcpServers"`
}

// Capabilities returns the normalized server capabilities captured during Initialize.
func (c *Client) Capabilities() dialect.Capabilities {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.caps
}

// ForkSession forks an existing native ACP session via session/fork.
// It fails closed with ErrUnsupportedCapability if Initialize has not succeeded
// or the server did not advertise fork capability.
func (c *Client) ForkSession(ctx context.Context, req dialect.ForkSessionRequest) (string, error) {
	c.mu.Lock()
	closed := c.closed
	initialized := c.initialized
	canFork := c.caps.Fork
	c.mu.Unlock()
	if closed {
		return "", dialect.ErrClientClosed
	}
	if !initialized || !canFork {
		return "", fmt.Errorf("%w: session/fork not supported", ErrUnsupportedCapability)
	}
	if req.SourceNativeID == "" {
		return "", fmt.Errorf("%w: empty source native session id", dialect.ErrProtocol)
	}

	var rawResp json.RawMessage
	err := c.conn.Call(ctx, "session/fork", sessionForkParams{
		SessionID:  req.SourceNativeID,
		CWD:        req.CWD,
		MCPServers: []mcpServerEntry{},
	}, &rawResp)
	if err != nil {
		return "", c.wrapCallError("session/fork", err)
	}
	var resp sessionNewResponse
	if err := json.Unmarshal(rawResp, &resp); err != nil {
		return "", fmt.Errorf("%w: decode session/fork: %w", dialect.ErrProtocol, err)
	}
	if resp.SessionID == "" {
		return "", fmt.Errorf("%w: session/fork returned empty sessionId", dialect.ErrProtocol)
	}

	c.mu.Lock()
	c.sessions[resp.SessionID] = req.SessionID
	c.mu.Unlock()
	return resp.SessionID, nil
}
