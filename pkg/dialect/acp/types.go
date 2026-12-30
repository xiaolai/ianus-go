package acp

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

type clientInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type initializeParams struct {
	ProtocolVersion    int            `json:"protocolVersion"`
	ClientCapabilities map[string]any `json:"clientCapabilities"`
	ClientInfo         clientInfo     `json:"clientInfo"`
}

type agentInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type authMethod struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

type sessionCaps struct {
	Resume json.RawMessage `json:"resume"`
	Fork   json.RawMessage `json:"fork"`
	Load   json.RawMessage `json:"load"`
	List   json.RawMessage `json:"list"`
	Close  json.RawMessage `json:"close"`
}

type agentCapabilities struct {
	LoadSession        *bool           `json:"loadSession"`
	LoadSessionSnake   *bool           `json:"load_session"`
	SessionCaps        *sessionCaps    `json:"sessionCapabilities"`
	SessionCapsSnake   *sessionCaps    `json:"session_capabilities"`
	MCPCaps            json.RawMessage `json:"mcpCapabilities"`
	MCPCapsSnake       json.RawMessage `json:"mcp_capabilities"`
	PromptCapabilities json.RawMessage `json:"promptCapabilities"`
	Auth               json.RawMessage `json:"auth"`
	Meta               json.RawMessage `json:"_meta"`
}

// InitializeResponse decodes both agy (with agentInfo + dual snake/camel keys)
// and grok (omitted agentInfo, version in top-level _meta.agentVersion).
type InitializeResponse struct {
	ProtocolVersion   int               `json:"protocolVersion"`
	AgentInfo         *agentInfo        `json:"agentInfo"`
	AgentCapabilities agentCapabilities `json:"agentCapabilities"`
	AuthMethods       []authMethod      `json:"authMethods"`
	Meta              json.RawMessage   `json:"_meta"`
}

type initializeMeta struct {
	AgentVersion string `json:"agentVersion"`
	AgentID      string `json:"agentId"`
}

type mcpServerEntry struct{}

type sessionNewParams struct {
	CWD        string           `json:"cwd"`
	MCPServers []mcpServerEntry `json:"mcpServers"`
}

type sessionLoadParams struct {
	SessionID  string           `json:"sessionId"`
	CWD        string           `json:"cwd"`
	MCPServers []mcpServerEntry `json:"mcpServers"`
}

type sessionResumeParams struct {
	SessionID  string           `json:"sessionId"`
	CWD        string           `json:"cwd"`
	MCPServers []mcpServerEntry `json:"mcpServers,omitempty"`
}

type sessionIDParams struct {
	SessionID string `json:"sessionId"`
}

type sessionListParams struct {
	CWD    string `json:"cwd,omitempty"`
	Cursor string `json:"cursor,omitempty"`
}

// SessionListResponse mirrors the ACP session/list result.
type SessionListResponse struct {
	Sessions   []json.RawMessage `json:"sessions"`
	NextCursor *string           `json:"nextCursor"`
	Meta       json.RawMessage   `json:"_meta"`
}

type sessionNewResponse struct {
	SessionID          string          `json:"sessionId"`
	Models             json.RawMessage `json:"models"`
	Modes              json.RawMessage `json:"modes"`
	ConfigOptions      json.RawMessage `json:"configOptions"`
	ConfigOptionsSnake json.RawMessage `json:"config_options"`
	Meta               json.RawMessage `json:"_meta"`
}

type contentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type promptParams struct {
	SessionID string         `json:"sessionId"`
	Prompt    []contentBlock `json:"prompt"`
}

type promptResponse struct {
	StopReason string          `json:"stopReason"`
	Usage      json.RawMessage `json:"usage"`
	Meta       json.RawMessage `json:"_meta"`
}

type sessionUpdateParams struct {
	SessionID string          `json:"sessionId"`
	Update    json.RawMessage `json:"update"`
}

type sessionUpdateHeader struct {
	SessionUpdate string `json:"sessionUpdate"`
	Status        string `json:"status"`
}

type messageChunkUpdate struct {
	Content *contentBlock `json:"content"`
}

func extractChunkText(raw json.RawMessage) string {
	var u messageChunkUpdate
	if err := json.Unmarshal(raw, &u); err != nil || u.Content == nil {
		return ""
	}
	if u.Content.Type != "" && u.Content.Type != "text" {
		return ""
	}
	return u.Content.Text
}

// PermissionOption describes one choice in session/request_permission.
type PermissionOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
}

type permissionToolCall struct {
	ToolCallID string `json:"toolCallId"`
	Title      string `json:"title"`
	Kind       string `json:"kind"`
}

type permissionRequestParams struct {
	SessionID string             `json:"sessionId"`
	ToolCall  permissionToolCall `json:"toolCall"`
	Options   []PermissionOption `json:"options"`
}

func mapACPError(provider dialect.Provider, method string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, rpc.ErrConnClosed) {
		return fmt.Errorf("%w: %s: %w", dialect.ErrClientClosed, method, err)
	}
	var rpcErr *rpc.RPCError
	if errors.As(err, &rpcErr) {
		switch rpcErr.Code {
		case rpc.CodeAuthRequired:
			return &dialect.AuthError{
				Provider: provider,
				Code:     rpcErr.Code,
				Message:  rpcErr.Message,
				Data:     rpcErr.Data,
			}
		case rpc.CodeMethodNotFound:
			return &dialect.MethodNotFoundError{
				Provider: provider,
				Method:   method,
				Code:     rpcErr.Code,
				Message:  rpcErr.Message,
			}
		case rpc.CodeResourceNotFound:
			return fmt.Errorf("%w: %s: %w", dialect.ErrProtocol, method, rpcErr)
		}
	}
	return err
}

func mapStopReason(stopReason string) string {
	switch stopReason {
	case "end_turn":
		return "completed"
	case "cancelled":
		return "cancelled"
	default:
		if stopReason == "" {
			return "completed"
		}
		return stopReason
	}
}

func hasCapabilityJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) && !bytes.Equal(trimmed, []byte("false"))
}

func (r InitializeResponse) normalizedCapabilities() dialect.Capabilities {
	caps := dialect.Capabilities{
		Approvals: true,
		Interrupt: true,
		Streaming: true,
		Usage:     true,
	}
	if r.AgentCapabilities.LoadSession != nil && *r.AgentCapabilities.LoadSession {
		caps.Resume = true
	}
	if r.AgentCapabilities.LoadSessionSnake != nil && *r.AgentCapabilities.LoadSessionSnake {
		caps.Resume = true
	}
	sc := r.AgentCapabilities.SessionCaps
	if sc == nil {
		sc = r.AgentCapabilities.SessionCapsSnake
	}
	if sc != nil {
		if hasCapabilityJSON(sc.Resume) || hasCapabilityJSON(sc.Load) {
			caps.Resume = true
		}
		if hasCapabilityJSON(sc.Fork) {
			caps.Fork = true
		}
	}
	if len(r.AuthMethods) > 0 {
		caps.AuthMethods = make([]string, 0, len(r.AuthMethods))
		for _, m := range r.AuthMethods {
			if m.ID != "" {
				caps.AuthMethods = append(caps.AuthMethods, m.ID)
			}
		}
	}
	return caps
}
