package codexapp

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

type clientInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type initializeCapabilities struct {
	ExperimentalAPI bool `json:"experimentalApi"`
}

type initializeParams struct {
	ClientInfo   clientInfo             `json:"clientInfo"`
	Capabilities initializeCapabilities `json:"capabilities"`
}

// InitializeResponse mirrors the live codex app-server initialize result.
type InitializeResponse struct {
	UserAgent      string `json:"userAgent"`
	CodexHome      string `json:"codexHome"`
	PlatformFamily string `json:"platformFamily"`
	PlatformOS     string `json:"platformOs"`
}

type accountReadParams struct {
	RefreshToken bool `json:"refreshToken"`
}

// AccountReadResponse mirrors the live account/read result.
type AccountReadResponse struct {
	Account            json.RawMessage `json:"account"`
	UserID             *string         `json:"userId"`
	RequiresOpenAIAuth bool            `json:"requiresOpenaiAuth"`
	WorkspaceRouting   json.RawMessage `json:"workspaceRouting"`
}

// ThreadSummary describes a thread returned by thread/list, thread/start, or thread/resume.
type ThreadSummary struct {
	ID string `json:"id"`
}

// ThreadListResponse mirrors the live thread/list result.
type ThreadListResponse struct {
	Data            []ThreadSummary `json:"data"`
	ReadStates      json.RawMessage `json:"readStates"`
	NextCursor      *string         `json:"nextCursor"`
	BackwardsCursor *string         `json:"backwardsCursor"`
}

type threadStartParams struct {
	CWD   string `json:"cwd,omitempty"`
	Model string `json:"model,omitempty"`
}

type threadResumeParams struct {
	ThreadID string `json:"threadId"`
	CWD      string `json:"cwd,omitempty"`
}

type threadResponse struct {
	Thread ThreadSummary `json:"thread"`
}

type userInput struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type turnStartParams struct {
	ThreadID string      `json:"threadId"`
	Input    []userInput `json:"input"`
	CWD      string      `json:"cwd,omitempty"`
	Model    string      `json:"model,omitempty"`
}

type turnInterruptParams struct {
	ThreadID string `json:"threadId"`
	TurnID   string `json:"turnId"`
}

type turnError struct {
	Message           string          `json:"message"`
	AdditionalDetails json.RawMessage `json:"additionalDetails,omitempty"`
	CodexErrorInfo    json.RawMessage `json:"codexErrorInfo,omitempty"`
}

type turnPayload struct {
	ID          string          `json:"id"`
	Status      string          `json:"status"`
	Items       json.RawMessage `json:"items,omitempty"`
	Error       *turnError      `json:"error,omitempty"`
	StartedAt   json.RawMessage `json:"startedAt,omitempty"`
	CompletedAt json.RawMessage `json:"completedAt,omitempty"`
	DurationMs  json.RawMessage `json:"durationMs,omitempty"`
}

type turnResponse struct {
	Turn turnPayload `json:"turn"`
}

type turnEventParams struct {
	ThreadID string      `json:"threadId"`
	Turn     turnPayload `json:"turn"`
}

type itemEnvelope struct {
	ID      string          `json:"id"`
	Type    string          `json:"type"`
	Phase   string          `json:"phase,omitempty"`
	Text    *string         `json:"text,omitempty"`
	Content json.RawMessage `json:"content,omitempty"`
}

type itemEventParams struct {
	ThreadID string       `json:"threadId"`
	TurnID   string       `json:"turnId"`
	Item     itemEnvelope `json:"item"`
}

type deltaEventParams struct {
	ThreadID string `json:"threadId"`
	TurnID   string `json:"turnId"`
	ItemID   string `json:"itemId"`
	Delta    string `json:"delta"`
}

type tokenUsageEventParams struct {
	ThreadID   string          `json:"threadId"`
	TurnID     string          `json:"turnId,omitempty"`
	TokenUsage json.RawMessage `json:"tokenUsage,omitempty"`
}

type threadIDParams struct {
	ThreadID string `json:"threadId"`
	TurnID   string `json:"turnId,omitempty"`
}

type approvalBaseParams struct {
	ThreadID       string          `json:"threadId"`
	ConversationID string          `json:"conversationId"`
	TurnID         string          `json:"turnId"`
	ItemID         string          `json:"itemId"`
	CallID         string          `json:"callId"`
	Command        json.RawMessage `json:"command"`
	Reason         string          `json:"reason"`
	GrantRoot      string          `json:"grantRoot"`
	CWD            string          `json:"cwd"`
	Permissions    json.RawMessage `json:"permissions"`
	Questions      json.RawMessage `json:"questions"`
	ServerName     string          `json:"serverName"`
	Message        string          `json:"message"`
	Tool           string          `json:"tool"`
}

func mapRPCError(method string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, rpc.ErrConnClosed) {
		return dialect.ErrClientClosed
	}
	var rpcErr *rpc.RPCError
	if errors.As(err, &rpcErr) {
		if rpcErr.Code == rpc.CodeMethodNotFound ||
			(rpcErr.Code == rpc.CodeInvalidRequest && strings.Contains(rpcErr.Message, "unknown variant")) {
			return &dialect.MethodNotFoundError{
				Provider: dialect.ProviderCodex,
				Method:   method,
				Code:     rpcErr.Code,
				Message:  rpcErr.Message,
			}
		}
		if rpcErr.Code == rpc.CodeAuthRequired {
			return &dialect.AuthError{
				Provider: dialect.ProviderCodex,
				Code:     rpcErr.Code,
				Message:  rpcErr.Message,
				Data:     rpcErr.Data,
			}
		}
	}
	return err
}

func mapTurnStatus(status string) string {
	mapped, _, _ := turnStatusOutcome(status)
	return mapped
}

func turnStatusOutcome(status string) (mappedStatus, errCode, errMsg string) {
	switch status {
	case "completed":
		return "completed", "", ""
	case "interrupted":
		return "cancelled", "cancelled", ""
	case "failed":
		return "failed", "turn_failed", ""
	default:
		return "failed", "invalid_terminal_status", fmt.Sprintf("codexapp: invalid terminal status %q", status)
	}
}
