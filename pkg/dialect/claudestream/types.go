package claudestream

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
)

type outboundControlRequest struct {
	Type      string `json:"type"`
	RequestID string `json:"request_id"`
	Request   any    `json:"request"`
}

type outboundControlResponse struct {
	Type     string                      `json:"type"`
	Response outboundControlResponseBody `json:"response"`
}

type outboundControlResponseBody struct {
	Subtype   string `json:"subtype"`
	RequestID string `json:"request_id"`
	Response  any    `json:"response,omitempty"`
	Error     string `json:"error,omitempty"`
}

type outboundUserMessage struct {
	Type    string              `json:"type"`
	Message outboundMessageBody `json:"message"`
}

type outboundMessageBody struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type inboundEnvelope struct {
	Type              string          `json:"type"`
	Subtype           string          `json:"subtype"`
	RequestID         string          `json:"request_id"`
	Request           json.RawMessage `json:"request"`
	Response          json.RawMessage `json:"response"`
	SessionID         string          `json:"session_id"`
	Model             string          `json:"model"`
	ClaudeCodeVersion string          `json:"claude_code_version"`
	IsError           bool            `json:"is_error"`
	Result            string          `json:"result"`
	StopReason        string          `json:"stop_reason"`
	TerminalReason    string          `json:"terminal_reason"`
	Usage             json.RawMessage `json:"usage"`
	PermissionDenials json.RawMessage `json:"permission_denials"`
	APIErrorStatus    json.RawMessage `json:"api_error_status"`
	Message           json.RawMessage `json:"message"`
	ToolUseResult     json.RawMessage `json:"tool_use_result"`
	ToolResultMeta    json.RawMessage `json:"tool_result_meta"`
}

type controlResponseBody struct {
	Subtype   string          `json:"subtype"`
	RequestID string          `json:"request_id"`
	Response  json.RawMessage `json:"response"`
	Error     string          `json:"error"`
}

type controlSubtypeHeader struct {
	Subtype string `json:"subtype"`
}

type canUseToolRequest struct {
	Subtype               string          `json:"subtype"`
	ToolName              string          `json:"tool_name"`
	DisplayName           string          `json:"display_name"`
	Input                 json.RawMessage `json:"input"`
	Description           string          `json:"description"`
	PermissionSuggestions json.RawMessage `json:"permission_suggestions"`
	DecisionReason        string          `json:"decision_reason"`
	DecisionReasonType    string          `json:"decision_reason_type"`
	ToolUseID             string          `json:"tool_use_id"`
}

type messagePayload struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
	Usage   json.RawMessage `json:"usage,omitempty"`
}

type contentBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	Thinking  string          `json:"thinking,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   json.RawMessage `json:"content,omitempty"`
	IsError   bool            `json:"is_error,omitempty"`
}

func mapResultStatus(subtype string, isError bool, stopReason string) string {
	if stopReason == "cancelled" {
		return "cancelled"
	}
	if isError || (subtype != "" && subtype != "success") {
		return "failed"
	}
	return "completed"
}

func hasJSONPayload(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

func parseHTTPStatus(raw json.RawMessage) (int, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, false
	}
	var code int
	if err := json.Unmarshal(trimmed, &code); err == nil {
		return code, true
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		if parsed, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			return parsed, true
		}
	}
	return 0, false
}
