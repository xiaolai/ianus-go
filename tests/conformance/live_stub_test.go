//go:build live

package conformance_test

import (
	"encoding/json"
	"fmt"
	"net/http"
)

func writeSSEEvent(w http.ResponseWriter, flusher http.Flusher, event string, payload any) {
	b, _ := json.Marshal(payload)
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
	if flusher != nil {
		flusher.Flush()
	}
}

func writeSSEStartAndDelta(w http.ResponseWriter, flusher http.Flusher, msgID, text string) {
	writeSSEEvent(w, flusher, "message_start", map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id": msgID, "type": "message", "role": "assistant",
			"model": "claude-sonnet-4-20250514", "content": []any{},
			"stop_reason": nil, "stop_sequence": nil,
			"usage": map[string]any{"input_tokens": 8, "output_tokens": 1},
		},
	})
	writeSSEEvent(w, flusher, "content_block_start", map[string]any{
		"type": "content_block_start", "index": 0,
		"content_block": map[string]any{"type": "text", "text": ""},
	})
	writeSSEEvent(w, flusher, "content_block_delta", map[string]any{
		"type": "content_block_delta", "index": 0,
		"delta": map[string]any{"type": "text_delta", "text": text},
	})
}

func writeSSEText(w http.ResponseWriter, flusher http.Flusher, msgID, text string) {
	writeSSEStartAndDelta(w, flusher, msgID, text)
	writeSSEEvent(w, flusher, "content_block_stop", map[string]any{"type": "content_block_stop", "index": 0})
	writeSSEEvent(w, flusher, "message_delta", map[string]any{
		"type":  "message_delta",
		"delta": map[string]any{"stop_reason": "end_turn", "stop_sequence": nil},
		"usage": map[string]any{"output_tokens": 4},
	})
	writeSSEEvent(w, flusher, "message_stop", map[string]any{"type": "message_stop"})
}

func writeSSEToolUse(w http.ResponseWriter, flusher http.Flusher, msgID, toolID, name string, input map[string]any) {
	inputJSON, _ := json.Marshal(input)
	writeSSEEvent(w, flusher, "message_start", map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id": msgID, "type": "message", "role": "assistant",
			"model": "claude-sonnet-4-20250514", "content": []any{},
			"stop_reason": nil, "stop_sequence": nil,
			"usage": map[string]any{"input_tokens": 12, "output_tokens": 1},
		},
	})
	writeSSEEvent(w, flusher, "content_block_start", map[string]any{
		"type": "content_block_start", "index": 0,
		"content_block": map[string]any{"type": "tool_use", "id": toolID, "name": name, "input": map[string]any{}},
	})
	writeSSEEvent(w, flusher, "content_block_delta", map[string]any{
		"type": "content_block_delta", "index": 0,
		"delta": map[string]any{"type": "input_json_delta", "partial_json": string(inputJSON)},
	})
	writeSSEEvent(w, flusher, "content_block_stop", map[string]any{"type": "content_block_stop", "index": 0})
	writeSSEEvent(w, flusher, "message_delta", map[string]any{
		"type":  "message_delta",
		"delta": map[string]any{"stop_reason": "tool_use", "stop_sequence": nil},
		"usage": map[string]any{"output_tokens": 10},
	})
	writeSSEEvent(w, flusher, "message_stop", map[string]any{"type": "message_stop"})
}
