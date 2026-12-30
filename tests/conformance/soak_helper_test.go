package conformance_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
)

const envCrashFile = "IANUS_CONF_CRASH_FILE"

func runSoakHelper(mode string, sc *bufio.Scanner, write func(any)) bool {
	switch mode {
	case "codex-burst":
		runCodexBurstHelper(sc, write)
		return true
	case "acp-burst":
		runACPBurstHelper(sc, write)
		return true
	case "claude-burst":
		runClaudeBurstHelper(sc, write)
		return true
	case "crash-toggle":
		runCrashToggleHelper(sc, write)
		return true
	case "dump-env":
		runDumpEnvHelper(sc, write)
		return true
	default:
		return false
	}
}

func runCodexBurstHelper(sc *bufio.Scanner, write func(any)) {
	for sc.Scan() {
		var msg struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if json.Unmarshal(sc.Bytes(), &msg) != nil {
			continue
		}
		switch msg.Method {
		case "initialize":
			write(map[string]any{
				"id": msg.ID,
				"result": map[string]any{
					"userAgent":      "fake-codex/1.0",
					"codexHome":      "/tmp/fake-codex",
					"platformFamily": "unix",
					"platformOs":     "macos",
				},
			})
		case "thread/start":
			write(map[string]any{
				"id":     msg.ID,
				"result": map[string]any{"thread": map[string]any{"id": "thr-burst-1"}},
			})
		case "turn/start":
			write(map[string]any{
				"id":     msg.ID,
				"result": map[string]any{"turn": map[string]any{"id": "nt-burst-1", "status": "inProgress"}},
			})
			write(map[string]any{
				"method": "turn/started",
				"params": map[string]any{"threadId": "thr-burst-1", "turn": map[string]any{"id": "nt-burst-1", "status": "inProgress"}},
			})
			for i := range 150 {
				write(map[string]any{
					"method": "item/agentMessage/delta",
					"params": map[string]any{
						"threadId": "thr-burst-1",
						"turnId":   "nt-burst-1",
						"itemId":   "m-1",
						"delta":    fmt.Sprintf("cx-%d ", i),
					},
				})
			}
			write(map[string]any{
				"method": "turn/completed",
				"params": map[string]any{"threadId": "thr-burst-1", "turn": map[string]any{"id": "nt-burst-1", "status": "completed"}},
			})
		}
	}
}

func runACPBurstHelper(sc *bufio.Scanner, write func(any)) {
	for sc.Scan() {
		var msg struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if json.Unmarshal(sc.Bytes(), &msg) != nil {
			continue
		}
		switch msg.Method {
		case "initialize":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"protocolVersion": 1, "agentInfo": map[string]any{"name": "acp-burst", "version": "1.0.0"}, "agentCapabilities": map[string]any{}},
			})
		case "session/new":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"sessionId": "acp-burst-sess"},
			})
		case "session/prompt":
			sid, _ := msg.Params["sessionId"].(string)
			for i := range 150 {
				write(map[string]any{
					"jsonrpc": "2.0", "method": "session/update",
					"params": map[string]any{
						"sessionId": sid,
						"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": fmt.Sprintf("acp-%d ", i)}},
					},
				})
			}
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"stopReason": "end_turn"}})
		case "session/close":
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		}
	}
}

func runClaudeBurstHelper(sc *bufio.Scanner, write func(any)) {
	for sc.Scan() {
		var msg struct {
			Type      string `json:"type"`
			RequestID string `json:"request_id"`
		}
		_ = json.Unmarshal(sc.Bytes(), &msg)
		switch msg.Type {
		case "control_request":
			write(map[string]any{
				"type": "control_response",
				"response": map[string]any{
					"subtype":    "success",
					"request_id": msg.RequestID,
					"response":   map[string]any{"version": "burst"},
				},
			})
		case "user":
			for i := range 150 {
				write(map[string]any{
					"type": "assistant",
					"message": map[string]any{
						"content": []map[string]any{{"type": "text", "text": fmt.Sprintf("cl-%d ", i)}},
					},
				})
			}
			write(map[string]any{
				"type": "result", "subtype": "success", "is_error": false,
				"result": "claude-burst-ok", "stop_reason": "end_turn",
			})
		}
	}
}

func runCrashToggleHelper(sc *bufio.Scanner, write func(any)) {
	for sc.Scan() {
		var msg struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if json.Unmarshal(sc.Bytes(), &msg) != nil {
			continue
		}
		switch msg.Method {
		case "initialize":
			if f := os.Getenv(envCrashFile); f != "" {
				if _, err := os.Stat(f); err == nil { //nolint:gosec // G703: temp file path injected by test
					os.Exit(9)
				}
			}
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"protocolVersion": 1, "agentInfo": map[string]any{"name": "crash-toggle", "version": "1.0.0"}, "agentCapabilities": map[string]any{}},
			})
		case "session/new":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"sessionId": "ct-sess-1"},
			})
		case "session/prompt":
			sid, _ := msg.Params["sessionId"].(string)
			write(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{
					"sessionId": sid,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "healthy-after-clear"}},
				},
			})
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"stopReason": "end_turn"}})
		case "session/close":
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		}
	}
}

func runDumpEnvHelper(sc *bufio.Scanner, write func(any)) {
	keys := []string{
		"ANTHROPIC_API_KEY", "OPENAI_API_KEY", "CODEX_HOME",
		"CLAUDE_CONFIG_DIR", "GROK_HOME", "CLAUDECODE",
		"HOME", "PATH", "USER",
	}
	for sc.Scan() {
		var msg struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if json.Unmarshal(sc.Bytes(), &msg) != nil {
			continue
		}
		switch msg.Method {
		case "initialize":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"protocolVersion": 1, "agentInfo": map[string]any{"name": "dump-env", "version": "1.0.0"}, "agentCapabilities": map[string]any{}},
			})
		case "session/new":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"sessionId": "env-sess-1"},
			})
		case "session/prompt":
			sid, _ := msg.Params["sessionId"].(string)
			snapshot := make(map[string]string, len(keys))
			for _, k := range keys {
				if v, ok := os.LookupEnv(k); ok {
					snapshot[k] = v
				}
			}
			b, _ := json.Marshal(snapshot)
			write(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{
					"sessionId": sid,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": string(b)}},
				},
			})
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"stopReason": "end_turn"}})
		case "session/close":
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		}
	}
}
