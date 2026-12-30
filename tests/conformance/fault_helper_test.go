package conformance_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/runtime"
)

const (
	envFaultMode     = "IANUS_CONF_FAULT_MODE"
	envCountFile     = "IANUS_CONF_COUNT_FILE"
	envChildPIDFile  = "IANUS_CONF_CHILD_PID_FILE"
	envCanaryLiteral = "CNRY_CUSTOM_89a7f6b5e4d3c2b1"
)

func TestMain(m *testing.M) {
	if mode := os.Getenv(envFaultMode); mode != "" {
		runFaultHelper(mode)
		os.Exit(0)
	}
	goleak.VerifyTestMain(m)
}

func runFaultHelper(mode string) {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	write := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}

	if runSoakHelper(mode, sc, write) {
		return
	}
	if mode == "claude-canary" {
		runClaudeCanaryHelper(sc, write)
		return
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
			if mode == "ignore-sigterm" {
				// Spawn a SIGTERM-ignoring grandchild sharing this process group.
				cmd := exec.Command("sh", "-c", "trap '' TERM; sleep 60") //nolint:gosec // test helper
				if err := cmd.Start(); err == nil {
					if pidFile := os.Getenv(envChildPIDFile); pidFile != "" {
						_ = os.WriteFile(pidFile, []byte(strconv.Itoa(cmd.Process.Pid)), 0o600) //nolint:gosec // G703: temp file path injected by test
					}
				}
			}
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"protocolVersion": 1, "agentInfo": map[string]any{"name": mode, "version": "1.0.0"}, "agentCapabilities": map[string]any{}},
			})
		case "session/new":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"sessionId": "conf-sess-1"},
			})
		case "session/prompt":
			sid, _ := msg.Params["sessionId"].(string)
			handleFaultPrompt(mode, sid, msg.ID, sc, write)
		}
	}
}

func runClaudeCanaryHelper(sc *bufio.Scanner, write func(any)) {
	for sc.Scan() {
		var msg struct {
			Type      string `json:"type"`
			RequestID string `json:"request_id"`
		}
		_ = json.Unmarshal(sc.Bytes(), &msg)
		switch msg.Type {
		case "control_request":
			_, _ = fmt.Fprintf(os.Stderr, "stderr leak %s\n", envCanaryLiteral)
			write(map[string]any{
				"type": "control_response",
				"response": map[string]any{
					"subtype":    "success",
					"request_id": msg.RequestID,
					"response":   map[string]any{"version": "stub"},
				},
			})
		case "user":
			_, _ = fmt.Fprintf(os.Stderr, "turn stderr %s\n", envCanaryLiteral)
			write(map[string]any{
				"type": "assistant",
				"message": map[string]any{
					"content": []map[string]any{{"type": "text", "text": "echo " + envCanaryLiteral}},
				},
			})
			write(map[string]any{
				"type": "result", "subtype": "success", "is_error": false,
				"result": "done " + envCanaryLiteral, "stop_reason": "end_turn",
			})
		}
	}
}

func handleFaultPrompt(mode, sid string, id any, sc *bufio.Scanner, write func(any)) {
	switch mode {
	case "crash-mid-turn":
		if f := os.Getenv(envCountFile); f != "" {
			_ = os.WriteFile(f, []byte("1"), 0o600) //nolint:gosec // G703: temp file path injected by test
		}
		write(map[string]any{
			"jsonrpc": "2.0", "method": "session/update",
			"params": map[string]any{"sessionId": sid, "update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "partial"}}},
		})
		os.Exit(7)
	case "oversized":
		big := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"` + sid + `","blob":"` + strings.Repeat("A", 16<<10) + `"}}` + "\n"
		_, _ = io.WriteString(os.Stdout, big)
		write(map[string]any{
			"jsonrpc": "2.0", "method": "session/update",
			"params": map[string]any{"sessionId": sid, "update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "recovered"}}},
		})
		write(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"}})
	case "unknown-field":
		raw := fmt.Sprintf(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":%q,"update":{"sessionUpdate":"future_variant","futureField":{"x":42}}}}`+"\n", sid)
		_, _ = io.WriteString(os.Stdout, raw)
		write(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"}})
	case "approval-race":
		write(map[string]any{
			"jsonrpc": "2.0", "id": 7001, "method": "session/request_permission",
			"params": map[string]any{
				"sessionId": sid,
				"toolCall":  map[string]any{"title": "race tool"},
				"options": []map[string]any{
					{"optionId": "allow_once", "name": "Allow", "kind": "allow_once"},
					{"optionId": "reject_once", "name": "Deny", "kind": "reject_once"},
				},
			},
		})
		for sc.Scan() {
			var inner struct {
				ID     any    `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(sc.Bytes(), &inner)
			if inner.Method == "session/cancel" {
				write(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "cancelled"}})
				return
			}
			if inner.ID != nil {
				write(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "cancelled"}})
				return
			}
		}
	case "burst":
		for i := range 60 {
			write(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{
					"sessionId": sid,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": fmt.Sprintf("chunk-%d", i)}},
				},
			})
		}
		write(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"}})
	default:
		write(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"}})
	}
}

func makeWrapper(t *testing.T, mode string, extraEnv ...string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	script := filepath.Join(t.TempDir(), "fake-"+mode+".sh")
	var b strings.Builder
	b.WriteString("#!/bin/sh\n")
	b.WriteString("export " + envFaultMode + "=" + mode + "\n")
	for _, kv := range extraEnv {
		b.WriteString("export " + kv + "\n")
	}
	b.WriteString(`exec "` + exe + `" "$@"` + "\n")
	if err := os.WriteFile(script, []byte(b.String()), 0o700); err != nil { //nolint:gosec // executable test wrapper script
		t.Fatalf("write wrapper: %v", err)
	}
	return script
}

func openTestRuntime(t *testing.T, home string, provider account.Provider, wrapper string, maxFrame int) *runtime.Runtime {
	t.Helper()
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.GOOS = "darwin"
	cfg.KillGrace = 250 * time.Millisecond
	if maxFrame > 0 {
		cfg.MaxFrameBytes = maxFrame
	}
	cfg.BinaryOverrides = map[account.Provider]string{provider: wrapper}
	rt, err := runtime.Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	return rt
}
