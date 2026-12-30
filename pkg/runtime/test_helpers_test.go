package runtime_test

import (
	"bufio"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
)

const (
	fakeACPBinName       = "ianus-fake-acp"
	fakeGeminiBinName    = "ianus-fake-gemini"
	fakeClaudeACPBinName = "ianus-fake-claude-acp"
	fakeCodex25BinName   = "ianus-fake-codex-25"
	fakeCodex100BinName  = "ianus-fake-codex-100"
	fakeCodex99BinName   = "ianus-fake-codex-99"
)

func invokedPath() string {
	if len(os.Args) > 0 && os.Args[0] != "" {
		if filepath.IsAbs(os.Args[0]) {
			return os.Args[0]
		}
		if abs, err := filepath.Abs(os.Args[0]); err == nil {
			return abs
		}
	}
	exe, _ := os.Executable()
	return exe
}

func invokedStem() string {
	return strings.TrimSuffix(strings.ToLower(filepath.Base(invokedPath())), ".exe")
}

func linkOrCopyTestBinary(t *testing.T, dir, stem string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	name := stem
	if goruntime.GOOS == "windows" {
		name += ".exe"
	}
	dst := filepath.Join(dir, name)
	if err := os.Link(exe, dst); err == nil {
		return dst
	}
	data, err := os.ReadFile(exe) //nolint:gosec // copying own test binary to temp dir
	if err != nil {
		t.Fatalf("read test executable: %v", err)
	}
	if err := os.WriteFile(dst, data, 0o700); err != nil { //nolint:gosec // executable test helper binary
		t.Fatalf("write test helper %s: %v", dst, err)
	}
	return dst
}

func recordGeminiLaunch() {
	line := strings.Join(os.Args[1:], " ") + "|" + os.Getenv("GEMINI_CLI_HOME") + "\n"
	_ = os.WriteFile(invokedPath()+".capture", []byte(line), 0o600) //nolint:gosec // test helper capture file next to temp binary
}

func runFakeClaudeACPInit() {
	line, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err != nil && line == "" {
		os.Exit(1)
	}
	if !strings.Contains(line, `"method":"initialize"`) {
		os.Exit(2)
	}
	_, _ = io.WriteString(os.Stdout, `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true},"agentInfo":{"name":"@zed-industries/claude-agent-acp","title":"Claude Agent","version":"0.23.1"},"authMethods":[]}}`+"\n")
}

func runFakeCodex(usedPct int) {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	write := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	for sc.Scan() {
		var msg struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		if json.Unmarshal(sc.Bytes(), &msg) != nil {
			continue
		}
		switch msg.Method {
		case "initialize":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"userAgent": "fake-codex/0.180.0", "codexHome": "/tmp"},
			})
		case "account/read":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{
					"account":            map[string]any{"type": "chatgpt", "email": "warm.canary@example.com", "planType": "pro"},
					"requiresOpenaiAuth": false,
				},
			})
		case "account/rateLimits/read":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{
					"ordinaryUsageAllowed": true,
					"rateLimits": map[string]any{
						"primary":   map[string]any{"usedPercent": usedPct, "windowDurationMins": 300},
						"secondary": map[string]any{"usedPercent": 10, "windowDurationMins": 10080},
					},
				},
			})
		case "thread/start":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"thread": map[string]any{"id": "thr-1"}},
			})
		case "turn/start":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"turn": map[string]any{"id": "trn-1", "status": "inProgress"}},
			})
			write(map[string]any{
				"jsonrpc": "2.0", "method": "account/rateLimits/updated",
				"params": map[string]any{
					"ordinaryUsageAllowed": false,
					"rateLimits":           map[string]any{"primary": map[string]any{"usedPercent": 100, "windowDurationMins": 300}},
				},
			})
			write(map[string]any{
				"jsonrpc": "2.0", "method": "turn/completed",
				"params": map[string]any{
					"threadId": "thr-1",
					"turn":     map[string]any{"id": "trn-1", "status": "failed", "error": map[string]any{"message": "HTTP 429 rate limit exceeded"}},
				},
			})
		}
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
}
