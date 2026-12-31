package runtime_test

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const fakeCodexConflictPeerSrc = `package main

import (
	"bufio"
	"encoding/json"
	"os"
)

func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	write := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	for sc.Scan() {
		var msg struct {
			ID     any    ` + "`json:\"id\"`" + `
			Method string ` + "`json:\"method\"`" + `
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
					"account":            map[string]any{"type": "chatgpt", "email": "repro@example.com", "planType": "pro"},
					"requiresOpenaiAuth": false,
				},
			})
		case "account/rateLimits/read":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{
					"ordinaryUsageAllowed": true,
					"rateLimits": map[string]any{
						"primary":   map[string]any{"usedPercent": 10, "windowDurationMins": 300},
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
				"jsonrpc": "2.0", "method": "turn/started",
				"params": map[string]any{"threadId": "thr-1", "turn": map[string]any{"id": "trn-1", "status": "inProgress"}},
			})
			write(map[string]any{
				"jsonrpc": "2.0", "method": "item/agentMessage/delta",
				"params": map[string]any{"threadId": "thr-1", "turnId": "trn-1", "itemId": "m1", "delta": "PASS: Reviewer named."},
			})
			write(map[string]any{
				"jsonrpc": "2.0", "method": "item/completed",
				"params": map[string]any{
					"threadId": "thr-1",
					"turnId":   "trn-1",
					"item": map[string]any{
						"id":    "m1",
						"type":  "agentMessage",
						"phase": "final_answer",
						"text":  "CHANGES_REQUESTED: Add the reviewer name.",
					},
				},
			})
			write(map[string]any{
				"jsonrpc": "2.0", "method": "turn/completed",
				"params": map[string]any{"threadId": "thr-1", "turn": map[string]any{"id": "trn-1", "status": "completed"}},
			})
		}
	}
}
`

func buildFakeCodexConflictPeer(t *testing.T, ctx context.Context) string {
	t.Helper()
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "main.go")
	if err := os.WriteFile(srcPath, []byte(fakeCodexConflictPeerSrc), 0o600); err != nil {
		t.Fatalf("write fake peer source: %v", err)
	}
	binName := "fake-codex-conflict"
	if goruntime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(dir, binName)
	cmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, srcPath) //nolint:gosec // builds test-only fake codex stdio binary in temp dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build fake peer: %v\n%s", err, out)
	}
	return binPath
}

func TestOutcomeRepro_RuntimeConflictAndL2TurnBinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	fakeBin := buildFakeCodexConflictPeer(t, ctx)

	home := t.TempDir()
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.KillGrace = 200 * time.Millisecond
	cfg.BinaryOverrides = map[account.Provider]string{
		account.ProviderCodex: fakeBin,
	}

	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if cErr := rt.Close(context.Background()); cErr != nil {
			t.Errorf("Close: %v", cErr)
		}
	}()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "acct-codex-repro",
			Provider:  account.ProviderCodex,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	srv, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: home})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{ServerID: srv.ServerID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}

	res, err := rt.RunTurn(ctx, runtime.RunTurnRequest{
		TurnID:    "turn-conflict-1",
		SessionID: sess.SessionID,
		Principal: "p1",
		RequestID: "req-conflict-1",
		Prompt:    "review",
	})
	if err != nil {
		t.Errorf("RunTurn err = %v", err)
	}
	if res.State == state.TurnCompleted {
		t.Errorf("res.State = %v, want != TurnCompleted when delta conflicts with final item/completed", res.State)
	}

	hist, sub, err := rt.SubscribeFrom(ctx, 0, activity.Filter{
		TurnID:   res.TurnID,
		MaxLevel: activity.LevelL2,
	})
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	defer sub.Close()

	hasFinalForTurn := false
	for _, env := range hist {
		if env.TurnID != res.TurnID {
			continue
		}
		if bytes.Contains(env.Raw, []byte(`"item/completed"`)) ||
			bytes.Contains(env.Payload, []byte(`"item/completed"`)) ||
			(env.Kind != activity.KindTurnCompleted && strings.Contains(string(env.Kind), "completed")) {
			hasFinalForTurn = true
			break
		}
	}
	if !hasFinalForTurn {
		t.Errorf("expected at least one item/completed raw frame or structured item completion event under TurnID=%q (got %d envelopes, 0 finals)", res.TurnID, len(hist))
	}
}
