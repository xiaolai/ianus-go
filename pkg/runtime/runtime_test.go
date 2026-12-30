package runtime_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const envFakeACP = "IANUS_RUNTIME_TEST_FAKE_ACP"

func TestMain(m *testing.M) {
	if os.Getenv(envFakeACP) == "1" {
		runFakeACP()
		os.Exit(0)
	}
	goleak.VerifyTestMain(m)
}

func runFakeACP() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	write := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	var lastSess string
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
				"result": map[string]any{
					"protocolVersion": 1,
					"agentInfo":       map[string]any{"name": "fake-agy", "version": "1.0.0"},
					"agentCapabilities": map[string]any{
						"loadSession":         true,
						"sessionCapabilities": map[string]any{"fork": map[string]any{}},
					},
				},
			})
		case "session/new":
			lastSess = "native-sess-1"
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"sessionId": lastSess},
			})
		case "session/fork":
			srcID, _ := msg.Params["sessionId"].(string)
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"sessionId": srcID + "-forked"},
			})
		case "session/prompt":
			sid, _ := msg.Params["sessionId"].(string)
			prompt := extractPromptText(msg.Params)
			if strings.Contains(prompt, "APPROVAL") {
				write(map[string]any{
					"jsonrpc": "2.0", "id": 9001, "method": "session/request_permission",
					"params": map[string]any{
						"sessionId": sid,
						"toolCall":  map[string]any{"title": "run echo"},
						"options": []map[string]any{
							{"optionId": "allow_once", "name": "Allow", "kind": "allow_once"},
							{"optionId": "reject_once", "name": "Deny", "kind": "reject_once"},
						},
					},
				})
				if sc.Scan() {
					var permResp struct {
						Result struct {
							Outcome struct {
								Outcome  string `json:"outcome"`
								OptionID string `json:"optionId"`
							} `json:"outcome"`
						} `json:"result"`
					}
					_ = json.Unmarshal(sc.Bytes(), &permResp)
					write(map[string]any{
						"jsonrpc": "2.0", "method": "session/update",
						"params": map[string]any{
							"sessionId": sid,
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content":       map[string]any{"type": "text", "text": permResp.Result.Outcome.Outcome + ":" + permResp.Result.Outcome.OptionID},
							},
						},
					})
				}
			} else if strings.Contains(prompt, "WAIT_CANCEL") {
				write(map[string]any{
					"jsonrpc": "2.0", "method": "session/update",
					"params": map[string]any{
						"sessionId": sid,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "working"},
						},
					},
				})
				for sc.Scan() {
					var inner struct {
						Method string `json:"method"`
					}
					_ = json.Unmarshal(sc.Bytes(), &inner)
					if inner.Method == "session/cancel" {
						write(map[string]any{
							"jsonrpc": "2.0", "id": msg.ID,
							"result": map[string]any{"stopReason": "cancelled"},
						})
						break
					}
				}
				continue
			} else {
				write(map[string]any{
					"jsonrpc": "2.0", "method": "session/update",
					"params": map[string]any{
						"sessionId": sid,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "echo:" + prompt},
						},
					},
				})
			}
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"stopReason": "end_turn"},
			})
		case "session/cancel":
			_ = lastSess
		case "session/close":
			write(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		}
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
}

func extractPromptText(params map[string]any) string {
	blocks, _ := params["prompt"].([]any)
	if len(blocks) == 0 {
		return ""
	}
	first, _ := blocks[0].(map[string]any)
	text, _ := first["text"].(string)
	return text
}

func newFakeWrapper(t *testing.T) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	script := filepath.Join(t.TempDir(), "fake-agy.sh")
	body := "#!/bin/sh\n" + envFakeACP + "=1 exec \"" + exe + "\" \"$@\"\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil { //nolint:gosec // executable test wrapper script
		t.Fatalf("write wrapper: %v", err)
	}
	return script
}

func TestRuntimeEndToEndApprovalCancelAndReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	home := t.TempDir()
	wrapper := newFakeWrapper(t)
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.KillGrace = 200 * time.Millisecond
	cfg.GOOS = "darwin"
	cfg.BinaryOverrides = map[account.Provider]string{account.ProviderAgy: wrapper}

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
			AccountID: "acct-agy-1",
			Provider:  account.ProviderAgy,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	sub := rt.Subscribe(activity.FilterAll())
	defer sub.Close()

	srv, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: home})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	if srv.Protocol.Name != "fake-agy" {
		t.Fatalf("unexpected server info: %+v", srv.Protocol)
	}
	if len(rt.ListServers()) != 1 {
		t.Fatalf("ListServers len=%d want 1", len(rt.ListServers()))
	}

	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{ServerID: srv.ServerID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}

	// Normal turn + dedup + conflict check.
	res, err := rt.RunTurn(ctx, runtime.RunTurnRequest{
		TurnID: "turn-1", SessionID: sess.SessionID, Principal: "p1", RequestID: "req-1", Prompt: "hello",
	})
	if err != nil || res.State != state.TurnCompleted || !res.CommittedOutput {
		t.Fatalf("RunTurn hello = %+v, %v", res, err)
	}
	dup, err := rt.RunTurn(ctx, runtime.RunTurnRequest{
		SessionID: sess.SessionID, Principal: "p1", RequestID: "req-1", Prompt: "hello",
	})
	if err != nil || !dup.Deduplicated || dup.TurnID != "turn-1" {
		t.Fatalf("expected dedup hit, got %+v, %v", dup, err)
	}
	if _, err := rt.RunTurn(ctx, runtime.RunTurnRequest{
		SessionID: sess.SessionID, Principal: "p1", RequestID: "req-1", Prompt: "different",
	}); !errors.Is(err, state.ErrDuplicateConflict) {
		t.Fatalf("expected ErrDuplicateConflict, got %v", err)
	}

	// Approval turn resolved with owner check.
	aprDone := make(chan runtime.TurnResult, 1)
	go func() {
		r, _ := rt.RunTurn(ctx, runtime.RunTurnRequest{
			TurnID: "turn-apr", SessionID: sess.SessionID, Principal: "p1", RequestID: "req-apr", Prompt: "APPROVAL",
		})
		aprDone <- r
	}()
	var pending []approval.PendingRequest
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		pending = rt.ListPendingApprovals(approval.Filter{TurnID: "turn-apr"})
		if len(pending) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(pending) != 1 {
		t.Fatalf("expected 1 pending approval, got %d", len(pending))
	}
	owner := approval.CallerOwner{SessionID: sess.SessionID, TurnID: "turn-apr", AccountID: acct.AccountID, Generation: acct.Generation, Principal: "p1"}
	wrongOwner := owner
	wrongOwner.Principal = "intruder"
	if err := rt.ResolveApproval(pending[0].ApprovalID, wrongOwner, approval.Decision{Kind: approval.DecisionAllowOnce}); !errors.Is(err, approval.ErrApprovalOwnerMismatch) {
		t.Fatalf("expected ErrApprovalOwnerMismatch, got %v", err)
	}
	if err := rt.ResolveApproval(pending[0].ApprovalID, owner, approval.Decision{Kind: approval.DecisionAllowOnce, OptionID: "allow_once"}); err != nil {
		t.Fatalf("ResolveApproval: %v", err)
	}
	if aprRes := <-aprDone; aprRes.State != state.TurnCompleted {
		t.Fatalf("approval turn = %+v", aprRes)
	}

	// Cancel turn flow.
	cancelDone := make(chan runtime.TurnResult, 1)
	go func() {
		r, _ := rt.RunTurn(ctx, runtime.RunTurnRequest{
			TurnID: "turn-cancel", SessionID: sess.SessionID, Principal: "p1", RequestID: "req-cancel", Prompt: "WAIT_CANCEL",
		})
		cancelDone <- r
	}()
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		hist, histSub, hErr := rt.SubscribeFrom(ctx, 0, activity.Filter{SessionID: sess.SessionID, TurnID: "turn-cancel", MaxLevel: activity.LevelL1, Kinds: []activity.Kind{activity.KindMessageDelta}})
		histSub.Close()
		if hErr == nil && len(hist) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := rt.CancelTurn(ctx, "turn-cancel"); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}
	if cRes := <-cancelDone; cRes.State != state.TurnCancelled {
		t.Fatalf("cancel turn = %+v", cRes)
	}

	// Doctor + SubscribeFrom monotonic gap-free check.
	doc, err := rt.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor: %v", err)
	}
	if doc.LastSeq == 0 || len(doc.Accounts) != 1 || len(doc.ActiveServers) != 1 || doc.PendingApprovals != 0 {
		t.Fatalf("unexpected DoctorReport: %+v", doc)
	}
	history, hSub, err := rt.SubscribeFrom(ctx, 0, activity.FilterAll())
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	defer hSub.Close()
	if len(history) == 0 {
		t.Fatal("expected non-empty journal history")
	}
	for i := 1; i < len(history); i++ {
		if history[i].Seq != history[i-1].Seq+1 {
			t.Fatalf("seq gap between %d and %d", history[i-1].Seq, history[i].Seq)
		}
	}
}

func TestRuntimeStartupReconcile(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	dbPath := filepath.Join(home, "runtime.db")

	st, err := journal.Open(dbPath, journal.Options{})
	if err != nil {
		t.Fatalf("journal.Open: %v", err)
	}
	if _, err := st.RegisterAccountTx(ctx, journal.AccountRecord{
		AccountID: "acct-dead", Provider: "agy", IsolationMode: journal.IsolationIsolated,
		ProfileDir: filepath.Join(home, "engines", "agy", "acct-dead"), AuthState: journal.AuthLoggedIn,
	}, nil); err != nil {
		t.Fatalf("RegisterAccountTx: %v", err)
	}
	if _, err := st.UpsertServer(ctx, journal.ServerRecord{
		ServerID: "srv-dead", Dialect: "acp-v1", Provider: "agy", AccountID: "acct-dead",
		IsolationScope: "isolated:acct-dead", State: journal.ServerReady, PID: 999999, PGID: 999999, OSStartTime: 1,
	}); err != nil {
		t.Fatalf("UpsertServer: %v", err)
	}
	if _, err := st.CreateSession(ctx, journal.SessionRecord{
		SessionID: "sess-dead", ServerID: "srv-dead", AccountID: "acct-dead", Provider: "agy",
		Dialect: "acp-v1", AccountGeneration: 1, IsolationMode: journal.IsolationIsolated, CWD: home, State: journal.SessionActive,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	var digest [32]byte
	if _, err := st.CreateTurn(ctx, journal.TurnRecord{
		TurnID: "turn-dead", SessionID: "sess-dead", ServerID: "srv-dead", AccountID: "acct-dead",
		AccountGeneration: 1, Principal: "p1", RequestID: "r1", RequestDigest: digest, State: journal.TurnRunning,
	}); err != nil {
		t.Fatalf("CreateTurn: %v", err)
	}
	if _, err := st.AcquireLease(ctx, journal.LeaseRecord{
		LeaseID: "lease-dead", ServerID: "srv-dead", TurnID: "turn-dead",
		PID: 999999, PGID: 999999, OSStartTime: 1, LockKey: "server:dead", Status: journal.LeaseStatusActive,
	}); err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}
	_ = st.Close()

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	rep := rt.StartupReport()
	if rep.LostLeases != 1 || rep.LostTurns != 1 || rep.DetachedServers != 1 {
		t.Fatalf("unexpected StartupReport: %+v", rep)
	}
}

func TestRuntimeGeminiClaudeACPOptInAndForkE2E(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	captureFile := filepath.Join(t.TempDir(), "gemini-launch.txt")
	geminiWrapper := filepath.Join(t.TempDir(), "fake-gemini.sh")
	geminiBody := "#!/bin/sh\nprintf '%s|%s\\n' \"$*\" \"$GEMINI_CLI_HOME\" > \"" + captureFile + "\"\n" + envFakeACP + "=1 exec \"" + exe + "\" \"$@\"\n"
	if err := os.WriteFile(geminiWrapper, []byte(geminiBody), 0o700); err != nil { //nolint:gosec // executable test wrapper script
		t.Fatalf("write gemini wrapper: %v", err)
	}
	claudeACPWrapper := newFakeWrapper(t)

	home := t.TempDir()
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.KillGrace = 200 * time.Millisecond
	cfg.GOOS = "darwin"
	cfg.EnableClaudeACP = true
	cfg.BinaryOverrides = map[account.Provider]string{
		account.ProviderGemini: geminiWrapper,
		account.ProviderClaude: claudeACPWrapper,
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

	// 1. Gemini ACP: verify --acp, GEMINI_CLI_HOME, OpenSession, ForkSession, and RunTurn on forked session.
	gemAcct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "acct-gem-e2e",
			Provider:  account.ProviderGemini,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount gemini: %v", err)
	}
	gemSess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{AccountID: gemAcct.AccountID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession gemini: %v", err)
	}
	if gemSess.Dialect != string(dialect.DialectACP) {
		t.Fatalf("gemini dialect = %q, want acp-v1", gemSess.Dialect)
	}
	captured, err := os.ReadFile(captureFile) //nolint:gosec // test temp file
	if err != nil {
		t.Fatalf("read gemini capture: %v", err)
	}
	wantCapture := "--acp|" + filepath.Join(gemAcct.ProfileDir, "gemini_home")
	if strings.TrimSpace(string(captured)) != wantCapture {
		t.Fatalf("gemini launch = %q, want %q", strings.TrimSpace(string(captured)), wantCapture)
	}
	forkedGem, err := rt.ForkSession(ctx, runtime.ForkSessionRequest{SourceSessionID: gemSess.SessionID})
	if err != nil {
		t.Fatalf("ForkSession gemini: %v", err)
	}
	if forkedGem.NativeID != gemSess.NativeID+"-forked" {
		t.Fatalf("forked native id = %q, want %q", forkedGem.NativeID, gemSess.NativeID+"-forked")
	}
	turnRes, err := rt.RunTurn(ctx, runtime.RunTurnRequest{
		SessionID: forkedGem.SessionID,
		Prompt:    "fork-turn",
	})
	if err != nil || turnRes.Result.Summary != "echo:fork-turn" {
		t.Fatalf("RunTurn on forked gemini session: res=%+v err=%v", turnRes, err)
	}

	// 2. Claude ACP opt-in via EnableClaudeACP=true and DialectOverride=claude-acp-v1.
	claudeAcct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "acct-claude-acp-e2e",
			Provider:  account.ProviderClaude,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount claude: %v", err)
	}
	clSrv, err := rt.StartServer(ctx, claudeAcct.AccountID, runtime.ServerOptions{
		CWD:             home,
		DialectOverride: dialect.DialectClaudeACP,
	})
	if err != nil {
		t.Fatalf("StartServer claude-acp-v1: %v", err)
	}
	if clSrv.Dialect != string(dialect.DialectClaudeACP) {
		t.Fatalf("claude server dialect = %q, want claude-acp-v1", clSrv.Dialect)
	}
	clSess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{ServerID: clSrv.ServerID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession claude-acp-v1: %v", err)
	}
	if clSess.Dialect != string(dialect.DialectClaudeACP) {
		t.Fatalf("claude session dialect = %q, want claude-acp-v1", clSess.Dialect)
	}
	clFork, err := rt.ForkSession(ctx, runtime.ForkSessionRequest{SourceSessionID: clSess.SessionID})
	if err != nil {
		t.Fatalf("ForkSession claude-acp-v1: %v", err)
	}
	if clFork.Dialect != string(dialect.DialectClaudeACP) {
		t.Fatalf("forked claude session dialect = %q, want claude-acp-v1", clFork.Dialect)
	}
}
