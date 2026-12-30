//go:build live

package conformance_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/dialect/codexapp"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func openHermeticRuntime(t *testing.T) (*runtime.Runtime, string) {
	t.Helper()
	home := t.TempDir()
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.GOOS = "darwin"
	cfg.KillGrace = 2 * time.Second
	cfg.PathEnv = os.Getenv("PATH")
	rt, err := runtime.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := rt.Close(ctx); err != nil {
			t.Errorf("runtime.Close: %v", err)
		}
	})
	return rt, home
}

func requireBinary(t *testing.T, name string) string {
	t.Helper()
	p, err := exec.LookPath(name)
	if err != nil {
		t.Fatalf("required live binary %q not found on PATH: %v", name, err)
	}
	return p
}

func TestLiveCodexInitializeAndAccountRead(t *testing.T) {
	bin := requireBinary(t, "codex")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rt, home := openHermeticRuntime(t)

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "live-codex-1",
			Provider:  account.ProviderCodex,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	srv, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: home, BinaryPath: bin})
	if err != nil {
		t.Fatalf("StartServer codex: %v", err)
	}
	cli, ok := rt.ServerClient(srv.ServerID)
	if !ok {
		t.Fatalf("ServerClient missing for %s", srv.ServerID)
	}
	codexCli, ok := cli.(*codexapp.Client)
	if !ok {
		t.Fatalf("expected *codexapp.Client, got %T", cli)
	}
	acctResp, err := codexCli.AccountRead(ctx, false)
	if err != nil {
		t.Fatalf("codex account/read: %v", err)
	}
	t.Logf("codex initialized version=%q codexHome=%q account=%+v", srv.Protocol.Version, srv.Protocol.CodexHome, acctResp)
}

func TestLiveAgyInitialize(t *testing.T) {
	bin := requireBinary(t, "agy")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rt, home := openHermeticRuntime(t)

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "live-agy-1",
			Provider:  account.ProviderAgy,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	srv, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: home, BinaryPath: bin})
	if err != nil {
		t.Fatalf("StartServer agy: %v", err)
	}
	t.Logf("agy initialized name=%q version=%q proto=%q", srv.Protocol.Name, srv.Protocol.Version, srv.Protocol.ProtocolVersion)
}

func TestLiveGrokInitialize(t *testing.T) {
	bin := requireBinary(t, "grok")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	rt, home := openHermeticRuntime(t)

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "live-grok-1",
			Provider:  account.ProviderGrok,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	srv, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: home, BinaryPath: bin})
	if err != nil {
		t.Fatalf("StartServer grok: %v", err)
	}
	t.Logf("grok initialized name=%q version=%q proto=%q", srv.Protocol.Name, srv.Protocol.Version, srv.Protocol.ProtocolVersion)
}

func TestLiveClaudeLoopbackSSEStreamTurnDenyInterrupt(t *testing.T) {
	bin := requireBinary(t, "claude")
	const dummyToken = "dummy-loopback-token-0000" //nolint:gosec // synthetic loopback-only stub token

	var phase atomic.Int32 // 1=text, 2=tool_use+deny, 3=interrupt
	var callNum atomic.Int32
	interruptStarted := make(chan struct{}, 1)

	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if !strings.HasSuffix(r.URL.Path, "/v1/messages") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		flusher, _ := w.(http.Flusher)

		switch phase.Load() {
		case 1:
			writeSSEText(w, flusher, "msg_1", "hello from loopback")
		case 2:
			n := callNum.Add(1)
			if n == 1 && !strings.Contains(string(body), "tool_result") {
				writeSSEToolUse(w, flusher, "msg_2", "toolu_deny_1", "Bash", map[string]any{
					"command": "touch /tmp/ianus_should_not_write.txt",
				})
				return
			}
			writeSSEText(w, flusher, "msg_3", "denied ok")
		case 3:
			writeSSEStartAndDelta(w, flusher, "msg_4", "streaming")
			select {
			case interruptStarted <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-time.After(15 * time.Second):
			}
		default:
			writeSSEText(w, flusher, "msg_0", "ok")
		}
	}))
	defer stub.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	rt, home := openHermeticRuntime(t)
	workDir := t.TempDir()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "live-claude-1",
			Provider:  account.ProviderClaude,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
		BackendEnv: &account.BackendEnv{
			Ref:       "loopback-stub",
			BaseURL:   stub.URL,
			AuthToken: dummyToken,
			Model:     "claude-sonnet-4-20250514",
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount claude: %v", err)
	}
	srv, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{
		CWD:           workDir,
		BinaryPath:    bin,
		NoPersistence: true,
		ClaudeBare:    true,
	})
	if err != nil {
		t.Fatalf("StartServer claude: %v", err)
	}
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{ServerID: srv.ServerID, CWD: workDir})
	if err != nil {
		t.Fatalf("OpenSession claude: %v", err)
	}

	// 1. Streaming text turn.
	phase.Store(1)
	res, err := rt.RunTurn(ctx, runtime.RunTurnRequest{
		TurnID: "live-c-1", SessionID: sess.SessionID, Principal: "live", RequestID: "rc1", Prompt: "say hi",
	})
	if err != nil || res.State != state.TurnCompleted {
		t.Fatalf("claude streaming turn = %+v, %v", res, err)
	}
	t.Logf("claude text turn summary=%q", res.Result.Summary)

	// 2. Permission prompt -> deny.
	phase.Store(2)
	callNum.Store(0)
	denyDone := make(chan runtime.TurnResult, 1)
	go func() {
		r, _ := rt.RunTurn(ctx, runtime.RunTurnRequest{
			TurnID: "live-c-2", SessionID: sess.SessionID, Principal: "live", RequestID: "rc2", Prompt: "write a file",
		})
		denyDone <- r
	}()
	var pending []approval.PendingRequest
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		pending = rt.ListPendingApprovals(approval.Filter{TurnID: "live-c-2"})
		if len(pending) > 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if len(pending) == 0 {
		t.Fatal("expected claude can_use_tool pending approval")
	}
	owner := approval.CallerOwner{SessionID: sess.SessionID, TurnID: "live-c-2", AccountID: acct.AccountID, Generation: acct.Generation, Principal: "live"}
	if err := rt.ResolveApproval(pending[0].ApprovalID, owner, approval.Decision{Kind: approval.DecisionDeny, Reason: "loopback deny"}); err != nil {
		t.Fatalf("ResolveApproval deny: %v", err)
	}
	denyRes := <-denyDone
	if denyRes.State != state.TurnCompleted {
		t.Fatalf("claude deny turn = %+v", denyRes)
	}
	if _, statErr := os.Stat("/tmp/ianus_should_not_write.txt"); statErr == nil {
		t.Fatal("denied Write tool actually created file")
	}
	t.Logf("claude deny turn denials=%s", denyRes.Result.PermissionDenials)

	// 3. Interrupt.
	phase.Store(3)
	intDone := make(chan runtime.TurnResult, 1)
	go func() {
		r, _ := rt.RunTurn(ctx, runtime.RunTurnRequest{
			TurnID: "live-c-3", SessionID: sess.SessionID, Principal: "live", RequestID: "rc3", Prompt: "stream forever",
		})
		intDone <- r
	}()
	select {
	case <-interruptStarted:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for interrupt stub request")
	}
	if err := rt.CancelTurn(ctx, "live-c-3"); err != nil {
		t.Fatalf("CancelTurn claude: %v", err)
	}
	select {
	case intRes := <-intDone:
		t.Logf("claude interrupt turn state=%d err=%v", intRes.State, intRes.Err)
		if intRes.State != state.TurnCancelled {
			t.Fatalf("claude interrupt turn state = %d, want %d (TurnCancelled)", intRes.State, state.TurnCancelled)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for interrupted claude turn to finish")
	}

	// Verify dummy token never leaked into committed journal envelopes.
	hist, sub, err := rt.SubscribeFrom(ctx, 0, activity.FilterAll())
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	sub.Close()
	for _, env := range hist {
		b, _ := json.Marshal(env)
		if strings.Contains(string(b), dummyToken) {
			t.Fatalf("dummy token leaked in activity seq=%d", env.Seq)
		}
	}
	_ = home
}

func TestLiveClaudeDeepSeekOptIn(t *testing.T) {
	apiKey := strings.TrimSpace(os.Getenv("IANUS_LIVE_DEEPSEEK_API_KEY"))
	if apiKey == "" {
		t.Skip("IANUS_LIVE_DEEPSEEK_API_KEY not set")
	}
	bin := requireBinary(t, "claude")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	rt, home := openHermeticRuntime(t)

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "live-deepseek-1",
			Provider:  account.ProviderClaude,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
		BackendEnv: &account.BackendEnv{
			Ref:       "deepseek-optin",
			BaseURL:   "https://api.deepseek.com/anthropic",
			AuthToken: apiKey,
			Model:     "deepseek-chat",
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	srv, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: home, BinaryPath: bin, NoPersistence: true, ClaudeBare: true})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{ServerID: srv.ServerID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	res, err := rt.RunTurn(ctx, runtime.RunTurnRequest{SessionID: sess.SessionID, Prompt: "Reply with the single word ok."})
	if err != nil || res.State != state.TurnCompleted {
		t.Fatalf("deepseek turn = %+v, %v", res, err)
	}
}
