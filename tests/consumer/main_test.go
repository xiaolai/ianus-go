package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const consumerFakeACPEnv = "IANUS_CONSUMER_FAKE_ACP"

func TestMain(m *testing.M) {
	if os.Getenv(consumerFakeACPEnv) == "1" {
		runConsumerFakeACP()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func runConsumerFakeACP() {
	sc := bufio.NewScanner(os.Stdin)
	write := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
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
				"result": map[string]any{
					"protocolVersion":   1,
					"agentInfo":         map[string]any{"name": "consumer-acp", "version": "1.0.0"},
					"agentCapabilities": map[string]any{},
				},
			})
		case "session/new":
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"sessionId": "consumer-native-1"},
			})
		case "session/prompt":
			sid, _ := msg.Params["sessionId"].(string)
			write(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{
					"sessionId": sid,
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": "consumer-ok"},
					},
				},
			})
			write(map[string]any{
				"jsonrpc": "2.0", "id": msg.ID,
				"result": map[string]any{"stopReason": "end_turn"},
			})
		}
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
}

func TestPublicAPIOnly(t *testing.T) {
	cfg := runtime.DefaultConfig()
	if cfg.MaxFrameBytes != rpc.DefaultMaxFrameBytes {
		t.Fatalf("MaxFrameBytes=%d want %d", cfg.MaxFrameBytes, rpc.DefaultMaxFrameBytes)
	}

	clk := state.NewFakeClock(time.Unix(100, 0))
	clk.Advance(5 * time.Second)
	if !clk.Now().Equal(time.Unix(105, 0)) {
		t.Fatalf("unexpected clock time: %v", clk.Now())
	}

	fr := rpc.NewFramer(strings.NewReader(`{"ok":true}`+"\n"), cfg.MaxFrameBytes, cfg.MaxJSONDepth)
	frame, err := fr.ReadFrame()
	if err != nil || string(frame) != `{"ok":true}` {
		t.Fatalf("ReadFrame() = %q, %v", frame, err)
	}

	if got := activity.RedactText("Bearer abcdefghijklmnop"); strings.Contains(got, "abcdefghijklmnop") {
		t.Fatalf("secret leaked: %q", got)
	}
}

func TestFullPublicLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	wrapper := filepath.Join(t.TempDir(), "consumer-agy.sh")
	body := "#!/bin/sh\n" + consumerFakeACPEnv + "=1 exec \"" + exe + "\" \"$@\"\n"
	if err := os.WriteFile(wrapper, []byte(body), 0o700); err != nil {
		t.Fatalf("write wrapper: %v", err)
	}

	home := t.TempDir()
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.GOOS = "darwin"
	cfg.KillGrace = 200 * time.Millisecond
	cfg.BinaryOverrides = map[account.Provider]string{account.ProviderAgy: wrapper}

	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer func() {
		if cErr := rt.Close(context.Background()); cErr != nil {
			t.Errorf("runtime.Close: %v", cErr)
		}
	}()

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: "consumer-acct-1",
			Provider:  account.ProviderAgy,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	liveSub := rt.Subscribe(activity.FilterAll())
	defer liveSub.Close()

	srv, err := rt.StartServer(ctx, acct.AccountID, runtime.ServerOptions{CWD: home})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{ServerID: srv.ServerID, CWD: home})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	turn, err := rt.RunTurn(ctx, runtime.RunTurnRequest{
		TurnID: "consumer-turn-1", SessionID: sess.SessionID, Principal: "consumer", RequestID: "r1", Prompt: "ping",
	})
	if err != nil || turn.State != state.TurnCompleted || !turn.CommittedOutput {
		t.Fatalf("RunTurn = %+v, %v", turn, err)
	}

	hist, replaySub, err := rt.SubscribeFrom(ctx, 0, activity.FilterAll())
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	defer replaySub.Close()
	if len(hist) == 0 {
		t.Fatal("expected committed activity history")
	}

	accts, err := rt.ListAccounts(ctx, account.ProviderAgy)
	if err != nil || len(accts) != 1 {
		t.Fatalf("ListAccounts = %+v, %v", accts, err)
	}
	if len(rt.ListServers()) != 1 {
		t.Fatalf("expected 1 active server, got %d", len(rt.ListServers()))
	}
	if pending := rt.ListPendingApprovals(approval.Filter{}); len(pending) != 0 {
		t.Fatalf("expected 0 pending approvals, got %d", len(pending))
	}
	doc, err := rt.Doctor(ctx)
	if err != nil || doc.LastSeq == 0 {
		t.Fatalf("Doctor = %+v, %v", doc, err)
	}
}
