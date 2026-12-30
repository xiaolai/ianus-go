package acp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/acp"
)

func TestForkSessionSupportedAndCapabilities(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()

	sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()
	client := sc.(*acp.Client)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// Fails closed before Initialize has run.
	if _, err := client.ForkSession(ctx, dialect.ForkSessionRequest{
		SessionID:      "s-fork-pre",
		SourceNativeID: "ns-1",
		CWD:            "/tmp",
	}); !errors.Is(err, acp.ErrUnsupportedCapability) || !errors.Is(err, dialect.ErrUnsupportedCapability) {
		t.Fatalf("pre-init ForkSession err = %v, want ErrUnsupportedCapability", err)
	}

	initBytes := loadFixture(t, "agy_acp_initialize_response.json")
	var gotForkCWD string
	var gotForkSource string
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     int64          `json:"id"`
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "initialize":
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", initBytes)
			case "session/fork":
				gotForkSource, _ = msg.Params["sessionId"].(string)
				gotForkCWD, _ = msg.Params["cwd"].(string)
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%d,"result":{"sessionId":"ns-forked-1"}}`+"\n", msg.ID)
			case "session/prompt":
				sid, _ := msg.Params["sessionId"].(string)
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":%q,"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"forked-reply"}}}}`+"\n", sid)
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", msg.ID)
			}
		}
	}()

	info, err := client.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if !info.Capabilities.Fork || !client.Capabilities().Fork {
		t.Fatalf("expected Fork capability true from agy fixture, got info=%+v client=%+v", info.Capabilities, client.Capabilities())
	}

	if _, err := client.ForkSession(ctx, dialect.ForkSessionRequest{SessionID: "s-bad"}); !errors.Is(err, dialect.ErrProtocol) {
		t.Fatalf("empty SourceNativeID err = %v, want ErrProtocol", err)
	}

	forkedID, err := client.ForkSession(ctx, dialect.ForkSessionRequest{
		SessionID:      "s-forked",
		SourceNativeID: "ns-orig",
		CWD:            "/tmp/fork-work",
	})
	if err != nil {
		t.Fatalf("ForkSession: %v", err)
	}
	if forkedID != "ns-forked-1" {
		t.Fatalf("forkedID = %q, want ns-forked-1", forkedID)
	}
	if gotForkSource != "ns-orig" || gotForkCWD != "/tmp/fork-work" {
		t.Fatalf("session/fork params = (sessionId=%q, cwd=%q), want (ns-orig, /tmp/fork-work)", gotForkSource, gotForkCWD)
	}

	res, err := client.StartTurn(ctx, dialect.StartTurnRequest{
		SessionID: "s-forked",
		NativeID:  forkedID,
		TurnID:    "t-fork-1",
		Prompt:    "hello fork",
	})
	if err != nil || res.Summary != "forked-reply" {
		t.Fatalf("StartTurn on forked session: res=%+v err=%v", res, err)
	}
}

func TestForkSessionFailsClosedWhenCapabilityAbsent(t *testing.T) {
	cases := []struct {
		name     string
		initResp string
	}{
		{
			name:     "absent_fork_cap",
			initResp: `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}`,
		},
		{
			name:     "null_fork_cap",
			initResp: `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"fork":null}}}}`,
		},
		{
			name:     "false_fork_cap",
			initResp: `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"fork":false}}}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pp := newPipePair()
			defer pp.closePeer()
			sc, err := acp.NewGrok().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
			if err != nil {
				t.Fatalf("Attach: %v", err)
			}
			defer func() { _ = sc.Close() }()
			client := sc.(*acp.Client)

			var forkWireCalls atomic.Int32
			go func() {
				scan := bufio.NewScanner(pp.peerR)
				for scan.Scan() {
					var msg struct {
						ID     int64  `json:"id"`
						Method string `json:"method"`
					}
					_ = json.Unmarshal(scan.Bytes(), &msg)
					switch msg.Method {
					case "initialize":
						_, _ = fmt.Fprintf(pp.peerW, "%s\n", tc.initResp)
					case "session/fork":
						forkWireCalls.Add(1)
						_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%d,"result":{"sessionId":"unexpected"}}`+"\n", msg.ID)
					}
				}
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			info, err := client.Initialize(ctx)
			if err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			if info.Capabilities.Fork {
				t.Fatalf("expected Fork=false, got %+v", info.Capabilities)
			}
			_, err = client.ForkSession(ctx, dialect.ForkSessionRequest{
				SessionID:      "s-2",
				SourceNativeID: "ns-1",
				CWD:            "/tmp",
			})
			if !errors.Is(err, acp.ErrUnsupportedCapability) || !errors.Is(err, dialect.ErrUnsupportedCapability) {
				t.Fatalf("ForkSession err = %v, want ErrUnsupportedCapability", err)
			}
			if forkWireCalls.Load() != 0 {
				t.Fatalf("expected zero wire session/fork calls when capability absent, got %d", forkWireCalls.Load())
			}
		})
	}
}
