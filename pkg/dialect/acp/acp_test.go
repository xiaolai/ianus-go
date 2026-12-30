package acp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/internal/testserver"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/acp"
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestMain(m *testing.M) {
	if testserver.MaybeRunHelper() {
		os.Exit(0)
	}
	goleak.VerifyTestMain(m)
}

func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "..", "tests", "conformance", "testdata", name)) //nolint:gosec // test fixture under repo testdata
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, b); err != nil {
		t.Fatalf("compact json %s: %v", name, err)
	}
	return buf.Bytes()
}

type pipePair struct {
	client dialect.Transport
	peerR  *io.PipeReader
	peerW  *io.PipeWriter
}

func newPipePair() pipePair {
	c2pR, c2pW := io.Pipe()
	p2cR, p2cW := io.Pipe()
	return pipePair{
		client: dialect.Transport{ReadCloser: p2cR, WriteCloser: c2pW},
		peerR:  c2pR,
		peerW:  p2cW,
	}
}

func (p pipePair) closePeer() {
	_ = p.peerR.Close()
	_ = p.peerW.Close()
}

type sinkRecorder struct {
	mu   sync.Mutex
	envs []activity.Envelope
}

func (s *sinkRecorder) Emit(e activity.Envelope) {
	s.mu.Lock()
	s.envs = append(s.envs, e)
	s.mu.Unlock()
}

func (s *sinkRecorder) snapshot() []activity.Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.envs)
}

func TestBuildLaunchPlanValidation(t *testing.T) {
	agy := acp.NewAgy()
	plan, err := agy.BuildLaunchPlan(dialect.Profile{
		Provider:      dialect.ProviderAgy,
		Mode:          state.IsolationIsolated,
		VendorHome:    "/tmp/agy_gemini",
		AgyAppDataRel: "antigravity-cli",
		Env:           []string{"HOME=/tmp/h"},
	}, dialect.LaunchOptions{CWD: "/tmp/w", AdditionalDirs: []string{"/tmp/extra"}})
	if err != nil {
		t.Fatalf("agy BuildLaunchPlan: %v", err)
	}
	wantAgy := []string{"acp", "--stdio", "--app-data-dir", "antigravity-cli", "--gemini-dir", "/tmp/agy_gemini", "--disable-telemetry", "--add-dir", "/tmp/extra"}
	if !slices.Equal(plan.Args, wantAgy) {
		t.Fatalf("agy args = %v, want %v", plan.Args, wantAgy)
	}
	for _, bad := range []string{"/tmp/abs", "../escape", "sub/dir", ".", ".."} {
		if _, err := agy.BuildLaunchPlan(dialect.Profile{
			Provider: dialect.ProviderAgy, Mode: state.IsolationIsolated,
			VendorHome: "/tmp/g", AgyAppDataRel: bad,
		}, dialect.LaunchOptions{}); !errors.Is(err, dialect.ErrInvalidLaunchConfig) {
			t.Fatalf("agy bad rel %q: err=%v, want ErrInvalidLaunchConfig", bad, err)
		}
	}

	grok := acp.NewGrok()
	longSock := "/" + strings.Repeat("a", acp.MaxUnixSunPathLen)
	if _, err := grok.BuildLaunchPlan(dialect.Profile{
		Provider: dialect.ProviderGrok, Mode: state.IsolationIsolated,
		VendorHome: "/tmp/g", HomeDir: "/tmp/h", GrokLeaderSock: longSock,
	}, dialect.LaunchOptions{}); !errors.Is(err, dialect.ErrInvalidLaunchConfig) {
		t.Fatalf("expected sun_path guard error, got %v", err)
	}
	if _, err := grok.BuildLaunchPlan(dialect.Profile{
		Provider: dialect.ProviderGrok, Mode: state.IsolationIsolated,
		VendorHome: "/tmp/g", GrokLeaderSock: "/tmp/gl.sock",
	}, dialect.LaunchOptions{}); !errors.Is(err, dialect.ErrInvalidLaunchConfig) {
		t.Fatalf("expected missing HOME error, got %v", err)
	}
	gPlan, err := grok.BuildLaunchPlan(dialect.Profile{
		Provider: dialect.ProviderGrok, Mode: state.IsolationIsolated,
		GrokLeaderSock: "/tmp/gl.sock",
		Env:            []string{"GROK_HOME=/tmp/g", "HOME=/tmp/h"},
	}, dialect.LaunchOptions{Model: "grok-4.7", ReasoningEffort: "high"})
	if err != nil {
		t.Fatalf("grok BuildLaunchPlan: %v", err)
	}
	wantGrok := []string{"agent", "--no-leader", "--leader-socket", "/tmp/gl.sock", "-m", "grok-4.7", "--reasoning-effort", "high", "stdio"}
	if !slices.Equal(gPlan.Args, wantGrok) {
		t.Fatalf("grok args = %v, want %v", gPlan.Args, wantGrok)
	}
}

func TestGoldenFixturesAgyAndGrok(t *testing.T) {
	cases := []struct {
		name        string
		d           *acp.Dialect
		initFix     string
		authFix     string
		notFoundFix string
		listFix     string
		wantName    string
		wantVersion string
		wantAuthCnt int
	}{
		{
			name:        "agy",
			d:           acp.NewAgy(),
			initFix:     "agy_acp_initialize_response.json",
			authFix:     "agy_acp_auth_required_error.json",
			notFoundFix: "agy_acp_method_not_found_error.json",
			wantName:    "Antigravity ACP Server",
			wantVersion: "1.6.5",
			wantAuthCnt: 3,
		},
		{
			name:        "grok",
			d:           acp.NewGrok(),
			initFix:     "grok_acp_initialize_response.json",
			authFix:     "grok_acp_auth_required_error.json",
			notFoundFix: "grok_acp_method_not_found_error.json",
			listFix:     "grok_acp_session_list_response.json",
			wantName:    "grok",
			wantVersion: "2.0.31",
			wantAuthCnt: 1,
		},
	}

	// Also verify agy_acp_abs_appdata_error.json parses as JSON-RPC -32603.
	var absErr struct {
		Error *rpc.RPCError `json:"error"`
	}
	if err := json.Unmarshal(loadFixture(t, "agy_acp_abs_appdata_error.json"), &absErr); err != nil || absErr.Error == nil || absErr.Error.Code != rpc.CodeInternalError {
		t.Fatalf("unexpected agy abs appdata fixture: %+v err=%v", absErr, err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			initBytes := loadFixture(t, tc.initFix)
			authBytes := loadFixture(t, tc.authFix)
			nfBytes := loadFixture(t, tc.notFoundFix)
			var listBytes []byte
			if tc.listFix != "" {
				listBytes = loadFixture(t, tc.listFix)
			}

			pp := newPipePair()
			defer pp.closePeer()
			var authCallback atomic.Bool
			sc, err := tc.d.Attach(context.Background(), pp.client, dialect.Callbacks{
				OnAuthError: func(p dialect.Provider, err error) {
					if p == tc.d.Provider() && errors.Is(err, dialect.ErrAuthRequired) {
						authCallback.Store(true)
					}
				},
			}, dialect.AttachOptions{})
			if err != nil {
				t.Fatalf("Attach: %v", err)
			}
			defer func() { _ = sc.Close() }()
			client := sc.(*acp.Client)

			go func() {
				scan := bufio.NewScanner(pp.peerR)
				for scan.Scan() {
					var req struct {
						ID     int64  `json:"id"`
						Method string `json:"method"`
					}
					_ = json.Unmarshal(scan.Bytes(), &req)
					switch req.Method {
					case "initialize":
						_, _ = fmt.Fprintf(pp.peerW, "%s\n", initBytes)
					case "session/new":
						_, _ = fmt.Fprintf(pp.peerW, "%s\n", authBytes)
					case "session/list":
						_, _ = fmt.Fprintf(pp.peerW, "%s\n", listBytes)
					case "nonexistent/method":
						_, _ = fmt.Fprintf(pp.peerW, "%s\n", bytes.Replace(nfBytes, []byte(`"id":4`), []byte(fmt.Sprintf(`"id":%d`, req.ID)), 1))
					}
				}
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			info, err := client.Initialize(ctx)
			if err != nil {
				t.Fatalf("Initialize: %v", err)
			}
			if info.Name != tc.wantName || info.Version != tc.wantVersion {
				t.Fatalf("info = (%q, %q), want (%q, %q)", info.Name, info.Version, tc.wantName, tc.wantVersion)
			}
			if !info.Capabilities.Resume || len(info.AuthMethods) != tc.wantAuthCnt {
				t.Fatalf("unexpected caps/authMethods: %+v", info)
			}

			_, err = client.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s1", CWD: "/tmp"})
			if !errors.Is(err, dialect.ErrAuthRequired) || !authCallback.Load() {
				t.Fatalf("expected ErrAuthRequired + callback, got err=%v cb=%v", err, authCallback.Load())
			}

			if len(listBytes) > 0 {
				list, err := client.ListSessions(ctx, "")
				if err != nil || len(list.Sessions) != 0 {
					t.Fatalf("ListSessions: list=%+v err=%v", list, err)
				}
			}

			err = client.Call(ctx, "nonexistent/method", nil, nil)
			if !errors.Is(err, dialect.ErrMethodNotFound) {
				t.Fatalf("unknown method error = %v, want ErrMethodNotFound", err)
			}
		})
	}
}

func TestSessionUpdatesPermissionCancelAndStrictMode(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	var firstOut atomic.Int32
	var malformedCount atomic.Int32

	sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink: rec,
		OnFirstOutput: func(turnID string) {
			if turnID == "t-1" {
				firstOut.Add(1)
			}
		},
		OnProtocolErr: func(error, json.RawMessage) {
			malformedCount.Add(1)
		},
		Approvals: dialect.ApprovalHandlerFunc(func(_ context.Context, req dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
			if req.NativeRequestID == "p-allow" {
				return dialect.ApprovalDecision{Kind: dialect.ApprovalAllowOnce}, nil
			}
			return dialect.ApprovalDecision{Kind: dialect.ApprovalDeny}, nil
		}),
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	variants := []string{
		"user_message_chunk", "agent_message_chunk", "agent_thought_chunk",
		"tool_call", "tool_call_update", "plan", "plan_update", "plan_removed",
		"available_commands_update", "current_mode_update", "config_option_update",
		"session_info_update", "usage_update", "compaction_update", "compaction_summary_chunk",
	}

	permOutcomes := make(chan map[string]string, 1)
	cancelledCh := make(chan struct{}, 1)
	go func() {
		gotPerms := make(map[string]string)
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID          `json:"id"`
				Method string          `json:"method"`
				Result json.RawMessage `json:"result"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "session/new":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ns-1"}}`+"\n", msg.ID.String())
			case "session/prompt":
				reqID := msg.ID.String()
				go func() {
					// Frame missing jsonrpc:2.0 must trigger OnMalformed under StrictJSONRPC2.
					_, _ = io.WriteString(pp.peerW, `{"method":"session/update","params":{"sessionId":"ns-1","update":{"sessionUpdate":"plan"}}}`+"\n")
					for _, v := range variants {
						_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ns-1","update":{"sessionUpdate":%q,"status":"completed"}}}`+"\n", v)
					}
					// Schema drift variant must still preserve L2 raw.
					_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ns-1","update":{"sessionUpdate":"future_unknown_variant"}}}`+"\n")
					_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","id":"p-allow","method":"session/request_permission","params":{"sessionId":"ns-1","toolCall":{"title":"Run"},"options":[{"optionId":"o1","name":"Allow","kind":"allow_once"},{"optionId":"o2","name":"Deny","kind":"reject_once"}]}}`+"\n")
					_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","id":"p-deny","method":"session/request_permission","params":{"sessionId":"ns-1","toolCall":{"title":"Del"},"options":[{"optionId":"o1","name":"Allow","kind":"allow_once"},{"optionId":"o2","name":"Deny","kind":"reject_once"}]}}`+"\n")
					<-cancelledCh
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}`+"\n", reqID)
				}()
			case "session/cancel":
				cancelledCh <- struct{}{}
			case "":
				if msg.ID.Kind == rpc.IDString {
					gotPerms[msg.ID.Str] = string(msg.Result)
					if len(gotPerms) == 2 {
						permOutcomes <- gotPerms
					}
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil || nativeID != "ns-1" {
		t.Fatalf("StartSession: id=%q err=%v", nativeID, err)
	}
	resCh := make(chan dialect.TurnResult, 1)
	go func() {
		res, terr := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-1", Prompt: "hi"})
		if terr != nil {
			t.Errorf("StartTurn: %v", terr)
		}
		resCh <- res
	}()

	var perms map[string]string
	select {
	case perms = <-permOutcomes:
	case <-ctx.Done():
		t.Fatal("timed out waiting for permission outcomes")
	}
	if !strings.Contains(perms["p-allow"], `"o1"`) || !strings.Contains(perms["p-deny"], `"o2"`) {
		t.Fatalf("unexpected permission outcomes: %+v", perms)
	}
	if err := sc.CancelTurn(ctx, nativeID, "t-1"); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}
	var res dialect.TurnResult
	select {
	case res = <-resCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for TurnResult")
	}
	if res.Status != "cancelled" || res.StopReason != "cancelled" {
		t.Fatalf("unexpected TurnResult: %+v", res)
	}
	if firstOut.Load() != 1 {
		t.Fatalf("OnFirstOutput fired %d times, want 1", firstOut.Load())
	}
	if malformedCount.Load() != 1 {
		t.Fatalf("StrictJSONRPC2 malformed count = %d, want 1", malformedCount.Load())
	}

	var l1Count, stateL0Count, stateL1Count, userMsgDeltaCount int
	var sawDrift, sawUserMsgRaw bool
	for _, env := range rec.snapshot() {
		if env.Level == activity.LevelL1 {
			l1Count++
		}
		if env.Kind == activity.KindSessionState {
			if env.Level == activity.LevelL0 {
				stateL0Count++
			} else {
				stateL1Count++
			}
		}
		if env.Kind == activity.KindMessageDelta && bytes.Contains(env.Raw, []byte("user_message_chunk")) {
			userMsgDeltaCount++
		}
		if env.Level == activity.LevelL2 && bytes.Contains(env.Raw, []byte("user_message_chunk")) {
			sawUserMsgRaw = true
		}
		if env.Level == activity.LevelL2 && bytes.Contains(env.Raw, []byte("future_unknown_variant")) {
			sawDrift = true
		}
	}
	if l1Count != 9 {
		t.Fatalf("got %d L1 events, want 9 (5 session.state moved to L0, user_message_chunk L2-only)", l1Count)
	}
	if stateL0Count != 5 || stateL1Count != 0 {
		t.Fatalf("KindSessionState levels: L0=%d L1=%d, want L0=5 L1=0", stateL0Count, stateL1Count)
	}
	if userMsgDeltaCount != 0 || !sawUserMsgRaw {
		t.Fatalf("user_message_chunk: KindMessageDelta=%d sawL2Raw=%v, want 0 and true", userMsgDeltaCount, sawUserMsgRaw)
	}
	if !sawDrift {
		t.Fatal("expected unknown sessionUpdate preserved in L2 raw")
	}
}
