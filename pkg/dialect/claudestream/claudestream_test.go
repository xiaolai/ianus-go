package claudestream_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/claudestream"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func loadFixtureBytes(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "..", "tests", "conformance", "testdata", name)) //nolint:gosec // test fixture under repo testdata
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return b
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

func TestBuildLaunchPlan(t *testing.T) {
	d := claudestream.New()
	plan, err := d.BuildLaunchPlan(dialect.Profile{
		Provider: dialect.ProviderClaude,
		Mode:     state.IsolationIsolated,
		Env:      []string{"CLAUDE_CONFIG_DIR=/tmp/cc", "HOME=/tmp/h"},
	}, dialect.LaunchOptions{Model: "claude-sonnet-4-20250514"})
	if err != nil {
		t.Fatalf("BuildLaunchPlan: %v", err)
	}
	if plan.Binary != "claude" {
		t.Fatalf("binary = %q, want claude", plan.Binary)
	}
	for _, flag := range []string{"--print", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--permission-prompt-tool", "stdio", "--no-session-persistence", "--bare", "--model"} {
		if !slices.Contains(plan.Args, flag) {
			t.Fatalf("missing flag %q in %v", flag, plan.Args)
		}
	}
}

func TestGoldenSessionReplayUIInvalidateBeforeInitAndInterrupt(t *testing.T) {
	sessionNDJSON := loadFixtureBytes(t, "claude_stream_session.ndjson")
	_ = loadFixtureBytes(t, "claude_stream_init.json")
	_ = loadFixtureBytes(t, "claude_stream_control_can_use_tool.json")
	_ = loadFixtureBytes(t, "claude_stream_result_success.json")
	lines := strings.Split(strings.TrimSpace(string(sessionNDJSON)), "\n")
	if len(lines) != 8 {
		t.Fatalf("expected 8 lines in claude_stream_session.ndjson, got %d", len(lines))
	}

	const canaryValue = "canary-anthropic-custom-xyz123"
	red := activity.NewRedactor(canaryValue)
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	var firstOut atomic.Int32

	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink: rec,
		OnFirstOutput: func(turnID string) {
			if turnID == "t-1" {
				firstOut.Add(1)
			}
		},
		Approvals: dialect.ApprovalHandlerFunc(func(_ context.Context, req dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
			if req.NativeRequestID != "00000000-0000-0000-0000-000000000020" {
				t.Errorf("unexpected req id %q", req.NativeRequestID)
			}
			return dialect.ApprovalDecision{Kind: dialect.ApprovalDeny, Reason: "Hermetic deny"}, nil
		}),
	}, dialect.AttachOptions{Redactor: red})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	gotDeny := make(chan string, 1)
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			line := scan.Text()
			var env struct {
				Type      string `json:"type"`
				RequestID string `json:"request_id"`
				Request   struct {
					Subtype string `json:"subtype"`
				} `json:"request"`
			}
			_ = json.Unmarshal([]byte(line), &env)
			switch {
			case env.Type == "control_request" && env.Request.Subtype == "initialize":
				// Emit system:ui_invalidate BEFORE system:init (observed live under --bare).
				_, _ = io.WriteString(pp.peerW, `{"type":"system","subtype":"ui_invalidate","reason":"`+canaryValue+`"}`+"\n")
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", strings.Replace(lines[0], "req_init_1", env.RequestID, 1))
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", lines[1])
			case env.Type == "user":
				for i := 2; i <= 6; i++ {
					_, _ = fmt.Fprintf(pp.peerW, "%s\n", lines[i])
				}
			case env.Type == "control_response":
				gotDeny <- line
			case env.Type == "control_request" && env.Request.Subtype == "interrupt":
				_, _ = fmt.Fprintf(pp.peerW, "%s\n", strings.Replace(lines[7], "req_intr_2", env.RequestID, 1))
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	info, err := sc.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if info.ProtocolVersion != "stream-json-v1" {
		t.Fatalf("unexpected info: %+v", info)
	}
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1"})
	if err != nil || nativeID == "" {
		t.Fatalf("StartSession: id=%q err=%v", nativeID, err)
	}

	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-1", Prompt: "write"})
	if err != nil {
		t.Fatalf("StartTurn: %v", err)
	}
	if res.Status != "completed" || res.StopReason != "end_turn" || !bytes.Contains(res.PermissionDenials, []byte("toolu_perm_01")) {
		t.Fatalf("unexpected TurnResult: %+v", res)
	}
	denyLine := <-gotDeny
	if !strings.Contains(denyLine, `"behavior":"deny"`) || !strings.Contains(denyLine, `"Hermetic deny"`) {
		t.Fatalf("unexpected deny response: %s", denyLine)
	}
	if err := sc.CancelTurn(ctx, nativeID, "t-1"); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}
	if firstOut.Load() != 1 {
		t.Fatalf("OnFirstOutput fired %d times, want 1", firstOut.Load())
	}

	var sawToolStart, sawToolDone, sawMsg, sawUIInvalidate bool
	for _, env := range rec.snapshot() {
		if strings.Contains(string(env.Raw), canaryValue) || strings.Contains(string(env.Payload), canaryValue) {
			t.Fatalf("custom canary leaked in envelope: %+v", env)
		}
		if env.Level == activity.LevelL2 && bytes.Contains(env.Raw, []byte("ui_invalidate")) {
			sawUIInvalidate = true
		}
		if env.Kind == activity.KindToolStarted {
			sawToolStart = true
		} else if env.Kind == activity.KindToolCompleted && bytes.Contains(env.Payload, []byte(`"is_error":true`)) {
			sawToolDone = true
		} else if env.Kind == activity.KindMessageDelta {
			sawMsg = true
		}
	}
	if !sawToolStart || !sawToolDone || !sawMsg || !sawUIInvalidate {
		t.Fatalf("missing expected events: toolStart=%v toolDone=%v msg=%v uiInvalidate=%v",
			sawToolStart, sawToolDone, sawMsg, sawUIInvalidate)
	}
}

func TestAllowUnknownControlSubtypeSchemaDriftAndOversizedFrame(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	var protErrs atomic.Int32

	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink: rec,
		Approvals: dialect.ApprovalHandlerFunc(func(_ context.Context, _ dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
			return dialect.ApprovalDecision{Kind: dialect.ApprovalAllowOnce}, nil
		}),
		OnProtocolErr: func(error, json.RawMessage) {
			protErrs.Add(1)
		},
	}, dialect.AttachOptions{MaxFrameBytes: 1024})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	ctrlOut := make(chan map[string]string, 1)
	go func() {
		resps := make(map[string]string)
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var env struct {
				Type     string `json:"type"`
				Response struct {
					RequestID string `json:"request_id"`
					Subtype   string `json:"subtype"`
				} `json:"response"`
			}
			_ = json.Unmarshal(scan.Bytes(), &env)
			if env.Type == "control_response" {
				resps[env.Response.RequestID] = scan.Text()
				if len(resps) == 2 {
					ctrlOut <- resps
				}
			}
			if env.Type == "user" {
				_, _ = io.WriteString(pp.peerW, strings.Repeat("x", 2048)+"\n")
				_, _ = io.WriteString(pp.peerW, `{"type":"future_claude_event","data":123}`+"\n")
				_, _ = io.WriteString(pp.peerW, `{"type":"control_request","request_id":"req-allow","request":{"subtype":"can_use_tool","tool_name":"Read","input":{"file_path":"/tmp/a"},"tool_use_id":"tu1"}}`+"\n")
				_, _ = io.WriteString(pp.peerW, `{"type":"control_request","request_id":"req-weird","request":{"subtype":"unknown_future_ctrl"}}`+"\n")
				_, _ = io.WriteString(pp.peerW, `{"type":"result","subtype":"error_during_execution","is_error":true,"stop_reason":"end_turn"}`+"\n")
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s1", TurnID: "t1", Prompt: "go"})
	if err != nil {
		t.Fatalf("StartTurn: %v", err)
	}
	if res.Status != "failed" || res.Error != "error_during_execution" {
		t.Fatalf("unexpected TurnResult: %+v", res)
	}

	resps := <-ctrlOut
	if !strings.Contains(resps["req-allow"], `"behavior":"allow"`) {
		t.Fatalf("req-allow = %s", resps["req-allow"])
	}
	if !strings.Contains(resps["req-weird"], `"subtype":"error"`) {
		t.Fatalf("req-weird expected fail-closed error, got %s", resps["req-weird"])
	}
	if protErrs.Load() != 1 {
		t.Fatalf("expected 1 oversized-frame protocol error, got %d", protErrs.Load())
	}

	var sawDrift, sawWeirdRaw bool
	for _, env := range rec.snapshot() {
		if env.Level == activity.LevelL2 && bytes.Contains(env.Raw, []byte("future_claude_event")) {
			sawDrift = true
		}
		if env.Level == activity.LevelL2 && bytes.Contains(env.Raw, []byte("unknown_future_ctrl")) {
			sawWeirdRaw = true
		}
	}
	if !sawDrift || !sawWeirdRaw {
		t.Fatalf("missing L2 raw preservation: drift=%v weird=%v", sawDrift, sawWeirdRaw)
	}
}

func TestNilApprovalHandlerFailsClosed(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	got := make(chan string, 1)
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			if strings.Contains(scan.Text(), `"req-nil"`) {
				got <- scan.Text()
				return
			}
		}
	}()
	_, _ = io.WriteString(pp.peerW, `{"type":"control_request","request_id":"req-nil","request":{"subtype":"can_use_tool","tool_name":"Write","input":{}}}`+"\n")
	select {
	case line := <-got:
		if !strings.Contains(line, `"behavior":"deny"`) {
			t.Fatalf("expected fail-closed deny, got %s", line)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fail-closed deny")
	}
}

func TestExplicitInterruptMapsErrorResultToCancelled(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}

	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink: rec,
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	turnStarted := make(chan struct{}, 1)
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var env struct {
				Type      string `json:"type"`
				RequestID string `json:"request_id"`
				Request   struct {
					Subtype string `json:"subtype"`
				} `json:"request"`
			}
			_ = json.Unmarshal(scan.Bytes(), &env)
			switch {
			case env.Type == "user":
				turnStarted <- struct{}{}
			case env.Type == "control_request" && env.Request.Subtype == "interrupt":
				_, _ = fmt.Fprintf(pp.peerW, `{"type":"control_response","response":{"subtype":"success","request_id":%q,"response":{"still_queued":[]}}}`+"\n", env.RequestID)
				_, _ = io.WriteString(pp.peerW, `{"type":"result","subtype":"error_during_execution","is_error":true,"stop_reason":"stop_sequence"}`+"\n")
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	resCh := make(chan dialect.TurnResult, 1)
	errCh := make(chan error, 1)
	go func() {
		r, e := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-int", TurnID: "t-int", Prompt: "long"})
		resCh <- r
		errCh <- e
	}()
	<-turnStarted
	if err := sc.CancelTurn(ctx, "s-int", "t-int"); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}
	res := <-resCh
	if err := <-errCh; err != nil {
		t.Fatalf("StartTurn err = %v", err)
	}
	if res.Status != "cancelled" {
		t.Fatalf("Status = %q, want cancelled (res=%+v)", res.Status, res)
	}
	var sawCancelled bool
	for _, env := range rec.snapshot() {
		if env.Kind == activity.KindTurnCancelled {
			sawCancelled = true
		}
	}
	if !sawCancelled {
		t.Fatal("expected activity.KindTurnCancelled event")
	}
}
