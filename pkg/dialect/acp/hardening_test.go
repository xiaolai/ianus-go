package acp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/acp"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func TestPreCanceledStartTurnDoesNotTouchWireOrTaint(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	var promptCount atomic.Int32
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "session/new":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ns-pre"}}`+"\n", msg.ID.String())
			case "session/prompt":
				promptCount.Add(1)
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}`+"\n", msg.ID.String())
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}

	preCanceled, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if _, err := sc.StartTurn(preCanceled, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-pre", Prompt: "skip"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled StartTurn err = %v, want context.Canceled", err)
	}
	if promptCount.Load() != 0 {
		t.Fatalf("pre-canceled StartTurn sent %d session/prompt frames, want 0", promptCount.Load())
	}
	for _, env := range rec.snapshot() {
		if env.TurnID == "t-pre" {
			t.Fatalf("pre-canceled StartTurn emitted unexpected event: %+v", env)
		}
	}

	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-ok", Prompt: "run"})
	if err != nil || res.Status != "completed" || promptCount.Load() != 1 {
		t.Fatalf("follow-up StartTurn: res=%+v err=%v prompts=%d", res, err, promptCount.Load())
	}
}

func TestAbandonedTurnTaintsCancelsApprovalSuppressesOutputAndClears(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	var firstOut atomic.Int32
	approvalEntered := make(chan struct{}, 1)
	approvalCanceled := make(chan struct{}, 1)
	var approvalCalls atomic.Int32

	sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink: rec,
		OnFirstOutput: func(turnID string) {
			if turnID == "t-abandon" {
				firstOut.Add(1)
			}
		},
		Approvals: dialect.ApprovalHandlerFunc(func(ctx context.Context, _ dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
			approvalCalls.Add(1)
			approvalEntered <- struct{}{}
			<-ctx.Done()
			approvalCanceled <- struct{}{}
			return dialect.ApprovalDecision{}, ctx.Err()
		}),
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	prompt1ID := make(chan rpc.ID, 1)
	cancelSeen := make(chan struct{}, 1)
	permResp := make(chan string, 2)
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
				Result json.RawMessage `json:"result"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "session/new":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ns-ab"}}`+"\n", msg.ID.String())
			case "session/prompt":
				if strings.Contains(string(msg.Params), "first") {
					prompt1ID <- msg.ID
				} else {
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}`+"\n", msg.ID.String())
				}
			case "session/cancel":
				cancelSeen <- struct{}{}
			case "":
				if msg.ID.Kind == rpc.IDString {
					permResp <- msg.ID.Str + ":" + string(msg.Result)
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}

	turnCtx, cancelTurn := context.WithCancel(ctx)
	turnErrCh := make(chan error, 1)
	go func() {
		_, terr := sc.StartTurn(turnCtx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-abandon", Prompt: "first"})
		turnErrCh <- terr
	}()
	p1 := <-prompt1ID

	// Send an approval request that blocks in HandleApproval.
	_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","id":"perm-1","method":"session/request_permission","params":{"sessionId":"ns-ab","toolCall":{"title":"Wait"},"options":[{"optionId":"o1","name":"Allow","kind":"allow_once"}]}}`+"\n")
	<-approvalEntered

	// Abandon StartTurn via ctx cancel.
	cancelTurn()
	if err := <-turnErrCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("abandoned StartTurn err = %v, want context.Canceled", err)
	}
	select {
	case <-approvalCanceled:
	case <-ctx.Done():
		t.Fatal("blocked HandleApproval was not canceled on turn abandonment")
	}
	select {
	case <-cancelSeen:
	case <-ctx.Done():
		t.Fatal("session/cancel was not sent on turn abandonment")
	}

	// Overlapping StartTurn must fail with ErrTurnInProgress until late response returns.
	if _, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-overlap", Prompt: "second"}); !errors.Is(err, dialect.ErrTurnInProgress) {
		t.Fatalf("overlapping StartTurn err = %v, want ErrTurnInProgress", err)
	}

	// Incoming approval while abandoned must fail closed without invoking HandleApproval.
	_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","id":"perm-late","method":"session/request_permission","params":{"sessionId":"ns-ab","toolCall":{"title":"Late"},"options":[{"optionId":"o1","name":"Allow","kind":"allow_once"}]}}`+"\n")
	for range 2 {
		got := <-permResp
		if !strings.Contains(got, `"cancelled"`) {
			t.Fatalf("expected cancelled permission outcome, got %s", got)
		}
	}
	if approvalCalls.Load() != 1 {
		t.Fatalf("HandleApproval called %d times, want 1 (abandoned approval must fail closed)", approvalCalls.Load())
	}

	// Late output chunk on abandoned turn must not fire OnFirstOutput.
	_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ns-ab","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"late"}}}}`+"\n")
	// Release late wire response.
	_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}`+"\n", p1.String())

	// Poll briefly until background call clears activePrompts.
	deadline := time.Now().Add(2 * time.Second)
	for {
		res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-after", Prompt: "third"})
		if err == nil {
			if res.Status != "completed" {
				t.Fatalf("t-after status = %q, want completed", res.Status)
			}
			break
		}
		if !errors.Is(err, dialect.ErrTurnInProgress) || time.Now().After(deadline) {
			t.Fatalf("t-after failed: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if firstOut.Load() != 0 {
		t.Fatalf("OnFirstOutput fired %d times for abandoned turn, want 0", firstOut.Load())
	}
	for _, env := range rec.snapshot() {
		if env.TurnID == "t-abandon" && env.Kind == activity.KindTurnFailed {
			t.Fatalf("abandoned turn unexpectedly emitted KindTurnFailed: %+v", env)
		}
	}
}

func TestFastTurnDrainNotificationsAndSummaryUsageBounds(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	var mu sync.Mutex
	seenFirst := make(map[string]int)

	sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{
		OnFirstOutput: func(turnID string) {
			mu.Lock()
			seenFirst[turnID]++
			mu.Unlock()
		},
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	bigChunk := strings.Repeat("é", 40*1024) // 80 KiB UTF-8, exceeds 64 KiB cap
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "session/new":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ns-fast"}}`+"\n", msg.ID.String())
			case "session/prompt":
				switch {
				case strings.Contains(string(msg.Params), "BIG"):
					b, _ := json.Marshal(bigChunk)
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ns-fast","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":%s}}}}`+"\n", b)
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ns-fast","update":{"sessionUpdate":"usage_update","used":99}}}`+"\n")
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn","usage":{"totalTokens":7}}}`+"\n", msg.ID.String())
				default:
					_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ns-fast","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hello-"}}}}`+"\n")
					_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ns-fast","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"world"}}}}`+"\n")
					_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ns-fast","update":{"sessionUpdate":"usage_update","used":42}}}`+"\n")
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}`+"\n", msg.ID.String())
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}

	for i := range 25 {
		tid := fmt.Sprintf("t-%d", i)
		res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: tid, Prompt: "fast"})
		if err != nil {
			t.Fatalf("turn %s: %v", tid, err)
		}
		if res.Summary != "hello-world" {
			t.Fatalf("turn %s summary = %q, want hello-world", tid, res.Summary)
		}
		if !bytes.Contains(res.Usage, []byte(`"used":42`)) {
			t.Fatalf("turn %s usage = %s, want usage_update fallback", tid, res.Usage)
		}
		mu.Lock()
		cnt := seenFirst[tid]
		mu.Unlock()
		if cnt != 1 {
			t.Fatalf("turn %s OnFirstOutput count = %d, want 1", tid, cnt)
		}
	}

	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-big", Prompt: "BIG"})
	if err != nil {
		t.Fatalf("t-big: %v", err)
	}
	if len(res.Summary) > 64*1024 || !utf8.ValidString(res.Summary) {
		t.Fatalf("t-big summary invalid or oversized: len=%d valid=%v", len(res.Summary), utf8.ValidString(res.Summary))
	}
	if !bytes.Contains(res.Usage, []byte(`"totalTokens":7`)) {
		t.Fatalf("t-big usage = %s, want promptResponse usage precedence", res.Usage)
	}
}

func TestMidTurnDisconnectCancelledAndResourceNotFound(t *testing.T) {
	t.Run("mid_turn_disconnect", func(t *testing.T) {
		pp := newPipePair()
		defer pp.closePeer()
		rec := &sinkRecorder{}
		sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		defer func() { _ = sc.Close() }()

		go func() {
			scan := bufio.NewScanner(pp.peerR)
			for scan.Scan() {
				var msg struct {
					ID     rpc.ID `json:"id"`
					Method string `json:"method"`
				}
				_ = json.Unmarshal(scan.Bytes(), &msg)
				switch msg.Method {
				case "session/new":
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ns-disc"}}`+"\n", msg.ID.String())
				case "session/prompt":
					_ = pp.peerW.Close()
					return
				}
			}
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-disc", Prompt: "die"})
		if !errors.Is(err, dialect.ErrClientClosed) || res.Status != "lost" || res.Error == "" {
			t.Fatalf("disconnect StartTurn: res=%+v err=%v, want status=lost + ErrClientClosed", res, err)
		}
		var sawLost, sawFailed bool
		for _, env := range rec.snapshot() {
			if env.Kind == activity.KindTurnLost {
				sawLost = true
			}
			if env.Kind == activity.KindTurnFailed {
				sawFailed = true
			}
		}
		if !sawLost || sawFailed {
			t.Fatalf("disconnect events: sawLost=%v sawFailed=%v, want true/false", sawLost, sawFailed)
		}
	})

	t.Run("rpc_cancelled_and_resource_not_found", func(t *testing.T) {
		pp := newPipePair()
		defer pp.closePeer()
		rec := &sinkRecorder{}
		sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		defer func() { _ = sc.Close() }()
		client := sc.(*acp.Client)

		go func() {
			scan := bufio.NewScanner(pp.peerR)
			for scan.Scan() {
				var msg struct {
					ID     rpc.ID `json:"id"`
					Method string `json:"method"`
				}
				_ = json.Unmarshal(scan.Bytes(), &msg)
				switch msg.Method {
				case "session/new":
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ns-err"}}`+"\n", msg.ID.String())
				case "session/prompt":
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32800,"message":"request cancelled"}}`+"\n", msg.ID.String())
				case "session/load":
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32002,"message":"session not found"}}`+"\n", msg.ID.String())
				}
			}
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-c", Prompt: "x"})
		if err != nil || res.Status != "cancelled" || res.StopReason != "cancelled" {
			t.Fatalf("-32800 StartTurn: res=%+v err=%v", res, err)
		}
		var sawCancelled bool
		for _, env := range rec.snapshot() {
			if env.Kind == activity.KindTurnCancelled {
				sawCancelled = true
			}
		}
		if !sawCancelled {
			t.Fatal("expected KindTurnCancelled for -32800")
		}
		err = client.LoadSession(ctx, dialect.ResumeSessionRequest{SessionID: "s-1", NativeID: "missing", CWD: "/tmp"})
		var rpcErr *rpc.RPCError
		if !errors.Is(err, dialect.ErrProtocol) || !errors.As(err, &rpcErr) || rpcErr.Code != rpc.CodeResourceNotFound {
			t.Fatalf("-32002 LoadSession err = %v, want ErrProtocol wrapping -32002", err)
		}
	})
}

func TestPermissionOutcomeAndNilApprovals(t *testing.T) {
	t.Run("cancel_overrides_and_unknown_option_fails_closed", func(t *testing.T) {
		pp := newPipePair()
		defer pp.closePeer()
		sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{
			Approvals: dialect.ApprovalHandlerFunc(func(_ context.Context, req dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
				if req.NativeRequestID == "p-cancel" {
					return dialect.ApprovalDecision{Kind: dialect.ApprovalCancel, OptionID: "o1"}, nil
				}
				return dialect.ApprovalDecision{Kind: dialect.ApprovalAllowOnce, OptionID: "unknown-opt"}, nil
			}),
		}, dialect.AttachOptions{})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		defer func() { _ = sc.Close() }()

		outcomes := make(chan map[string]string, 1)
		permDone := make(chan struct{})
		go func() {
			got := make(map[string]string)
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
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ns-perm"}}`+"\n", msg.ID.String())
				case "session/prompt":
					reqID := msg.ID.String()
					go func() {
						_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","id":"p-cancel","method":"session/request_permission","params":{"sessionId":"ns-perm","toolCall":{"title":"A"},"options":[{"optionId":"o1","name":"Allow","kind":"allow_once"}]}}`+"\n")
						_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","id":"p-unknown","method":"session/request_permission","params":{"sessionId":"ns-perm","toolCall":{"title":"B"},"options":[{"optionId":"o1","name":"Allow","kind":"allow_once"}]}}`+"\n")
						<-permDone
						_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}`+"\n", reqID)
					}()
				case "":
					if msg.ID.Kind == rpc.IDString {
						got[msg.ID.Str] = string(msg.Result)
						if len(got) == 2 {
							outcomes <- got
							close(permDone)
						}
					}
				}
			}
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		if _, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-p", Prompt: "go"}); err != nil {
			t.Fatalf("StartTurn: %v", err)
		}
		got := <-outcomes
		for id, raw := range got {
			if !strings.Contains(raw, `"cancelled"`) {
				t.Fatalf("permission %s = %s, want cancelled", id, raw)
			}
		}
	})

	t.Run("nil_approvals_emits_res", func(t *testing.T) {
		pp := newPipePair()
		defer pp.closePeer()
		rec := &sinkRecorder{}
		sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		defer func() { _ = sc.Close() }()

		permDone := make(chan string, 1)
		go func() {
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
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ns-nil"}}`+"\n", msg.ID.String())
				case "session/prompt":
					reqID := msg.ID.String()
					go func() {
						_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","id":"p-nil","method":"session/request_permission","params":{"sessionId":"ns-nil","toolCall":{"title":"A"},"options":[{"optionId":"o1","name":"Allow","kind":"allow_once"}]}}`+"\n")
						<-permDone
						_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}`+"\n", reqID)
					}()
				case "":
					if msg.ID.Str == "p-nil" {
						permDone <- string(msg.Result)
					}
				}
			}
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		if _, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-nil", Prompt: "go"}); err != nil {
			t.Fatalf("StartTurn: %v", err)
		}
		var sawRes bool
		for _, env := range rec.snapshot() {
			if env.Kind == activity.KindApprovalRes && bytes.Contains(env.Payload, []byte(`"cancelled"`)) {
				sawRes = true
			}
		}
		if !sawRes {
			t.Fatal("expected KindApprovalRes when cb.Approvals is nil")
		}
	})
}

func TestNullCapsSessionLifecycleAndClosedClientGuards(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	client := sc.(*acp.Client)

	promptRelease := make(chan struct{})
	failClose := true
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "initialize":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":null,"sessionCapabilities":{"resume":null,"load":null,"fork":null}}}}`+"\n", msg.ID.String())
			case "session/load", "session/resume":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{}}`+"\n", msg.ID.String())
			case "session/prompt":
				<-promptRelease
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}`+"\n", msg.ID.String())
			case "session/close":
				if failClose {
					failClose = false
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32603,"message":"close boom"}}`+"\n", msg.ID.String())
				} else {
					_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{}}`+"\n", msg.ID.String())
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	info, err := client.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if info.Capabilities.Resume || info.Capabilities.Fork {
		t.Fatalf("null caps yielded true: %+v", info.Capabilities)
	}
	if err := client.LoadSession(ctx, dialect.ResumeSessionRequest{SessionID: "s-load", NativeID: "ns-life", CWD: "/tmp"}); err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	if err := client.ResumeSession(ctx, dialect.ResumeSessionRequest{SessionID: "s-res", NativeID: "ns-life", CWD: "/tmp"}); err != nil {
		t.Fatalf("ResumeSession: %v", err)
	}

	turnDone := make(chan error, 1)
	go func() {
		_, terr := client.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-res", NativeID: "ns-life", TurnID: "t-l", Prompt: "wait"})
		turnDone <- terr
	}()
	time.Sleep(25 * time.Millisecond)
	if err := client.CloseSession(ctx, "ns-life"); !errors.Is(err, dialect.ErrTurnInProgress) {
		t.Fatalf("CloseSession with active turn err = %v, want ErrTurnInProgress", err)
	}
	close(promptRelease)
	if err := <-turnDone; err != nil {
		t.Fatalf("StartTurn: %v", err)
	}

	if err := client.CloseSession(ctx, "ns-life"); err == nil {
		t.Fatal("expected first CloseSession error")
	}
	// Session mapping must remain intact after failed session/close.
	_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ns-life","update":{"sessionUpdate":"plan","tag":"after-fail"}}}`+"\n")
	waitForPlanSessionID(t, rec, "after-fail", "s-res")

	if err := client.CloseSession(ctx, "ns-life"); err != nil {
		t.Fatalf("second CloseSession: %v", err)
	}
	// Session mapping must be cleared only after session/close succeeds.
	_, _ = io.WriteString(pp.peerW, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ns-life","update":{"sessionUpdate":"plan","tag":"after-ok"}}}`+"\n")
	waitForPlanSessionID(t, rec, "after-ok", "")

	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := client.Initialize(ctx); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("closed Initialize err = %v, want ErrClientClosed", err)
	}
	if _, err := client.StartSession(ctx, dialect.StartSessionRequest{}); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("closed StartSession err = %v, want ErrClientClosed", err)
	}
	if err := client.ResumeSession(ctx, dialect.ResumeSessionRequest{}); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("closed ResumeSession err = %v, want ErrClientClosed", err)
	}
	if err := client.LoadSession(ctx, dialect.ResumeSessionRequest{}); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("closed LoadSession err = %v, want ErrClientClosed", err)
	}
	if err := client.CloseSession(ctx, "ns-life"); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("closed CloseSession err = %v, want ErrClientClosed", err)
	}
	if _, err := client.StartTurn(ctx, dialect.StartTurnRequest{NativeID: "ns-life"}); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("closed StartTurn err = %v, want ErrClientClosed", err)
	}
	if err := client.CancelTurn(ctx, "ns-life", ""); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("closed CancelTurn err = %v, want ErrClientClosed", err)
	}
}

func waitForPlanSessionID(t *testing.T, rec *sinkRecorder, tag, wantSessionID string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, env := range rec.snapshot() {
			if env.Kind == activity.KindPlanUpdated && bytes.Contains(env.Raw, []byte(tag)) {
				if env.SessionID != wantSessionID {
					t.Fatalf("plan %q sessionID = %q, want %q", tag, env.SessionID, wantSessionID)
				}
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for plan notification %q", tag)
}
