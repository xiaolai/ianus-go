package claudestream_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/claudestream"
)

func TestAbandonedTurnBlocksReplacementUntilResultDrains(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	var firstOut atomic.Int32

	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		OnFirstOutput: func(_ string) { firstOut.Add(1) },
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	prompts := make(chan string, 4)
	go func() {
		defer close(prompts)
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var env struct {
				Type    string `json:"type"`
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			}
			_ = json.Unmarshal(scan.Bytes(), &env)
			if env.Type == "user" {
				if env.Message.Content == "prompt-C" {
					_, _ = io.WriteString(pp.peerW, `{"type":"result","subtype":"success","is_error":false,"result":"from-C","stop_reason":"end_turn"}`+"\n")
				}
				prompts <- env.Message.Content
			}
		}
	}()

	ctxA, cancelA := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelA()
	_, err = sc.StartTurn(ctxA, dialect.StartTurnRequest{SessionID: "s-1", TurnID: "t-A", Prompt: "prompt-A"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Turn A err = %v, want DeadlineExceeded", err)
	}
	<-prompts

	// Turn B must be rejected while Turn A's result has not yet drained on the wire.
	_, err = sc.StartTurn(context.Background(), dialect.StartTurnRequest{SessionID: "s-1", TurnID: "t-B", Prompt: "prompt-B"})
	if !errors.Is(err, dialect.ErrTurnInProgress) {
		t.Fatalf("Turn B err = %v, want ErrTurnInProgress", err)
	}

	// Late assistant output and result from Turn A drain the slot without firing OnFirstOutput.
	_, _ = io.WriteString(pp.peerW, `{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"late-A"}]}}`+"\n")
	_, _ = io.WriteString(pp.peerW, `{"type":"result","subtype":"success","is_error":false,"result":"from-A","stop_reason":"end_turn"}`+"\n")

	// Wait until the drain completes so Turn C can be admitted cleanly.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var res dialect.TurnResult
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		res, err = sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", TurnID: "t-C", Prompt: "prompt-C"})
		if errors.Is(err, dialect.ErrTurnInProgress) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		break
	}
	if err != nil {
		t.Fatalf("Turn C after drain failed: %v", err)
	}
	if res.Status != "completed" || res.Summary != "from-C" {
		t.Fatalf("Turn C result = %+v, want summary=from-C", res)
	}
	if firstOut.Load() != 0 {
		t.Fatalf("OnFirstOutput fired %d times for abandoned turn A, want 0", firstOut.Load())
	}
}

func TestCancelTurnRejectsStaleAndMismatchedTurnID(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	var interrupts atomic.Int32
	turnBStarted := make(chan struct{}, 1)
	proceedB := make(chan struct{}, 1)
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
				turnBStarted <- struct{}{}
				<-proceedB
				_, _ = io.WriteString(pp.peerW, `{"type":"result","subtype":"error_during_execution","is_error":true,"stop_reason":"stop_sequence"}`+"\n")
			case env.Type == "control_request" && env.Request.Subtype == "interrupt":
				interrupts.Add(1)
				_, _ = fmt.Fprintf(pp.peerW, `{"type":"control_response","response":{"subtype":"success","request_id":%q,"response":{}}}`+"\n", env.RequestID)
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// Idle stream: non-empty stale turnID must be rejected without sending interrupt.
	if err := sc.CancelTurn(ctx, "s-1", "t-stale"); !errors.Is(err, dialect.ErrTurnNotFound) {
		t.Fatalf("idle CancelTurn stale err = %v, want ErrTurnNotFound", err)
	}
	// Empty turnID remains permitted on idle stream.
	if err := sc.CancelTurn(ctx, "s-1", ""); err != nil {
		t.Fatalf("idle CancelTurn empty err = %v", err)
	}
	if got := interrupts.Load(); got != 1 {
		t.Fatalf("interrupt count after idle checks = %d, want 1", got)
	}

	// Start Turn B and send delayed CancelTurn for Turn A.
	resCh := make(chan dialect.TurnResult, 1)
	go func() {
		r, terr := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", TurnID: "t-B", Prompt: "run B"})
		if terr != nil {
			t.Errorf("StartTurn B: %v", terr)
		}
		resCh <- r
	}()
	<-turnBStarted

	if err := sc.CancelTurn(ctx, "s-1", "t-A"); !errors.Is(err, dialect.ErrTurnNotFound) {
		t.Fatalf("CancelTurn mismatched turn err = %v, want ErrTurnNotFound", err)
	}
	if got := interrupts.Load(); got != 1 {
		t.Fatalf("mismatched CancelTurn dispatched interrupt (count=%d, want 1)", got)
	}

	proceedB <- struct{}{}
	res := <-resCh
	if res.Status != "failed" {
		t.Fatalf("Turn B status = %q, want failed (mismatched cancel must not mark interruptRequested)", res.Status)
	}

	// After Turn B ends, cancelling t-B must be rejected.
	if err := sc.CancelTurn(ctx, "s-1", "t-B"); !errors.Is(err, dialect.ErrTurnNotFound) {
		t.Fatalf("post-completion CancelTurn(t-B) err = %v, want ErrTurnNotFound", err)
	}
}

func TestOnFirstOutputSyncCancelTurnDoesNotDeadlock(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()

	var (
		sc        dialect.SessionClient
		mu        sync.Mutex
		cancelErr error
		firstCnt  atomic.Int32
	)
	cancelDone := make(chan struct{})

	var err error
	sc, err = claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		OnFirstOutput: func(turnID string) {
			firstCnt.Add(1)
			// Non-expiring context: would deadlock permanently if called on readLoop.
			cerr := sc.CancelTurn(context.Background(), "s-1", turnID)
			mu.Lock()
			cancelErr = cerr
			mu.Unlock()
			close(cancelDone)
		},
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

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
				// Two content blocks in one message must still fire OnFirstOutput once.
				_, _ = io.WriteString(pp.peerW, `{"type":"assistant","message":{"role":"assistant","content":[{"type":"thinking","thinking":"h"},{"type":"text","text":"hi"}]}}`+"\n")
			case env.Type == "control_request" && env.Request.Subtype == "interrupt":
				_, _ = fmt.Fprintf(pp.peerW, `{"type":"control_response","response":{"subtype":"success","request_id":%q,"response":{}}}`+"\n", env.RequestID)
				_, _ = io.WriteString(pp.peerW, `{"type":"result","subtype":"error_during_execution","is_error":true,"stop_reason":"stop_sequence"}`+"\n")
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", TurnID: "t-fo", Prompt: "go"})
	if err != nil {
		t.Fatalf("StartTurn: %v", err)
	}
	select {
	case <-cancelDone:
	case <-ctx.Done():
		t.Fatal("OnFirstOutput CancelTurn did not finish")
	}
	mu.Lock()
	gotCancelErr := cancelErr
	mu.Unlock()
	if gotCancelErr != nil {
		t.Fatalf("CancelTurn inside OnFirstOutput failed: %v", gotCancelErr)
	}
	if res.Status != "cancelled" {
		t.Fatalf("Status = %q, want cancelled", res.Status)
	}
	if firstCnt.Load() != 1 {
		t.Fatalf("OnFirstOutput count = %d, want 1", firstCnt.Load())
	}
}

func TestPreCanceledStartTurnAndSessionGuards(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	var wroteUser atomic.Int32
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			if scan.Text() != "" {
				wroteUser.Add(1)
			}
		}
	}()

	ctx := context.Background()
	id1, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1"})
	if err != nil || id1 != "s-1" {
		t.Fatalf("StartSession s-1 = (%q, %v)", id1, err)
	}
	// Idempotent restart with same ID succeeds.
	if _, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1"}); err != nil {
		t.Fatalf("idempotent StartSession s-1 err = %v", err)
	}
	// Second distinct session rejected until CloseSession.
	if _, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-2"}); !errors.Is(err, dialect.ErrTurnInProgress) {
		t.Fatalf("distinct StartSession s-2 err = %v, want ErrTurnInProgress", err)
	}
	if err := sc.CloseSession(ctx, "s-1"); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if id2, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-2"}); err != nil || id2 != "s-2" {
		t.Fatalf("StartSession s-2 after CloseSession = (%q, %v)", id2, err)
	}

	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	if _, err := sc.StartTurn(preCtx, dialect.StartTurnRequest{SessionID: "s-2", TurnID: "t-pre", Prompt: "no"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled StartTurn err = %v, want Canceled", err)
	}
	time.Sleep(20 * time.Millisecond)
	if wroteUser.Load() != 0 {
		t.Fatalf("pre-canceled StartTurn wrote %d frames, want 0", wroteUser.Load())
	}
}

func TestEOFAfterResultDeliversFirstOutputAndSkipsUncompleted(t *testing.T) {
	t.Run("completed_before_eof", func(t *testing.T) {
		pp := newPipePair()
		var firstOut atomic.Int32
		sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{
			OnFirstOutput: func(turnID string) {
				if turnID == "t-eof" {
					firstOut.Add(1)
				}
			},
		}, dialect.AttachOptions{})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		defer func() { _ = sc.Close() }()

		go func() {
			scan := bufio.NewScanner(pp.peerR)
			for scan.Scan() {
				if json.Valid(scan.Bytes()) {
					_, _ = io.WriteString(pp.peerW,
						`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"hi"}]}}`+"\n"+
							`{"type":"result","subtype":"success","is_error":false,"result":"hi","stop_reason":"end_turn"}`+"\n")
					pp.closePeer()
					return
				}
			}
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-eof", TurnID: "t-eof", Prompt: "go"})
		if err != nil || res.Status != "completed" {
			t.Fatalf("StartTurn = (%+v, %v), want completed", res, err)
		}
		if firstOut.Load() != 1 {
			t.Fatalf("OnFirstOutput fired %d times on EOF after result, want 1", firstOut.Load())
		}
	})

	t.Run("uncompleted_eof_returns_err_client_closed_and_skips_queued_first_output", func(t *testing.T) {
		pp := newPipePair()
		t1Entered := make(chan struct{})
		releaseT1 := make(chan struct{})
		var t1Count, t2Count atomic.Int32
		sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{
			OnFirstOutput: func(turnID string) {
				switch turnID {
				case "t-1":
					t1Count.Add(1)
					close(t1Entered)
					<-releaseT1
				case "t-2":
					t2Count.Add(1)
				}
			},
		}, dialect.AttachOptions{})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		defer func() { _ = sc.Close() }()

		t2Written := make(chan struct{})
		go func() {
			n := 0
			scan := bufio.NewScanner(pp.peerR)
			for scan.Scan() {
				n++
				if n == 1 {
					_, _ = io.WriteString(pp.peerW,
						`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"one"}]}}`+"\n"+
							`{"type":"result","subtype":"success","is_error":false,"result":"one","stop_reason":"end_turn"}`+"\n")
					continue
				}
				// Wait until t-1 holds firstOutputWorker, queue t-2, then close peer (EOF) before any result.
				_, _ = io.WriteString(pp.peerW, `{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"partial"}]}}`+"\n")
				time.Sleep(20 * time.Millisecond)
				pp.closePeer()
				close(t2Written)
				return
			}
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		t1Done := make(chan error, 1)
		go func() {
			_, terr := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-lost", TurnID: "t-1", Prompt: "first"})
			t1Done <- terr
		}()
		<-t1Entered
		// Wait briefly for t-1's result frame to clear activeTurn so t-2 is admitted.
		var res dialect.TurnResult
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			res, err = sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-lost", TurnID: "t-2", Prompt: "drop"})
			if errors.Is(err, dialect.ErrTurnInProgress) {
				time.Sleep(5 * time.Millisecond)
				continue
			}
			break
		}
		<-t2Written
		close(releaseT1)
		if t1Err := <-t1Done; t1Err != nil {
			t.Fatalf("t-1 err = %v", t1Err)
		}
		if res.Status != "lost" || !errors.Is(err, dialect.ErrClientClosed) {
			t.Fatalf("StartTurn on EOF = (%+v, %v), want Status=lost & ErrClientClosed", res, err)
		}
		if t1Count.Load() != 1 || t2Count.Load() != 0 {
			t.Fatalf("OnFirstOutput counts t1=%d t2=%d, want t1=1 t2=0", t1Count.Load(), t2Count.Load())
		}
	})
}

func TestUsageUpdatedAuthErrorAndNoRawAmplification(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	var authCB atomic.Bool

	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink: rec,
		OnAuthError: func(p dialect.Provider, err error) {
			var ae *dialect.AuthError
			if p == dialect.ProviderClaude && errors.As(err, &ae) && ae.Code == 401 {
				authCB.Store(true)
			}
		},
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var env struct {
				Type string `json:"type"`
			}
			_ = json.Unmarshal(scan.Bytes(), &env)
			if env.Type == "user" {
				_, _ = io.WriteString(pp.peerW, `{"type":"system","subtype":"init","session_id":"ns-1"}`+"\n")
				_, _ = io.WriteString(pp.peerW, `{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"nope"}],"usage":{"input_tokens":7}}}`+"\n")
				_, _ = io.WriteString(pp.peerW, `{"type":"result","subtype":"error_during_execution","is_error":true,"result":"Unauthorized","api_error_status":401,"usage":{"input_tokens":7,"output_tokens":0}}`+"\n")
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-auth", TurnID: "t-auth", Prompt: "go"})
	if !errors.Is(err, dialect.ErrAuthRequired) || res.Status != "failed" || !authCB.Load() {
		t.Fatalf("401 result = (%+v, %v, authCB=%v), want Status=failed & ErrAuthRequired & cb=true", res, err, authCB.Load())
	}

	var usageEvents, l2WithRaw int
	for _, env := range rec.snapshot() {
		if env.Kind == activity.KindUsageUpdated {
			usageEvents++
		}
		if env.Level == activity.LevelL2 && len(env.Raw) > 0 {
			l2WithRaw++
		} else if (env.Level == activity.LevelL0 || env.Level == activity.LevelL1) && env.Kind != activity.KindDiagnosticStderr && len(env.Raw) > 0 {
			t.Fatalf("L0/L1 event duplicated Raw bytes: level=%d kind=%s raw=%s", env.Level, env.Kind, env.Raw)
		}
	}
	if usageEvents != 2 {
		t.Fatalf("usage.updated count = %d, want 2 (assistant + result)", usageEvents)
	}
	if l2WithRaw == 0 {
		t.Fatal("expected L2 raw frames to retain Raw verbatim")
	}
}

func TestApprovalContextCanceledAndInactiveTurnDenied(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	appStarted := make(chan struct{}, 1)
	appCanceled := make(chan struct{}, 1)
	denies := make(chan string, 2)

	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Approvals: dialect.ApprovalHandlerFunc(func(ctx context.Context, req dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
			if req.NativeRequestID == "req-active" {
				appStarted <- struct{}{}
				<-ctx.Done()
				appCanceled <- struct{}{}
				return dialect.ApprovalDecision{}, ctx.Err()
			}
			t.Errorf("handler invoked for inactive turn: %+v", req)
			return dialect.ApprovalDecision{Kind: dialect.ApprovalAllowOnce}, nil
		}),
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	userSeen := make(chan struct{}, 1)
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			line := scan.Text()
			if json.Valid([]byte(line)) {
				var env struct {
					Type string `json:"type"`
				}
				_ = json.Unmarshal([]byte(line), &env)
				switch env.Type {
				case "user":
					userSeen <- struct{}{}
				case "control_response":
					denies <- line
				}
			}
		}
	}()

	// No active turn -> can_use_tool fails closed without calling handler.
	_, _ = io.WriteString(pp.peerW, `{"type":"control_request","request_id":"req-idle","request":{"subtype":"can_use_tool","tool_name":"Write","input":{}}}`+"\n")
	if d := <-denies; !json.Valid([]byte(d)) || !containsDeny(d) {
		t.Fatalf("idle approval expected deny, got %s", d)
	}

	turnCtx, turnCancel := context.WithCancel(context.Background())
	turnDone := make(chan error, 1)
	go func() {
		_, terr := sc.StartTurn(turnCtx, dialect.StartTurnRequest{SessionID: "s-app", TurnID: "t-app", Prompt: "go"})
		turnDone <- terr
	}()
	<-userSeen
	_, _ = io.WriteString(pp.peerW, `{"type":"control_request","request_id":"req-active","request":{"subtype":"can_use_tool","tool_name":"Bash","input":{}}}`+"\n")
	<-appStarted
	turnCancel()
	if err := <-turnDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("StartTurn err = %v, want Canceled", err)
	}
	select {
	case <-appCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected per-turn approvalCtx canceled on turn abandonment")
	}
	if d := <-denies; !containsDeny(d) {
		t.Fatalf("abandoned approval expected deny, got %s", d)
	}
}

func containsDeny(line string) bool {
	var env struct {
		Response struct {
			Response struct {
				Behavior string `json:"behavior"`
			} `json:"response"`
		} `json:"response"`
	}
	return json.Unmarshal([]byte(line), &env) == nil && env.Response.Response.Behavior == "deny"
}
