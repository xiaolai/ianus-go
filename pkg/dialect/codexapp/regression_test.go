package codexapp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/codexapp"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func TestAbandonedTurnLateCompletionNeverMatchesNextTurn(t *testing.T) {
	t.Run("known_native_id", func(t *testing.T) {
		pp := newPipePair()
		defer pp.closePeer()
		rec := &sinkRecorder{}
		sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		defer func() { _ = sc.Close() }()

		turnBStartSeen := make(chan rpc.ID, 1)
		go func() {
			turnCount := 0
			scan := bufio.NewScanner(pp.peerR)
			for scan.Scan() {
				var msg struct {
					ID     rpc.ID `json:"id"`
					Method string `json:"method"`
				}
				_ = json.Unmarshal(scan.Bytes(), &msg)
				switch msg.Method {
				case "thread/start":
					_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-race"}}}`+"\n", msg.ID.String())
				case "turn/start":
					turnCount++
					if turnCount == 1 {
						_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-A","status":"inProgress"}}}`+"\n", msg.ID.String())
					} else {
						// Delay turn/start response so ptB.nativeTurnID is still empty when nt-A completes.
						turnBStartSeen <- msg.ID
					}
				}
			}
		}()

		nativeID, err := sc.StartSession(context.Background(), dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		ctxA, cancelA := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancelA()
		if _, err := sc.StartTurn(ctxA, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-A", Prompt: "A"}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Turn A err = %v, want DeadlineExceeded", err)
		}

		ctxB, cancelB := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancelB()
		bDone := make(chan dialect.TurnResult, 1)
		go func() {
			res, terr := sc.StartTurn(ctxB, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-B", Prompt: "B"})
			if terr != nil {
				t.Errorf("Turn B err = %v", terr)
			}
			bDone <- res
		}()

		reqBID := <-turnBStartSeen
		// Send delayed completion (and started) for abandoned nt-A while nt-B is still unknown.
		_, _ = io.WriteString(pp.peerW, `{"method":"turn/started","params":{"threadId":"thr-race","turn":{"id":"nt-A","status":"inProgress"}}}`+"\n")
		_, _ = io.WriteString(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-race","turn":{"id":"nt-A","status":"failed","error":{"message":"late-A"}}}}`+"\n")

		select {
		case res := <-bDone:
			t.Fatalf("Turn B completed prematurely from late Turn A: %+v", res)
		case <-time.After(60 * time.Millisecond):
		}

		// Now respond to Turn B's turn/start and complete Turn B cleanly.
		_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-B","status":"inProgress"}}}`+"\n", reqBID.String())
		_, _ = io.WriteString(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-race","turn":{"id":"nt-B","status":"completed"}}}`+"\n")

		res := <-bDone
		if res.Status != "completed" || res.Error != "" {
			t.Fatalf("Turn B result = %+v, want completed without error", res)
		}
		for _, env := range rec.snapshot() {
			if env.TurnID == "t-B" && (env.Kind == activity.KindTurnFailed || env.Kind == activity.KindTurnStarted) {
				t.Fatalf("unexpected Turn A event attributed to t-B: %+v", env)
			}
		}
	})

	t.Run("unknown_native_id_taints_thread", func(t *testing.T) {
		pp := newPipePair()
		defer pp.closePeer()
		sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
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
				if msg.Method == "thread/start" {
					_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-taint"}}}`+"\n", msg.ID.String())
				}
				// Intentionally never respond to Turn A's turn/start.
			}
		}()

		nativeID, err := sc.StartSession(context.Background(), dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		ctxA, cancelA := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancelA()
		if _, err := sc.StartTurn(ctxA, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-A", Prompt: "A"}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Turn A err = %v, want DeadlineExceeded", err)
		}
		if _, err := sc.StartTurn(context.Background(), dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-B", Prompt: "B"}); !errors.Is(err, dialect.ErrTurnInProgress) {
			t.Fatalf("Turn B on tainted thread err = %v, want ErrTurnInProgress", err)
		}
	})

	t.Run("deferred_completion_before_turn_start_response", func(t *testing.T) {
		pp := newPipePair()
		defer pp.closePeer()
		rec := &sinkRecorder{}
		sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{Sink: rec}, dialect.AttachOptions{})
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
				case "thread/start":
					_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-def"}}}`+"\n", msg.ID.String())
				case "turn/start":
					// Emit stale completion and real completion before replying to turn/start.
					_, _ = io.WriteString(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-def","turn":{"id":"nt-old","status":"failed"}}}`+"\n")
					_, _ = io.WriteString(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-def","turn":{"id":"nt-C","status":"completed"}}}`+"\n")
					time.Sleep(25 * time.Millisecond)
					_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-C","status":"inProgress"}}}`+"\n", msg.ID.String())
				}
			}
		}()

		nativeID, err := sc.StartSession(context.Background(), dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
		if err != nil {
			t.Fatalf("StartSession: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-C", Prompt: "C"})
		if err != nil {
			t.Fatalf("StartTurn C: %v", err)
		}
		if res.Status != "completed" {
			t.Fatalf("Turn C status = %q, want completed", res.Status)
		}
		for _, env := range rec.snapshot() {
			if env.Kind == activity.KindTurnFailed {
				t.Fatalf("stale nt-old emitted KindTurnFailed: %+v", env)
			}
		}
	})
}

func TestCancelTurnRejectsStaleMismatchedAndUnstarted(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	var interrupts atomic.Int32
	turnStartID := make(chan rpc.ID, 2)
	started := make(chan struct{}, 2)
	go func() {
		turnCount := 0
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "thread/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-cancel"}}}`+"\n", msg.ID.String())
			case "turn/start":
				turnCount++
				if turnCount == 1 {
					_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-1","status":"inProgress"}}}`+"\n", msg.ID.String())
					started <- struct{}{}
				} else {
					turnStartID <- msg.ID
				}
			case "turn/interrupt":
				interrupts.Add(1)
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{}}`+"\n", msg.ID.String())
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}

	if err := sc.CancelTurn(ctx, nativeID, "t-stale"); !errors.Is(err, dialect.ErrTurnNotFound) {
		t.Fatalf("idle stale CancelTurn err = %v, want ErrTurnNotFound", err)
	}
	if err := sc.CancelTurn(ctx, nativeID, ""); err != nil {
		t.Fatalf("idle empty CancelTurn err = %v", err)
	}

	t1Done := make(chan struct{})
	go func() {
		defer close(t1Done)
		_, _ = sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-1", Prompt: "1"})
	}()
	<-started
	time.Sleep(25 * time.Millisecond)

	if err := sc.CancelTurn(ctx, nativeID, "t-wrong"); !errors.Is(err, dialect.ErrTurnNotFound) {
		t.Fatalf("mismatched CancelTurn err = %v, want ErrTurnNotFound", err)
	}
	if got := interrupts.Load(); got != 1 {
		t.Fatalf("unexpected interrupt sent for mismatched turnID (count=%d, want 1)", got)
	}
	_, _ = io.WriteString(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-cancel","turn":{"id":"nt-1","status":"completed"}}}`+"\n")
	<-t1Done

	if err := sc.CancelTurn(ctx, nativeID, "t-1"); !errors.Is(err, dialect.ErrTurnNotFound) {
		t.Fatalf("post-completion CancelTurn err = %v, want ErrTurnNotFound", err)
	}

	// Start Turn 2 whose nativeTurnID is not yet known; early CancelTurn must
	// queue interruptRequested and dispatch turn/interrupt asynchronously on bind.
	t2Done := make(chan dialect.TurnResult, 1)
	go func() {
		res, _ := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-2", Prompt: "2"})
		t2Done <- res
	}()
	req2ID := <-turnStartID
	if err := sc.CancelTurn(ctx, nativeID, "t-2"); err != nil {
		t.Fatalf("early CancelTurn before nativeTurnID bound err = %v, want nil", err)
	}
	if got := interrupts.Load(); got != 1 {
		t.Fatalf("unexpected interrupt sent before nativeTurnID known (count=%d, want 1)", got)
	}
	_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-2","status":"inProgress"}}}`+"\n", req2ID.String())
	deadline := time.Now().Add(2 * time.Second)
	for interrupts.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := interrupts.Load(); got != 2 {
		t.Fatalf("expected deferred turn/interrupt after bind (count=%d, want 2)", got)
	}
	_, _ = io.WriteString(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-cancel","turn":{"id":"nt-2","status":"interrupted"}}}`+"\n")
	if res := <-t2Done; res.Status != "cancelled" || res.StopReason != "interrupted" {
		t.Fatalf("Turn 2 result = %+v, want status=cancelled stopReason=interrupted", res)
	}
}

func TestPreCanceledStartTurnResumeAndCloseSession(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	var turnStarts, resumes atomic.Int32
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "thread/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-life"}}}`+"\n", msg.ID.String())
			case "thread/resume":
				resumes.Add(1)
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-life"}}}`+"\n", msg.ID.String())
			case "turn/start":
				n := turnStarts.Add(1)
				if n >= 2 {
					_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-after-close","status":"inProgress"}}}`+"\n", msg.ID.String())
					_, _ = io.WriteString(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-life","turn":{"id":"nt-after-close","status":"completed"}}}`+"\n")
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-life", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	if _, err := sc.StartTurn(preCtx, dialect.StartTurnRequest{SessionID: "s-life", NativeID: nativeID, TurnID: "t-pre", Prompt: "skip"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled StartTurn err = %v, want Canceled", err)
	}
	if turnStarts.Load() != 0 {
		t.Fatalf("pre-canceled StartTurn sent %d turn/start RPCs, want 0", turnStarts.Load())
	}

	// ResumeSession reattaches cleanly.
	if err := sc.ResumeSession(ctx, dialect.ResumeSessionRequest{SessionID: "s-life-2", NativeID: nativeID, CWD: "/tmp"}); err != nil {
		t.Fatalf("ResumeSession: %v", err)
	}
	if resumes.Load() != 1 {
		t.Fatalf("ResumeSession sent %d RPCs, want 1", resumes.Load())
	}

	// First live turn times out before turn/start responds -> taints thread.
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer shortCancel()
	if _, err := sc.StartTurn(shortCtx, dialect.StartTurnRequest{SessionID: "s-life-2", NativeID: nativeID, TurnID: "t-taint", Prompt: "hang"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("hanging turn err = %v, want DeadlineExceeded", err)
	}
	if _, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-life-2", NativeID: nativeID, TurnID: "t-blocked", Prompt: "blocked"}); !errors.Is(err, dialect.ErrTurnInProgress) {
		t.Fatalf("tainted thread err = %v, want ErrTurnInProgress", err)
	}

	// CloseSession preserves unresolved taintedThreads until connection replacement
	// so delayed turn/started frames from the timed-out turn cannot cross-bind.
	if err := sc.CloseSession(ctx, nativeID); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if _, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-life-3", NativeID: nativeID, TurnID: "t-still-blocked", Prompt: "after close"}); !errors.Is(err, dialect.ErrTurnInProgress) {
		t.Fatalf("StartTurn after CloseSession on tainted thread err = %v, want ErrTurnInProgress", err)
	}
}

func TestTurnIDMismatchDropsLateEventsAndApprovalsAndCancelsApprovalCtx(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	var firstOut atomic.Int32
	appStarted := make(chan struct{}, 1)
	appCanceled := make(chan struct{}, 1)
	var rejectedCode atomic.Int32

	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink: rec,
		OnFirstOutput: func(turnID string) {
			if turnID == "t-B" {
				firstOut.Add(1)
			}
		},
		Approvals: dialect.ApprovalHandlerFunc(func(ctx context.Context, req dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
			if req.NativeRequestID == "rev-block" {
				appStarted <- struct{}{}
				<-ctx.Done()
				appCanceled <- struct{}{}
				return dialect.ApprovalDecision{}, ctx.Err()
			}
			t.Errorf("unexpected approval callback for mismatched request %+v", req)
			return dialect.ApprovalDecision{Kind: dialect.ApprovalAllowOnce}, nil
		}),
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	readyB := make(chan struct{}, 1)
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID        `json:"id"`
				Method string        `json:"method"`
				Error  *rpc.RPCError `json:"error"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "thread/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-mm"}}}`+"\n", msg.ID.String())
			case "turn/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-B","status":"inProgress"}}}`+"\n", msg.ID.String())
				readyB <- struct{}{}
			case "":
				if msg.ID == rpc.StringID("rev-stale") && msg.Error != nil {
					rejectedCode.Store(int32(msg.Error.Code)) //nolint:gosec // test assertion on small RPC error code
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-mm", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	bDone := make(chan dialect.TurnResult, 1)
	go func() {
		res, terr := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-mm", NativeID: nativeID, TurnID: "t-B", Prompt: "go"})
		if terr != nil {
			t.Errorf("StartTurn B: %v", terr)
		}
		bDone <- res
	}()
	<-readyB

	// Mismatched turnId notifications must be dropped without attribution or first output.
	for _, stale := range []string{
		`{"method":"turn/started","params":{"threadId":"thr-mm","turn":{"id":"nt-A","status":"inProgress"}}}`,
		`{"method":"item/started","params":{"threadId":"thr-mm","turnId":"nt-A","item":{"id":"i0","type":"commandExecution"}}}`,
		`{"method":"item/agentMessage/delta","params":{"threadId":"thr-mm","turnId":"nt-A","itemId":"m0","delta":"stale"}}`,
		`{"method":"item/reasoning/textDelta","params":{"threadId":"thr-mm","turnId":"nt-A","itemId":"r0","delta":"stale"}}`,
		`{"method":"item/commandExecution/outputDelta","params":{"threadId":"thr-mm","turnId":"nt-A","itemId":"i0","delta":"stale"}}`,
		`{"method":"item/plan/delta","params":{"threadId":"thr-mm","turnId":"nt-A","itemId":"p0","delta":"stale"}}`,
		`{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-mm","turnId":"nt-A","tokenUsage":{"total":999}}}`,
		`{"method":"error","params":{"threadId":"thr-mm","turnId":"nt-A","message":"stale"}}`,
		`{"id":"rev-stale","method":"item/commandExecution/requestApproval","params":{"threadId":"thr-mm","turnId":"nt-A","command":"rm"}}`,
	} {
		_, _ = io.WriteString(pp.peerW, stale+"\n")
	}
	time.Sleep(40 * time.Millisecond)
	if firstOut.Load() != 0 {
		t.Fatalf("stale turn notifications triggered OnFirstOutput %d times", firstOut.Load())
	}
	if rejectedCode.Load() != rpc.CodeRequestCancelled {
		t.Fatalf("mismatched approval error code = %d, want %d", rejectedCode.Load(), rpc.CodeRequestCancelled)
	}

	// Start blocking approval for nt-B, then complete nt-B -> approvalCtx must cancel.
	_, _ = io.WriteString(pp.peerW, `{"id":"rev-block","method":"item/commandExecution/requestApproval","params":{"threadId":"thr-mm","turnId":"nt-B","command":"ls"}}`+"\n")
	<-appStarted
	_, _ = io.WriteString(pp.peerW, `{"method":"item/agentMessage/delta","params":{"threadId":"thr-mm","turnId":"nt-B","itemId":"m1","delta":"real"}}`+"\n")
	_, _ = io.WriteString(pp.peerW, `{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-mm","turnId":"nt-B","tokenUsage":{"total":42}}}`+"\n")
	_, _ = io.WriteString(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-mm","turn":{"id":"nt-B","status":"completed"}}}`+"\n")

	select {
	case <-appCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected per-turn approvalCtx to cancel on turn completion")
	}
	res := <-bDone
	if res.Summary != "real" || res.StopReason != "completed" || string(res.Usage) != `{"total":42}` {
		t.Fatalf("unexpected TurnResult: %+v", res)
	}
	if firstOut.Load() != 1 {
		t.Fatalf("OnFirstOutput count = %d, want 1", firstOut.Load())
	}
}

func TestItemClassificationAndSummaryBound(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	rec := &sinkRecorder{}
	var firstOut atomic.Int32

	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{
		Sink:          rec,
		OnFirstOutput: func(_ string) { firstOut.Add(1) },
	}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	big := strings.Repeat("é", 40000) // 80000 bytes UTF-8 > 64 KiB
	nonOutDone := make(chan struct{})
	sendRest := make(chan struct{})
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "thread/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-cls"}}}`+"\n", msg.ID.String())
			case "turn/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-cls","status":"inProgress"}}}`+"\n", msg.ID.String())
				for _, line := range []string{
					`{"method":"item/started","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"u1","type":"userMessage"}}}`,
					`{"method":"item/started","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"h1","type":"hookPrompt"}}}`,
					`{"method":"item/started","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"c1","type":"contextCompaction"}}}`,
					`{"method":"item/started","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"r1","type":"enteredReviewMode"}}}`,
					`{"method":"item/completed","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"r2","type":"exitedReviewMode"}}}`,
					`{"method":"item/started","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"p1","type":"plan"}}}`,
				} {
					_, _ = io.WriteString(pp.peerW, line+"\n")
				}
				close(nonOutDone)
				<-sendRest
				for _, line := range []string{
					`{"method":"item/started","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"m1","type":"agentMessage","text":"hi"}}}`,
					`{"method":"item/started","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"t1","type":"webSearch"}}}`,
					`{"method":"item/completed","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"t1","type":"webSearch"}}}`,
					`{"method":"item/started","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"sa1","type":"collabAgentToolCall"}}}`,
					`{"method":"item/completed","params":{"threadId":"thr-cls","turnId":"nt-cls","item":{"id":"sa1","type":"collabAgentToolCall"}}}`,
					fmt.Sprintf(`{"method":"item/agentMessage/delta","params":{"threadId":"thr-cls","turnId":"nt-cls","itemId":"m1","delta":%q}}`, big),
					`{"method":"turn/completed","params":{"threadId":"thr-cls","turn":{"id":"nt-cls","status":"completed"}}}`,
				} {
					_, _ = io.WriteString(pp.peerW, line+"\n")
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-cls", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	resCh := make(chan dialect.TurnResult, 1)
	errCh := make(chan error, 1)
	go func() {
		r, e := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-cls", NativeID: nativeID, TurnID: "t-cls", Prompt: "go"})
		resCh <- r
		errCh <- e
	}()
	<-nonOutDone
	time.Sleep(30 * time.Millisecond)
	if firstOut.Load() != 0 {
		t.Fatalf("non-output items triggered OnFirstOutput %d times, want 0", firstOut.Load())
	}
	close(sendRest)
	res := <-resCh
	if err := <-errCh; err != nil {
		t.Fatalf("StartTurn: %v", err)
	}
	if len(res.Summary) != 64*1024 || !utf8.ValidString(res.Summary) {
		t.Fatalf("summary len=%d validUTF8=%v, want 65536 valid UTF-8", len(res.Summary), utf8.ValidString(res.Summary))
	}
	if firstOut.Load() != 1 {
		t.Fatalf("OnFirstOutput = %d, want 1", firstOut.Load())
	}
	var toolStarts, toolDone, subStarts, subDone, plans int
	for _, env := range rec.snapshot() {
		switch env.Kind { //nolint:exhaustive // only item classification kinds are counted
		case activity.KindToolStarted:
			toolStarts++
		case activity.KindToolCompleted:
			toolDone++
		case activity.KindSubagentStarted:
			subStarts++
		case activity.KindSubagentDone:
			subDone++
		case activity.KindPlanUpdated:
			plans++
		default:
		}
	}
	if toolStarts != 1 || toolDone != 1 || subStarts != 1 || subDone != 1 || plans != 1 {
		t.Fatalf("unexpected item counts: tool=%d/%d sub=%d/%d plan=%d", toolStarts, toolDone, subStarts, subDone, plans)
	}
}

func TestConnectionClosedMapsToErrClientClosedAndLostTurn(t *testing.T) {
	pp := newPipePair()
	sc, err := codexapp.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	turnReady := make(chan struct{}, 1)
	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(scan.Bytes(), &msg)
			switch msg.Method {
			case "thread/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"thread":{"id":"thr-lost"}}}`+"\n", msg.ID.String())
			case "turn/start":
				_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-lost","status":"inProgress"}}}`+"\n", msg.ID.String())
				turnReady <- struct{}{}
				return
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-lost", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	resCh := make(chan dialect.TurnResult, 1)
	errCh := make(chan error, 1)
	go func() {
		res, terr := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-lost", NativeID: nativeID, TurnID: "t-lost", Prompt: "drop"})
		resCh <- res
		errCh <- terr
	}()
	<-turnReady
	pp.closePeer()

	res := <-resCh
	terr := <-errCh
	if res.Status != "lost" || !errors.Is(terr, dialect.ErrClientClosed) {
		t.Fatalf("StartTurn on drop = (%+v, %v), want Status=lost & ErrClientClosed", res, terr)
	}
	if err := sc.(*codexapp.Client).Call(ctx, "thread/list", struct{}{}, nil); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("Call after close = %v, want ErrClientClosed", err)
	}
}
