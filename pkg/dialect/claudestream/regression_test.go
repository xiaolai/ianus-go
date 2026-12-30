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
