package codexapp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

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

	// Start Turn 2 whose nativeTurnID is not yet known.
	t2Done := make(chan struct{})
	go func() {
		defer close(t2Done)
		_, _ = sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-2", Prompt: "2"})
	}()
	req2ID := <-turnStartID
	if err := sc.CancelTurn(ctx, nativeID, "t-2"); !errors.Is(err, dialect.ErrTurnNotFound) {
		t.Fatalf("unstarted nativeTurnID CancelTurn err = %v, want ErrTurnNotFound", err)
	}
	if got := interrupts.Load(); got != 1 {
		t.Fatalf("unexpected interrupt sent before nativeTurnID known (count=%d, want 1)", got)
	}
	_, _ = fmt.Fprintf(pp.peerW, `{"id":%s,"result":{"turn":{"id":"nt-2","status":"inProgress"}}}`+"\n", req2ID.String())
	_, _ = io.WriteString(pp.peerW, `{"method":"turn/completed","params":{"threadId":"thr-cancel","turn":{"id":"nt-2","status":"completed"}}}`+"\n")
	<-t2Done
}
