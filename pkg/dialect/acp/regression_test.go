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
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func TestCancelTurnRejectsStaleAndMismatchedTurnID(t *testing.T) {
	pp := newPipePair()
	defer pp.closePeer()
	sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()

	var cancels atomic.Int32
	cancelSeen := make(chan struct{}, 4)
	promptReady := make(chan rpc.ID, 1)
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
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ns-cancel"}}`+"\n", msg.ID.String())
			case "session/prompt":
				promptReady <- msg.ID
			case "session/cancel":
				cancels.Add(1)
				cancelSeen <- struct{}{}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}

	// Idle stream: non-empty turnID rejected, empty turnID still dispatches session/cancel.
	if err := sc.CancelTurn(ctx, nativeID, "t-stale"); !errors.Is(err, dialect.ErrTurnNotFound) {
		t.Fatalf("idle stale CancelTurn err = %v, want ErrTurnNotFound", err)
	}
	if err := sc.CancelTurn(ctx, nativeID, ""); err != nil {
		t.Fatalf("idle empty CancelTurn err = %v", err)
	}
	select {
	case <-cancelSeen:
	case <-ctx.Done():
		t.Fatal("timed out waiting for idle empty session/cancel")
	}
	if got := cancels.Load(); got != 1 {
		t.Fatalf("cancels after idle checks = %d, want 1", got)
	}

	turnDone := make(chan dialect.TurnResult, 1)
	go func() {
		res, terr := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", NativeID: nativeID, TurnID: "t-B", Prompt: "run"})
		if terr != nil {
			t.Errorf("StartTurn: %v", terr)
		}
		turnDone <- res
	}()
	reqID := <-promptReady

	if err := sc.CancelTurn(ctx, nativeID, "t-A"); !errors.Is(err, dialect.ErrTurnNotFound) {
		t.Fatalf("mismatched CancelTurn err = %v, want ErrTurnNotFound", err)
	}
	time.Sleep(25 * time.Millisecond)
	if got := cancels.Load(); got != 1 {
		t.Fatalf("mismatched CancelTurn dispatched session/cancel (count=%d, want 1)", got)
	}

	if err := sc.CancelTurn(ctx, nativeID, "t-B"); err != nil {
		t.Fatalf("matching CancelTurn err = %v", err)
	}
	select {
	case <-cancelSeen:
	case <-ctx.Done():
		t.Fatal("timed out waiting for matching session/cancel")
	}
	_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}`+"\n", reqID.String())
	res := <-turnDone
	if res.Status != "cancelled" {
		t.Fatalf("Turn B status = %q, want cancelled", res.Status)
	}
	if got := cancels.Load(); got != 2 {
		t.Fatalf("cancels after matching cancel = %d, want 2", got)
	}

	if err := sc.CancelTurn(ctx, nativeID, "t-B"); !errors.Is(err, dialect.ErrTurnNotFound) {
		t.Fatalf("post-completion CancelTurn err = %v, want ErrTurnNotFound", err)
	}
}
