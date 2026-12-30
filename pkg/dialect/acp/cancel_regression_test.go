package acp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/acp"
)

type gatingWriter struct {
	w       io.WriteCloser
	gateCh  chan struct{}
	hitCh   chan struct{}
	hitOnce sync.Once
	mu      sync.Mutex
	methods []string
}

func (g *gatingWriter) Write(p []byte) (int, error) {
	var msg struct {
		Method string `json:"method"`
	}
	if json.Unmarshal(bytes.TrimSpace(p), &msg) == nil && msg.Method != "" {
		if msg.Method == "session/prompt" {
			g.hitOnce.Do(func() { close(g.hitCh) })
			<-g.gateCh
		}
		g.mu.Lock()
		g.methods = append(g.methods, msg.Method)
		g.mu.Unlock()
	}
	return g.w.Write(p)
}

func (g *gatingWriter) Close() error { return g.w.Close() }

func (g *gatingWriter) recorded() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	cp := make([]string, len(g.methods))
	copy(cp, g.methods)
	return cp
}

func TestCancelTurnWaitsForPromptSentBeforeSendingCancel(t *testing.T) {
	pp := newPipePair()
	gw := &gatingWriter{
		w:      pp.client.WriteCloser,
		gateCh: make(chan struct{}),
		hitCh:  make(chan struct{}),
	}
	pp.client.WriteCloser = gw

	sc, err := acp.NewAgy().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()
	defer pp.closePeer()

	go func() {
		var promptID string
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if json.Unmarshal(scan.Bytes(), &msg) != nil {
				continue
			}
			switch msg.Method {
			case "session/new":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"ns-order"}}`+"\n", msg.ID)
			case "session/cancel":
				_, _ = fmt.Fprintf(pp.peerW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}`+"\n", promptID)
			case "session/prompt":
				promptID = string(msg.ID)
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nativeID, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-order", CWD: "/tmp"})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}

	turnDone := make(chan dialect.TurnResult, 1)
	turnErr := make(chan error, 1)
	go func() {
		res, terr := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-order", NativeID: nativeID, TurnID: "t-order", Prompt: "wait"})
		turnDone <- res
		turnErr <- terr
	}()

	// Wait until StartTurn enters Write for session/prompt, but hold it gated.
	select {
	case <-gw.hitCh:
	case <-time.After(2 * time.Second):
		t.Fatal("StartTurn never reached Write for session/prompt")
	}

	// CancelTurn with a short context must time out instead of overtaking session/prompt.
	shortCtx, shortCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer shortCancel()
	if err := sc.CancelTurn(shortCtx, nativeID, "t-order"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("gated CancelTurn err = %v, want DeadlineExceeded", err)
	}

	cancelDone := make(chan error, 1)
	go func() {
		cancelDone <- sc.CancelTurn(ctx, nativeID, "t-order")
	}()
	time.Sleep(30 * time.Millisecond)
	close(gw.gateCh)

	if err := <-cancelDone; err != nil {
		t.Fatalf("CancelTurn after release err = %v", err)
	}
	res := <-turnDone
	if terr := <-turnErr; terr != nil || res.Status != "cancelled" {
		t.Fatalf("StartTurn = (%+v, %v), want cancelled", res, terr)
	}

	methods := gw.recorded()
	promptIdx, cancelIdx := -1, -1
	for i, m := range methods {
		if m == "session/prompt" && promptIdx == -1 {
			promptIdx = i
		}
		if m == "session/cancel" && cancelIdx == -1 {
			cancelIdx = i
		}
	}
	if promptIdx < 0 || cancelIdx < 0 || cancelIdx <= promptIdx {
		t.Fatalf("invalid wire order: %v (promptIdx=%d cancelIdx=%d)", methods, promptIdx, cancelIdx)
	}
}
