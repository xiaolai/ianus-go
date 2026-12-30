package claudestream_test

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
	"github.com/xiaolai/ianus-go/pkg/dialect/claudestream"
)

type gatedFrameWriter struct {
	w       io.WriteCloser
	gateCh  chan struct{}
	hitCh   chan struct{}
	hitOnce sync.Once
	mu      sync.Mutex
	types   []string
}

func (g *gatedFrameWriter) Write(p []byte) (int, error) {
	var msg struct {
		Type    string `json:"type"`
		Request struct {
			Subtype string `json:"subtype"`
		} `json:"request"`
	}
	if json.Unmarshal(bytes.TrimSpace(p), &msg) == nil && msg.Type != "" {
		label := msg.Type
		if msg.Request.Subtype != "" {
			label += ":" + msg.Request.Subtype
		}
		if msg.Type == "user" {
			g.hitOnce.Do(func() { close(g.hitCh) })
			<-g.gateCh
		}
		g.mu.Lock()
		g.types = append(g.types, label)
		g.mu.Unlock()
	}
	return g.w.Write(p)
}

func (g *gatedFrameWriter) Close() error { return g.w.Close() }

func (g *gatedFrameWriter) recorded() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	cp := make([]string, len(g.types))
	copy(cp, g.types)
	return cp
}

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) {
	if len(p) > 2 {
		return 2, nil
	}
	return 0, io.ErrShortWrite
}
func (shortWriter) Close() error { return nil }

func TestCancelTurnWaitsForUserFrameBeforeInterrupt(t *testing.T) {
	pp := newPipePair()
	gw := &gatedFrameWriter{
		w:      pp.client.WriteCloser,
		gateCh: make(chan struct{}),
		hitCh:  make(chan struct{}),
	}
	pp.client.WriteCloser = gw

	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()
	defer pp.closePeer()

	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			var msg struct {
				Type      string `json:"type"`
				RequestID string `json:"request_id"`
				Request   struct {
					Subtype string `json:"subtype"`
				} `json:"request"`
			}
			if json.Unmarshal(scan.Bytes(), &msg) != nil {
				continue
			}
			if msg.Type == "control_request" && msg.Request.Subtype == "interrupt" {
				_, _ = fmt.Fprintf(pp.peerW, `{"type":"control_response","response":{"subtype":"success","request_id":%q,"response":{}}}`+"\n", msg.RequestID)
				_, _ = fmt.Fprintf(pp.peerW, `{"type":"result","subtype":"error_during_execution","is_error":true,"stop_reason":"cancelled","result":"stopped"}`+"\n")
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-ord"}); err != nil {
		t.Fatalf("StartSession: %v", err)
	}

	turnDone := make(chan dialect.TurnResult, 1)
	turnErr := make(chan error, 1)
	go func() {
		res, terr := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-ord", TurnID: "t-ord", Prompt: "hello"})
		turnDone <- res
		turnErr <- terr
	}()

	select {
	case <-gw.hitCh:
	case <-time.After(2 * time.Second):
		t.Fatal("StartTurn never entered Write for user frame")
	}

	shortCtx, shortCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer shortCancel()
	if err := sc.CancelTurn(shortCtx, "", "t-ord"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("gated CancelTurn err = %v, want DeadlineExceeded", err)
	}

	cancelDone := make(chan error, 1)
	go func() {
		cancelDone <- sc.CancelTurn(ctx, "", "t-ord")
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

	types := gw.recorded()
	if len(types) < 2 || types[0] != "user" || types[1] != "control_request:interrupt" {
		t.Fatalf("unexpected wire order: %v", types)
	}
}

func TestCloseSessionAfterUsedTurnRetiresClient(t *testing.T) {
	pp := newPipePair()
	sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	defer func() { _ = sc.Close() }()
	defer pp.closePeer()

	go func() {
		scan := bufio.NewScanner(pp.peerR)
		for scan.Scan() {
			_, _ = fmt.Fprintf(pp.peerW, `{"type":"result","subtype":"success","is_error":false,"stop_reason":"end_turn","result":"ok"}`+"\n")
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-1"}); err != nil {
		t.Fatalf("StartSession s-1: %v", err)
	}
	res, err := sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-1", TurnID: "t-1", Prompt: "remember secret"})
	if err != nil || res.Status != "completed" {
		t.Fatalf("StartTurn = (%+v, %v)", res, err)
	}
	if err := sc.CloseSession(ctx, "s-1"); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	select {
	case <-sc.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected CloseSession after used turn to close client")
	}
	if _, err := sc.StartSession(ctx, dialect.StartSessionRequest{SessionID: "s-2"}); !errors.Is(err, dialect.ErrClientClosed) {
		t.Fatalf("StartSession s-2 after used CloseSession err = %v, want ErrClientClosed", err)
	}
}

func TestWriteJSONDeadlineAndShortWriteTerminateTransport(t *testing.T) {
	t.Run("stalled_writer_start_turn_deadline", func(t *testing.T) {
		// Unread io.Pipe stalls Write until Close().
		pp := newPipePair()
		sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		defer func() { _ = sc.Close() }()
		defer pp.closePeer()

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, err = sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-stall", TurnID: "t-stall", Prompt: "blocked"})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stalled StartTurn err = %v, want DeadlineExceeded", err)
		}
		select {
		case <-sc.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("expected stalled StartTurn timeout to close transport")
		}
	})

	t.Run("stalled_writer_cancel_turn_deadline", func(t *testing.T) {
		pp := newPipePair()
		sc, err := claudestream.New().Attach(context.Background(), pp.client, dialect.Callbacks{}, dialect.AttachOptions{})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		defer func() { _ = sc.Close() }()
		defer pp.closePeer()

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		err = sc.CancelTurn(ctx, "", "")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stalled CancelTurn err = %v, want DeadlineExceeded", err)
		}
		select {
		case <-sc.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("expected stalled CancelTurn timeout to close transport")
		}
	})

	t.Run("short_write_closes_transport", func(t *testing.T) {
		p2cR, p2cW := io.Pipe()
		defer func() { _ = p2cW.Close() }()
		sc, err := claudestream.New().Attach(context.Background(), dialect.Transport{
			ReadCloser:  p2cR,
			WriteCloser: shortWriter{},
		}, dialect.Callbacks{}, dialect.AttachOptions{})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		defer func() { _ = sc.Close() }()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err = sc.StartTurn(ctx, dialect.StartTurnRequest{SessionID: "s-short", TurnID: "t-short", Prompt: "hello"})
		if !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("short write StartTurn err = %v, want ErrShortWrite", err)
		}
		select {
		case <-sc.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("expected short write to close transport")
		}
	})
}
