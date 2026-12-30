package rpc_test

import (
	"bufio"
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

	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func TestConcurrentCallAndInboundRequestNoDeadlock(t *testing.T) {
	clientRW, peerRW := newPipePair()
	defer func() { _ = peerRW.Close() }()

	var conn *rpc.Conn
	conn = rpc.NewConn(clientRW, rpc.ConnOptions{
		InboundWorkers: 4,
		OnRequest: func(ctx context.Context, req rpc.IncomingRequest) (any, *rpc.RPCError) {
			var ack map[string]bool
			if err := conn.Call(ctx, "approval/audit", map[string]string{"req": req.Method}, &ack); err != nil {
				return nil, &rpc.RPCError{Code: rpc.CodeInternalError, Message: err.Error()}
			}
			return map[string]any{"decision": "accept", "audited": ack["ok"]}, nil
		},
	})
	defer func() { _ = conn.Close() }()

	go func() {
		sc := bufio.NewScanner(peerRW)
		for sc.Scan() {
			var msg struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(sc.Bytes(), &msg)
			switch msg.Method {
			case "turn/start":
				_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":"rev-1","method":"item/commandExecution/requestApproval"}`+"\n")
			case "approval/audit":
				_, _ = fmt.Fprintf(peerRW, `{"jsonrpc":"2.0","id":%s,"result":{"ok":true}}`+"\n", msg.ID.String())
			case "":
				if msg.ID == rpc.StringID("rev-1") {
					_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":1,"result":{"status":"completed"}}`+"\n")
				}
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var turnRes struct {
		Status string `json:"status"`
	}
	if err := conn.Call(ctx, "turn/start", map[string]any{"prompt": "hi"}, &turnRes); err != nil {
		t.Fatalf("Call turn/start failed: %v", err)
	}
	if turnRes.Status != "completed" {
		t.Fatalf("status = %q, want completed", turnRes.Status)
	}
}

func TestCancelledCallerAndCloseUnblocksPending(t *testing.T) {
	clientRW, peerRW := newPipePair()
	defer func() { _ = peerRW.Close() }()

	go func() { _, _ = io.Copy(io.Discard, peerRW) }()

	conn := rpc.NewConn(clientRW, rpc.ConnOptions{})

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancelShort()
	if err := conn.Call(shortCtx, "slow/op", nil, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}

	const waiters = 10
	errs := make(chan error, waiters)
	for i := range waiters {
		go func(idx int) {
			errs <- conn.Call(context.Background(), "hang/op", map[string]int{"i": idx}, nil)
		}(i)
	}
	time.Sleep(25 * time.Millisecond)

	if err := conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	for range waiters {
		select {
		case err := <-errs:
			if !errors.Is(err, rpc.ErrConnClosed) {
				t.Fatalf("expected ErrConnClosed, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("pending call failed to unblock on Close")
		}
	}

	select {
	case <-conn.Done():
	default:
		t.Fatal("Done() channel not closed after Close()")
	}
	if !errors.Is(conn.Err(), rpc.ErrConnClosed) {
		t.Fatalf("Conn.Err() = %v, want ErrConnClosed", conn.Err())
	}
}

func TestOversizedFrameDoesNotKillReadLoop(t *testing.T) {
	clientRW, peerRW := newPipePair()
	defer func() { _ = peerRW.Close() }()

	malformedCh := make(chan error, 4)
	notifCh := make(chan string, 4)

	conn := rpc.NewConn(clientRW, rpc.ConnOptions{
		MaxFrameBytes: 512,
		OnMalformed: func(err error, _ json.RawMessage) {
			malformedCh <- err
		},
		OnNotification: func(n rpc.IncomingNotification) {
			notifCh <- n.Method
		},
	})
	defer func() { _ = conn.Close() }()

	big := `{"jsonrpc":"2.0","method":"huge","params":"` + strings.Repeat("x", 2048) + `"}` + "\n"
	okNotif := `{"jsonrpc":"2.0","method":"after/oversize"}` + "\n"
	_, _ = io.WriteString(peerRW, big+okNotif)

	select {
	case err := <-malformedCh:
		if !errors.Is(err, rpc.ErrFrameTooLarge) {
			t.Fatalf("expected ErrFrameTooLarge, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ErrFrameTooLarge")
	}

	select {
	case m := <-notifCh:
		if m != "after/oversize" {
			t.Fatalf("method = %q, want after/oversize", m)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("readLoop died after oversized frame")
	}
}

func TestDuplicateAndUnmatchedIDsFailClosedAndBoundedQueue(t *testing.T) {
	clientRW, peerRW := newPipePair()
	defer func() { _ = peerRW.Close() }()

	var malformedMu sync.Mutex
	var malformed []error
	recordMalformed := func(err error, _ json.RawMessage) {
		malformedMu.Lock()
		malformed = append(malformed, err)
		malformedMu.Unlock()
	}

	gate := make(chan struct{})
	var handled atomic.Int32
	conn := rpc.NewConn(clientRW, rpc.ConnOptions{
		InboundQueueSize: 1,
		InboundWorkers:   1,
		OnRequest: func(_ context.Context, _ rpc.IncomingRequest) (any, *rpc.RPCError) {
			handled.Add(1)
			<-gate
			return map[string]bool{"ok": true}, nil
		},
		OnMalformed: recordMalformed,
	})

	go func() {
		sc := bufio.NewScanner(peerRW)
		for sc.Scan() {
			var req struct {
				ID     rpc.ID `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(sc.Bytes(), &req)
			if req.Method == "ping" {
				_, _ = fmt.Fprintf(peerRW, `{"jsonrpc":"2.0","id":%s,"result":{"ok":true}}`+"\n", req.ID.String())
				_, _ = fmt.Fprintf(peerRW, `{"jsonrpc":"2.0","id":%s,"result":{"ok":true}}`+"\n", req.ID.String())
				_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":999,"result":{"ok":true}}`+"\n")
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var out map[string]bool
	if err := conn.Call(ctx, "ping", nil, &out); err != nil {
		t.Fatalf("Call ping: %v", err)
	}

	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":7,"method":"req/a"}`+"\n")
	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":7,"method":"req/dup"}`+"\n")
	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":8,"method":"req/queued"}`+"\n")
	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":9,"method":"req/overflow"}`+"\n")

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		malformedMu.Lock()
		n := len(malformed)
		malformedMu.Unlock()
		if n >= 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(gate)
	_ = conn.Close()

	malformedMu.Lock()
	defer malformedMu.Unlock()
	var sawUnmatched, sawDup, sawQueueFull int
	for _, err := range malformed {
		switch {
		case errors.Is(err, rpc.ErrUnmatchedResponse):
			sawUnmatched++
		case errors.Is(err, rpc.ErrDuplicateID):
			sawDup++
		case errors.Is(err, rpc.ErrInboundQueueFull):
			sawQueueFull++
		}
	}
	if sawUnmatched < 2 || sawDup != 1 || sawQueueFull != 1 {
		t.Fatalf("unexpected malformed counts: unmatched=%d dup=%d queueFull=%d (errs=%v)",
			sawUnmatched, sawDup, sawQueueFull, malformed)
	}
	if handled.Load() > 2 {
		t.Fatalf("handled %d requests, expected <= 2 (dup rejected, overflow rejected)", handled.Load())
	}
}

type blockingWriteRWC struct {
	io.ReadWriteCloser
	writeStarted chan struct{}
	startOnce    sync.Once
	releaseWrite chan struct{}
	releaseOnce  sync.Once
}

func (b *blockingWriteRWC) Write(p []byte) (int, error) {
	b.startOnce.Do(func() { close(b.writeStarted) })
	<-b.releaseWrite
	return b.ReadWriteCloser.Write(p)
}

func (b *blockingWriteRWC) release() {
	b.releaseOnce.Do(func() { close(b.releaseWrite) })
}

func (b *blockingWriteRWC) Close() error {
	b.release()
	return b.ReadWriteCloser.Close()
}

func TestWriteQueueFullAndMissingRequestHandler(t *testing.T) {
	rawClientRW, peerRW := newPipePair()
	defer func() { _ = peerRW.Close() }()

	clientRW := &blockingWriteRWC{
		ReadWriteCloser: rawClientRW,
		writeStarted:    make(chan struct{}),
		releaseWrite:    make(chan struct{}),
	}
	conn := rpc.NewConn(clientRW, rpc.ConnOptions{
		WriteQueueSize: 1,
	})
	defer func() {
		clientRW.release()
		_ = conn.Close()
	}()

	// First Notify enters writeLoop and blocks inside Write deterministically.
	nCtx, nCancel := context.WithCancel(context.Background())
	defer nCancel()

	var notifyWG sync.WaitGroup
	notifyWG.Add(3)
	go func() {
		defer notifyWG.Done()
		_ = conn.Notify(nCtx, "n1", nil)
	}()
	select {
	case <-clientRW.writeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for writeLoop to block on first write")
	}

	// Race two concurrent Notifys against WriteQueueSize=1: exactly one fills
	// the queue and waits on nCtx; the other must immediately hit ErrWriteQueueFull.
	errs := make(chan error, 2)
	for _, method := range []string{"n2", "n3"} {
		go func(m string) {
			defer notifyWG.Done()
			errs <- conn.Notify(nCtx, m, nil)
		}(method)
	}

	select {
	case err := <-errs:
		if !errors.Is(err, rpc.ErrWriteQueueFull) {
			t.Fatalf("expected ErrWriteQueueFull, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ErrWriteQueueFull")
	}

	// Cancel blocked Notifys, then drain peerRW and release writeLoop before
	// testing OnRequest == nil so the -32601 reply is never dropped on a full queue.
	nCancel()
	notifyWG.Wait()

	drained := make(chan struct{})
	errRespCh := make(chan int, 1)
	go func() {
		sc := bufio.NewScanner(peerRW)
		seen := 0
		for sc.Scan() {
			var env struct {
				ID     rpc.ID        `json:"id"`
				Method string        `json:"method"`
				Error  *rpc.RPCError `json:"error"`
			}
			_ = json.Unmarshal(sc.Bytes(), &env)
			if env.Method == "n1" || env.Method == "n2" || env.Method == "n3" {
				seen++
				if seen == 2 {
					close(drained)
				}
			}
			if env.Error != nil && env.ID == rpc.IntID(55) {
				errRespCh <- env.Error.Code
				return
			}
		}
	}()
	clientRW.release()
	select {
	case <-drained:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for queued notifications to drain")
	}

	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":55,"method":"unknown/cb"}`+"\n")
	select {
	case code := <-errRespCh:
		if code != rpc.CodeMethodNotFound {
			t.Fatalf("code = %d, want %d", code, rpc.CodeMethodNotFound)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for -32601 method not found response")
	}
}
