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

func TestOnNotificationCallAndOrderingNoDeadlock(t *testing.T) {
	clientRW, peerRW := newPipePair()
	defer func() { _ = peerRW.Close() }()

	var conn *rpc.Conn
	var orderMu sync.Mutex
	var order []string
	doneCalls := make(chan error, 3)

	conn = rpc.NewConn(clientRW, rpc.ConnOptions{
		OnNotification: func(n rpc.IncomingNotification) {
			orderMu.Lock()
			order = append(order, n.Method)
			orderMu.Unlock()
			var res map[string]bool
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			doneCalls <- conn.Call(ctx, "ack/"+n.Method, nil, &res)
		},
	})
	defer func() { _ = conn.Close() }()

	go func() {
		sc := bufio.NewScanner(peerRW)
		for sc.Scan() {
			var req struct {
				ID rpc.ID `json:"id"`
			}
			_ = json.Unmarshal(sc.Bytes(), &req)
			if req.ID.Kind != rpc.IDNone {
				_, _ = fmt.Fprintf(peerRW, `{"jsonrpc":"2.0","id":%s,"result":{"ok":true}}`+"\n", req.ID.String())
			}
		}
	}()

	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","method":"n/1"}`+"\n"+
		`{"jsonrpc":"2.0","method":"n/2"}`+"\n"+
		`{"jsonrpc":"2.0","method":"n/3"}`+"\n")

	for range 3 {
		select {
		case err := <-doneCalls:
			if err != nil {
				t.Fatalf("Call inside OnNotification failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("deadlock or timeout calling Conn.Call inside OnNotification")
		}
	}

	orderMu.Lock()
	defer orderMu.Unlock()
	if strings.Join(order, ",") != "n/1,n/2,n/3" {
		t.Fatalf("notification order = %v, want [n/1 n/2 n/3]", order)
	}
}

func TestCloseInsideCallbacksDoesNotDeadlock(t *testing.T) {
	cases := []struct {
		name  string
		setup func(connPtr **rpc.Conn, closedFromCB chan error) rpc.ConnOptions
		fire  func(peerRW io.ReadWriteCloser, conn *rpc.Conn)
	}{
		{
			name: "OnRequest",
			setup: func(connPtr **rpc.Conn, closedFromCB chan error) rpc.ConnOptions {
				return rpc.ConnOptions{
					OnRequest: func(_ context.Context, _ rpc.IncomingRequest) (any, *rpc.RPCError) {
						closedFromCB <- (*connPtr).Close()
						return map[string]bool{"ok": true}, nil
					},
				}
			},
			fire: func(peerRW io.ReadWriteCloser, _ *rpc.Conn) {
				_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":1,"method":"req/close"}`+"\n")
			},
		},
		{
			name: "OnNotification",
			setup: func(connPtr **rpc.Conn, closedFromCB chan error) rpc.ConnOptions {
				return rpc.ConnOptions{
					OnNotification: func(_ rpc.IncomingNotification) {
						closedFromCB <- (*connPtr).Close()
					},
				}
			},
			fire: func(peerRW io.ReadWriteCloser, _ *rpc.Conn) {
				_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","method":"notif/close"}`+"\n")
			},
		},
		{
			name: "OnFrame_inbound",
			setup: func(connPtr **rpc.Conn, closedFromCB chan error) rpc.ConnOptions {
				return rpc.ConnOptions{
					OnFrame: func(_ rpc.Direction, _ json.RawMessage) {
						closedFromCB <- (*connPtr).Close()
					},
				}
			},
			fire: func(peerRW io.ReadWriteCloser, _ *rpc.Conn) {
				_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","method":"frame/close"}`+"\n")
			},
		},
		{
			name: "OnFrame_outbound",
			setup: func(connPtr **rpc.Conn, closedFromCB chan error) rpc.ConnOptions {
				return rpc.ConnOptions{
					OnFrame: func(dir rpc.Direction, _ json.RawMessage) {
						if dir == rpc.ClientToServer {
							closedFromCB <- (*connPtr).Close()
						}
					},
				}
			},
			fire: func(peerRW io.ReadWriteCloser, conn *rpc.Conn) {
				go func() { _, _ = io.Copy(io.Discard, peerRW) }()
				_ = conn.Notify(context.Background(), "out/close", nil)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clientRW, peerRW := newPipePair()
			defer func() { _ = peerRW.Close() }()

			closedFromCB := make(chan error, 1)
			var conn *rpc.Conn
			conn = rpc.NewConn(clientRW, tc.setup(&conn, closedFromCB))
			defer func() { _ = conn.Close() }()

			tc.fire(peerRW, conn)

			select {
			case err := <-closedFromCB:
				if err != nil {
					t.Fatalf("Close inside %s returned error: %v", tc.name, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("deadlock calling Conn.Close inside %s", tc.name)
			}

			// External Close must wait cleanly for all worker goroutines (verified by goleak).
			if err := conn.Close(); err != nil {
				t.Fatalf("external Close after %s: %v", tc.name, err)
			}
		})
	}
}

func TestWriteQueueFullClosesConnOnDroppedErrorResponse(t *testing.T) {
	cases := []struct {
		name      string
		onRequest rpc.RequestHandler
		trigger   func(t *testing.T, peerRW io.ReadWriteCloser)
	}{
		{
			name:      "unsupported_inbound_request",
			onRequest: nil,
			trigger: func(t *testing.T, peerRW io.ReadWriteCloser) {
				t.Helper()
				_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":77,"method":"unsupported/method"}`+"\n")
			},
		},
		{
			name: "inbound_queue_overflow",
			onRequest: func(ctx context.Context, _ rpc.IncomingRequest) (any, *rpc.RPCError) {
				<-ctx.Done()
				return nil, nil
			},
			trigger: func(t *testing.T, peerRW io.ReadWriteCloser) {
				t.Helper()
				// Worker takes #1, queue(1) takes #2, #3 overflows inbound queue and tries to send -32603.
				_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":1,"method":"r1"}`+"\n"+
					`{"jsonrpc":"2.0","id":2,"method":"r2"}`+"\n"+
					`{"jsonrpc":"2.0","id":3,"method":"r3"}`+"\n")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawClientRW, peerRW := newPipePair()
			defer func() { _ = peerRW.Close() }()

			clientRW := &blockingWriteRWC{
				ReadWriteCloser: rawClientRW,
				writeStarted:    make(chan struct{}),
				releaseWrite:    make(chan struct{}),
			}
			conn := rpc.NewConn(clientRW, rpc.ConnOptions{
				InboundQueueSize: 1,
				InboundWorkers:   1,
				WriteQueueSize:   1,
				OnRequest:        tc.onRequest,
			})
			defer func() {
				clientRW.release()
				_ = conn.Close()
			}()

			// Block writeLoop inside Write, then fill the 1-slot writeCh deterministically.
			nCtx, nCancel := context.WithCancel(context.Background())
			var notifyWG sync.WaitGroup
			defer func() {
				nCancel()
				notifyWG.Wait()
			}()
			notifyWG.Add(1)
			go func() {
				defer notifyWG.Done()
				_ = conn.Notify(nCtx, "block-write", nil)
			}()
			select {
			case <-clientRW.writeStarted:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for writeLoop to block")
			}
			errs := make(chan error, 2)
			for _, method := range []string{"fill-queue", "probe"} {
				notifyWG.Add(1)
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

			tc.trigger(t, peerRW)

			select {
			case <-conn.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("expected Conn to close when error response could not be queued")
			}
			if !errors.Is(conn.Err(), rpc.ErrWriteQueueFull) {
				t.Fatalf("conn.Err() = %v, want ErrWriteQueueFull", conn.Err())
			}
		})
	}
}

func TestNotificationQueueFullClosesConnFailClosed(t *testing.T) {
	clientRW, peerRW := newPipePair()
	defer func() { _ = peerRW.Close() }()

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	conn := rpc.NewConn(clientRW, rpc.ConnOptions{
		InboundQueueSize: 1,
		OnNotification: func(_ rpc.IncomingNotification) {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-release
		},
	})
	defer func() {
		releaseOnce.Do(func() { close(release) })
		_ = conn.Close()
	}()

	// Notification 1 blocks inside OnNotification; 2 fills notifQueue(1); 3 overflows and must fail closed.
	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","method":"n/1"}`+"\n")
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first notification handler")
	}
	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","method":"n/2"}`+"\n"+
		`{"jsonrpc":"2.0","method":"turn/completed"}`+"\n")

	select {
	case <-conn.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected Conn to fail closed when notification queue overflows")
	}
	if !errors.Is(conn.Err(), rpc.ErrInboundQueueFull) {
		t.Fatalf("conn.Err() = %v, want ErrInboundQueueFull", conn.Err())
	}
}

func TestDrainNotificationsWaitsForPriorHandlersAndNilHandler(t *testing.T) {
	t.Run("nil_handler_returns_nil", func(t *testing.T) {
		clientRW, peerRW := newPipePair()
		defer func() { _ = peerRW.Close() }()
		conn := rpc.NewConn(clientRW, rpc.ConnOptions{})
		defer func() { _ = conn.Close() }()

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := conn.DrainNotifications(canceledCtx); err != nil {
			t.Fatalf("DrainNotifications with nil OnNotification = %v, want nil", err)
		}
	})

	t.Run("barrier_waits_for_slow_notifications", func(t *testing.T) {
		clientRW, peerRW := newPipePair()
		defer func() { _ = peerRW.Close() }()

		entered := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		var mu sync.Mutex
		var completed []string

		conn := rpc.NewConn(clientRW, rpc.ConnOptions{
			InboundQueueSize: 4,
			OnNotification: func(n rpc.IncomingNotification) {
				if n.Method == "slow/1" {
					close(entered)
					<-release
				}
				mu.Lock()
				completed = append(completed, n.Method)
				mu.Unlock()
			},
		})
		defer func() {
			releaseOnce.Do(func() { close(release) })
			_ = conn.Close()
		}()

		_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","method":"slow/1"}`+"\n"+
			`{"jsonrpc":"2.0","method":"fast/2"}`+"\n")
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for slow/1")
		}
		// Give readLoop a moment to enqueue fast/2 before DrainNotifications enqueues the barrier.
		time.Sleep(25 * time.Millisecond)

		drainDone := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			drainDone <- conn.DrainNotifications(ctx)
		}()

		select {
		case err := <-drainDone:
			t.Fatalf("DrainNotifications returned before slow/1 completed: %v", err)
		case <-time.After(60 * time.Millisecond):
		}

		releaseOnce.Do(func() { close(release) })
		select {
		case err := <-drainDone:
			if err != nil {
				t.Fatalf("DrainNotifications failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for DrainNotifications")
		}

		mu.Lock()
		got := strings.Join(completed, ",")
		mu.Unlock()
		if got != "slow/1,fast/2" {
			t.Fatalf("completed notifications = %q, want slow/1,fast/2 (barrier must not invoke OnNotification)", got)
		}
	})
}

func TestDrainNotificationsCanceledCtxAndCloseUnblock(t *testing.T) {
	t.Run("canceled_ctx_before_and_during_wait", func(t *testing.T) {
		clientRW, peerRW := newPipePair()
		defer func() { _ = peerRW.Close() }()

		entered := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		conn := rpc.NewConn(clientRW, rpc.ConnOptions{
			InboundQueueSize: 2,
			OnNotification: func(_ rpc.IncomingNotification) {
				select {
				case <-entered:
				default:
					close(entered)
				}
				<-release
			},
		})
		defer func() {
			releaseOnce.Do(func() { close(release) })
			_ = conn.Close()
		}()

		preCanceled, cancel := context.WithCancel(context.Background())
		cancel()
		if err := conn.DrainNotifications(preCanceled); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled DrainNotifications = %v, want context.Canceled", err)
		}

		_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","method":"block/1"}`+"\n")
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for block/1")
		}

		shortCtx, shortCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer shortCancel()
		if err := conn.DrainNotifications(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timed-out DrainNotifications = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("close_unblocks_waiting_barrier_and_full_enqueue", func(t *testing.T) {
		for _, fillQueue := range []bool{false, true} {
			name := "wait_on_barrier"
			if fillQueue {
				name = "wait_on_enqueue"
			}
			t.Run(name, func(t *testing.T) {
				clientRW, peerRW := newPipePair()
				defer func() { _ = peerRW.Close() }()

				entered := make(chan struct{})
				release := make(chan struct{})
				var releaseOnce sync.Once
				conn := rpc.NewConn(clientRW, rpc.ConnOptions{
					InboundQueueSize: 1,
					OnNotification: func(_ rpc.IncomingNotification) {
						select {
						case <-entered:
						default:
							close(entered)
						}
						<-release
					},
				})

				_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","method":"block/1"}`+"\n")
				select {
				case <-entered:
				case <-time.After(2 * time.Second):
					releaseOnce.Do(func() { close(release) })
					_ = conn.Close()
					t.Fatal("timed out waiting for block/1")
				}
				if fillQueue {
					_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","method":"fill/2"}`+"\n")
					time.Sleep(25 * time.Millisecond)
				}

				drainErr := make(chan error, 1)
				go func() {
					drainErr <- conn.DrainNotifications(context.Background())
				}()
				time.Sleep(25 * time.Millisecond)

				closeDone := make(chan error, 1)
				go func() {
					closeDone <- conn.Close()
				}()

				select {
				case err := <-drainErr:
					if !errors.Is(err, rpc.ErrConnClosed) {
						releaseOnce.Do(func() { close(release) })
						t.Fatalf("DrainNotifications after Close = %v, want ErrConnClosed", err)
					}
				case <-time.After(2 * time.Second):
					releaseOnce.Do(func() { close(release) })
					t.Fatal("DrainNotifications deadlocked on Close")
				}
				releaseOnce.Do(func() { close(release) })
				select {
				case err := <-closeDone:
					if err != nil {
						t.Fatalf("Close failed: %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("Close deadlocked with pending DrainNotifications")
				}

				if err := conn.DrainNotifications(context.Background()); !errors.Is(err, rpc.ErrConnClosed) {
					t.Fatalf("DrainNotifications on closed Conn = %v, want ErrConnClosed", err)
				}
			})
		}
	})
}
