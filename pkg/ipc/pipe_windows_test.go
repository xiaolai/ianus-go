//go:build windows

package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
	"golang.org/x/sys/windows"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

var winPipeSeq atomic.Uint64

func testPipeName(prefix string) string {
	n := winPipeSeq.Add(1)
	return fmt.Sprintf(`\\.\pipe\ianus-%s-%d-%d-%d`, prefix, os.Getpid(), time.Now().UnixNano(), n)
}

type winFakeHandler struct {
	mu          sync.Mutex
	pingFn      func(ctx context.Context) (PingResult, error)
	subscribeFn func(ctx context.Context, req SubscribeRequest) (<-chan Event, error)
	lastProbe   ProbeRequest
	lastCancel  CancelTurnRequest
}

type winFakeTurnHandler struct {
	*winFakeHandler
	runTurnFn func(ctx context.Context, req RunTurnRequest) (RunTurnResult, error)
}

func (f *winFakeTurnHandler) RunTurn(ctx context.Context, req RunTurnRequest) (RunTurnResult, error) {
	if f.runTurnFn != nil {
		return f.runTurnFn(ctx, req)
	}
	return RunTurnResult{
		TurnID:          "turn-win-1",
		SessionID:       "sess-win-1",
		State:           "completed",
		CommittedOutput: true,
		Summary:         "ok:" + req.Prompt,
		StopReason:      "end_turn",
		Result: RunTurnOutcome{
			Status:     "completed",
			Summary:    "ok:" + req.Prompt,
			StopReason: "end_turn",
		},
	}, nil
}

func (f *winFakeHandler) Ping(ctx context.Context) (PingResult, error) {
	if f.pingFn != nil {
		return f.pingFn(ctx)
	}
	return PingResult{OK: true, Version: "1.0.0-win", PID: os.Getpid(), Timestamp: time.Now().UnixNano()}, nil
}

func (f *winFakeHandler) ListServers(context.Context) (PSResult, error) {
	return PSResult{
		Accounts:         []AccountSummary{{AccountID: "acct-win", Provider: "codex", Generation: 1, AuthState: "logged_in", Mode: "isolated"}},
		Servers:          []ServerSummary{{ServerID: "srv-win", Dialect: "codexapp", Provider: "codex", AccountID: "acct-win", IsolationScope: "isolated", State: "ready", PID: 1234, PGID: 1234}},
		ActiveLeases:     1,
		PendingApprovals: 2,
	}, nil
}

func (f *winFakeHandler) ProbeAccount(_ context.Context, req ProbeRequest) (ProbeResult, error) {
	f.mu.Lock()
	f.lastProbe = req
	f.mu.Unlock()
	bp := int64(9100)
	return ProbeResult{
		Observations: []ProbeObservation{{
			AccountID:    req.AccountID,
			Provider:     req.Provider,
			Scope:        "account",
			Source:       "cli_json",
			Availability: "observed",
			WindowStatus: "available",
			RemainingBP:  &bp,
		}},
	}, nil
}

func (f *winFakeHandler) CancelTurn(_ context.Context, req CancelTurnRequest) (CancelTurnResult, error) {
	f.mu.Lock()
	f.lastCancel = req
	f.mu.Unlock()
	return CancelTurnResult{TurnID: req.TurnID, Cancelled: true}, nil
}

func (f *winFakeHandler) Subscribe(ctx context.Context, req SubscribeRequest) (<-chan Event, error) {
	if f.subscribeFn != nil {
		return f.subscribeFn(ctx, req)
	}
	ch := make(chan Event, 2)
	ch <- Event{Seq: 1, Kind: "turn.started", TurnID: req.TurnID, Level: 0, Redacted: true}
	ch <- Event{Seq: 2, Kind: "turn.completed", TurnID: req.TurnID, Level: 0, Redacted: true}
	close(ch)
	return ch, nil
}

func startWinTestServer(t *testing.T, cfg ServerConfig) (*Server, context.CancelFunc) {
	t.Helper()
	srv, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := srv.Listen(ctx); err != nil {
		cancel()
		t.Fatalf("srv.Listen: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		_ = srv.Close()
		if err := <-done; err != nil {
			t.Errorf("srv.Serve: %v", err)
		}
	})
	return srv, cancel
}

func TestWindowsNamedPipeRoundTripAndValidation(t *testing.T) {
	ctx := context.Background()
	pipe := testPipeName("rt")

	if err := CheckServerSocket(ctx, pipe); err != nil {
		t.Fatalf("CheckServerSocket valid pipe err = %v", err)
	}
	for _, bad := range []string{"", `C:\tmp\ianus.sock`, `\\.\pipe\`, `\\.\pipe\a\b`, `\\.\pipe\..\x`} {
		if err := CheckServerSocket(ctx, bad); !errors.Is(err, ErrInvalidSocketPath) {
			t.Fatalf("CheckServerSocket(%q) err = %v, want ErrInvalidSocketPath", bad, err)
		}
	}

	h := &winFakeTurnHandler{winFakeHandler: &winFakeHandler{}}
	startWinTestServer(t, ServerConfig{SocketPath: pipe, Handler: h})

	// Second server binding the same pipe must fail closed with ErrSocketInUse.
	dupSrv, err := NewServer(ServerConfig{SocketPath: pipe, Handler: h})
	if err != nil {
		t.Fatalf("NewServer dup: %v", err)
	}
	if err := dupSrv.Listen(ctx); !errors.Is(err, ErrSocketInUse) {
		t.Fatalf("dupSrv.Listen err = %v, want ErrSocketInUse", err)
	}

	cli, err := Dial(ctx, pipe)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = cli.Close() }()

	pingRes, err := cli.Ping(ctx)
	if err != nil || !pingRes.OK || pingRes.PID != os.Getpid() {
		t.Fatalf("Ping = (%+v, %v)", pingRes, err)
	}
	psRes, err := cli.PS(ctx)
	if err != nil || len(psRes.Accounts) != 1 || len(psRes.Servers) != 1 || psRes.ActiveLeases != 1 || psRes.PendingApprovals != 2 {
		t.Fatalf("PS = (%+v, %v)", psRes, err)
	}
	probeRes, err := cli.Probe(ctx, ProbeRequest{AccountID: "acct-win", Provider: "codex", Cached: true})
	if err != nil || len(probeRes.Observations) != 1 || probeRes.Observations[0].RemainingBP == nil || *probeRes.Observations[0].RemainingBP != 9100 {
		t.Fatalf("Probe = (%+v, %v)", probeRes, err)
	}
	turnRes, err := cli.RunTurn(ctx, RunTurnRequest{Provider: "agy", Prompt: "win-hello"})
	if err != nil || turnRes.TurnID != "turn-win-1" || turnRes.Summary != "ok:win-hello" {
		t.Fatalf("RunTurn = (%+v, %v)", turnRes, err)
	}
	cancelRes, err := cli.CancelTurn(ctx, "turn-win-99")
	if err != nil || cancelRes.TurnID != "turn-win-99" || !cancelRes.Cancelled {
		t.Fatalf("CancelTurn = (%+v, %v)", cancelRes, err)
	}

	sub, err := cli.Subscribe(ctx, SubscribeRequest{TurnID: "turn-win-99"})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close() }()

	var got []Event
	for msg := range sub.Messages() {
		if msg.Event != nil {
			got = append(got, *msg.Event)
		}
	}
	if err := sub.Err(); err != nil {
		t.Fatalf("sub.Err(): %v", err)
	}
	if len(got) != 2 || got[0].Seq != 1 || got[1].Seq != 2 {
		t.Fatalf("unexpected subscribed events: %+v", got)
	}
}

func TestWindowsNamedPipeOwnerDACL(t *testing.T) {
	pipe := testPipeName("dacl")
	startWinTestServer(t, ServerConfig{SocketPath: pipe, Handler: &winFakeHandler{}})

	ownerSID, err := currentOwnerSID()
	if err != nil {
		t.Fatalf("currentOwnerSID: %v", err)
	}
	ptr, err := windows.UTF16PtrFromString(pipe)
	if err != nil {
		t.Fatalf("UTF16PtrFromString: %v", err)
	}
	h, err := windows.CreateFile(ptr, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OVERLAPPED, 0)
	if err != nil {
		t.Fatalf("CreateFile: %v", err)
	}
	defer closeWinHandle(h)

	if err := verifyPipeOwnerDACL(h); err != nil {
		t.Fatalf("verifyPipeOwnerDACL: %v", err)
	}
	sd, err := windows.GetSecurityInfo(h, windows.SE_KERNEL_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		t.Fatalf("GetSecurityInfo: %v", err)
	}
	sddl := sd.String()
	if !strings.Contains(sddl, "D:P") || !strings.Contains(sddl, ownerSID.String()) {
		t.Fatalf("unexpected pipe DACL SDDL %q (want protected D:P and owner SID %s)", sddl, ownerSID.String())
	}
	dacl, _, err := sd.DACL()
	if err != nil || dacl == nil || dacl.AceCount != 1 {
		t.Fatalf("expected exactly 1 ACE in owner-only DACL, got dacl=%v err=%v", dacl, err)
	}
}

func TestWindowsNamedPipeOversizedFrameAndStalledClose(t *testing.T) {
	ctx := context.Background()

	// Oversized frame rejected.
	pipeFrame := testPipeName("frame")
	startWinTestServer(t, ServerConfig{
		SocketPath:    pipeFrame,
		Handler:       &winFakeHandler{},
		MaxFrameBytes: 128,
	})
	rawConn, err := dialNamedPipeOwner(ctx, pipeFrame, clientConfig{
		maxFrameBytes: DefaultMaxFrameBytes,
		maxJSONDepth:  DefaultMaxJSONDepth,
		dialTimeout:   DefaultDialTimeout,
	})
	if err != nil {
		t.Fatalf("dialNamedPipeOwner: %v", err)
	}
	defer func() { _ = rawConn.Close() }()

	bigParams, _ := json.Marshal(ProbeRequest{AccountID: strings.Repeat("x", 256)})
	if err := writeNDJSONFrame(rawConn, Request{ID: "1", Method: MethodProbe, Params: bigParams}); err != nil {
		t.Fatalf("writeNDJSONFrame: %v", err)
	}
	framer := NewFramer(rawConn, DefaultMaxFrameBytes, DefaultMaxJSONDepth)
	rawResp, err := framer.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame error response: %v", err)
	}
	var resp Response
	if err := json.Unmarshal(rawResp, &resp); err != nil {
		t.Fatalf("Unmarshal response: %v", err)
	}
	if resp.Error == nil || !strings.Contains(resp.Error.Message, ErrFrameTooLarge.Error()) {
		t.Fatalf("expected ErrFrameTooLarge response, got %+v", resp.Error)
	}

	// Stalled call + concurrent Close() must not deadlock.
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	pipeStall := testPipeName("stall")
	startWinTestServer(t, ServerConfig{
		SocketPath: pipeStall,
		Handler: &winFakeHandler{
			pingFn: func(pCtx context.Context) (PingResult, error) {
				close(entered)
				select {
				case <-release:
				case <-pCtx.Done():
				}
				return PingResult{OK: true}, nil
			},
		},
	})
	cli, err := Dial(ctx, pipeStall)
	if err != nil {
		t.Fatalf("Dial stalled: %v", err)
	}
	pingDone := make(chan error, 1)
	go func() {
		_, pErr := cli.Ping(context.Background())
		pingDone <- pErr
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stalled Ping handler entry")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- cli.Close() }()
	select {
	case cErr := <-closeDone:
		if cErr != nil {
			t.Fatalf("cli.Close() error: %v", cErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cli.Close() blocked behind stalled Ping call")
	}
	select {
	case pErr := <-pingDone:
		if !errors.Is(pErr, ErrClientClosed) {
			t.Fatalf("stalled Ping err = %v, want ErrClientClosed", pErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stalled Ping did not unblock after cli.Close()")
	}
}

func TestWindowsNamedPipeSubscribeCancelAndListenClose(t *testing.T) {
	ctx := context.Background()

	// Listen + Close without Serve leaks zero handles/goroutines.
	pipeIdle := testPipeName("idle")
	srvIdle, err := NewServer(ServerConfig{SocketPath: pipeIdle, Handler: &winFakeHandler{}})
	if err != nil {
		t.Fatalf("NewServer idle: %v", err)
	}
	if err := srvIdle.Listen(ctx); err != nil {
		t.Fatalf("srvIdle.Listen: %v", err)
	}
	if err := srvIdle.Close(); err != nil {
		t.Fatalf("srvIdle.Close: %v", err)
	}

	// Mid-stream sub.Close() cancels handler subscription context promptly.
	canceledCh := make(chan struct{})
	pipeSub := testPipeName("subcancel")
	startWinTestServer(t, ServerConfig{
		SocketPath: pipeSub,
		Handler: &winFakeHandler{
			subscribeFn: func(sCtx context.Context, _ SubscribeRequest) (<-chan Event, error) {
				ch := make(chan Event, 1)
				ch <- Event{Seq: 1, Kind: "ready", Redacted: true}
				go func() {
					<-sCtx.Done()
					close(ch)
					close(canceledCh)
				}()
				return ch, nil
			},
		},
	})
	cli, err := Dial(ctx, pipeSub)
	if err != nil {
		t.Fatalf("Dial subcancel: %v", err)
	}
	defer func() { _ = cli.Close() }()

	sub, err := cli.Subscribe(ctx, SubscribeRequest{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	msg := <-sub.Messages()
	if msg.Event == nil || msg.Event.Seq != 1 {
		t.Fatalf("unexpected first message: %+v", msg)
	}
	if err := sub.Close(); err != nil {
		t.Fatalf("sub.Close: %v", err)
	}
	select {
	case <-canceledCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for server subscription context cancellation")
	}
}

func TestWindowsNamedPipeFiniteSubscribeDrainBeforeClose(t *testing.T) {
	ctx := context.Background()
	pipe := testPipeName("subdrain")
	const wantEvents = 5

	startWinTestServer(t, ServerConfig{
		SocketPath: pipe,
		Handler: &winFakeHandler{
			subscribeFn: func(_ context.Context, req SubscribeRequest) (<-chan Event, error) {
				ch := make(chan Event, wantEvents)
				for i := 1; i <= wantEvents; i++ {
					ch <- Event{Seq: int64(i), Kind: "turn.delta", TurnID: req.TurnID, Redacted: true}
				}
				close(ch)
				return ch, nil
			},
		},
	})

	rawConn, err := dialNamedPipeOwner(ctx, pipe, clientConfig{
		maxFrameBytes: DefaultMaxFrameBytes,
		maxJSONDepth:  DefaultMaxJSONDepth,
		dialTimeout:   DefaultDialTimeout,
	})
	if err != nil {
		t.Fatalf("dialNamedPipeOwner: %v", err)
	}
	defer func() { _ = rawConn.Close() }()

	params, _ := json.Marshal(SubscribeRequest{TurnID: "turn-drain"})
	if err := writeNDJSONFrame(rawConn, Request{ID: "sub-1", Method: MethodEventsSubscribe, Params: params}); err != nil {
		t.Fatalf("writeNDJSONFrame: %v", err)
	}

	// Pause before the first read so the server finishes writing all events and
	// Done: true into the pipe buffer before the client drains it.
	time.Sleep(100 * time.Millisecond)

	framer := NewFramer(rawConn, DefaultMaxFrameBytes, DefaultMaxJSONDepth)
	var got []Event
	var sawDone bool
	for !sawDone {
		raw, err := framer.ReadFrame()
		if err != nil {
			t.Fatalf("ReadFrame after pause (got %d events): %v", len(got), err)
		}
		var resp Response
		if err := json.Unmarshal(raw, &resp); err != nil {
			t.Fatalf("Unmarshal frame: %v", err)
		}
		if resp.Error != nil {
			t.Fatalf("unexpected RPC error: %+v", resp.Error)
		}
		if resp.Event != nil {
			got = append(got, *resp.Event)
		}
		if resp.Done {
			sawDone = true
		}
	}
	if len(got) != wantEvents {
		t.Fatalf("got %d events, want %d: %+v", len(got), wantEvents, got)
	}
	for i, ev := range got {
		if ev.Seq != int64(i+1) {
			t.Fatalf("event[%d].Seq = %d, want %d", i, ev.Seq, i+1)
		}
	}
}

func TestWindowsNamedPipeAcceptTransientNoDataRetry(t *testing.T) {
	ctx := context.Background()
	pipe := testPipeName("nodata")
	startWinTestServer(t, ServerConfig{SocketPath: pipe, Handler: &winFakeHandler{}})

	ptr, err := windows.UTF16PtrFromString(pipe)
	if err != nil {
		t.Fatalf("UTF16PtrFromString: %v", err)
	}
	for i := 0; i < 40; i++ {
		h, cErr := windows.CreateFile(ptr, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OVERLAPPED, 0)
		if errors.Is(cErr, windows.ERROR_PIPE_BUSY) {
			if wErr := waitNamedPipe(ptr, 500); wErr != nil {
				t.Fatalf("iter %d waitNamedPipe: %v", i, wErr)
			}
			h, cErr = windows.CreateFile(ptr, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OVERLAPPED, 0)
		}
		if cErr != nil {
			t.Fatalf("iter %d CreateFile: %v", i, cErr)
		}
		closeWinHandle(h)
	}

	cli, err := Dial(ctx, pipe)
	if err != nil {
		t.Fatalf("Dial after rapid close burst: %v", err)
	}
	defer func() { _ = cli.Close() }()

	res, err := cli.Ping(ctx)
	if err != nil || !res.OK {
		t.Fatalf("Ping after rapid close burst = (%+v, %v)", res, err)
	}
}

func TestWindowsUnaryCallInvalidatesConnOnDeadlineAndIDMismatch(t *testing.T) {
	ctx := context.Background()

	// (a) Read deadline expiry invalidates conn so late response cannot bleed into next RPC.
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	pipeDL := testPipeName("dl")
	startWinTestServer(t, ServerConfig{
		SocketPath: pipeDL,
		Handler: &winFakeHandler{
			pingFn: func(pCtx context.Context) (PingResult, error) {
				close(entered)
				select {
				case <-release:
				case <-pCtx.Done():
				}
				return PingResult{OK: true, Version: "late"}, nil
			},
		},
	})
	cli, err := Dial(ctx, pipeDL)
	if err != nil {
		t.Fatalf("Dial dl: %v", err)
	}
	defer func() { _ = cli.Close() }()

	dlCtx, dlCancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer dlCancel()
	if _, err := cli.Ping(dlCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed-out Ping err = %v, want context.DeadlineExceeded", err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for slow Ping entry")
	}
	releaseOnce.Do(func() { close(release) })
	if _, err := cli.Ping(ctx); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("follow-up Ping after deadline expiry err = %v, want ErrClientClosed", err)
	}

	// (b) Mismatched response ID rejects and invalidates conn.
	pipeID := testPipeName("mismatch")
	hPipe, err := createOwnerNamedPipe(pipeID, true)
	if err != nil {
		t.Fatalf("createOwnerNamedPipe: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = windows.ConnectNamedPipe(hPipe, nil)
		conn, cErr := newPipeConn(hPipe, true)
		if cErr != nil {
			closeWinHandle(hPipe)
			return
		}
		defer func() { _ = conn.Close() }()
		fr := NewFramer(conn, 4096, 8)
		_, _ = fr.ReadFrame()
		_, _ = conn.Write([]byte(`{"id":"wrong-id","result":{"ok":true}}` + "\n"))
		_, _ = fr.ReadFrame()
	}()
	clID, err := Dial(ctx, pipeID)
	if err != nil {
		t.Fatalf("Dial mismatch: %v", err)
	}
	defer func() { _ = clID.Close() }()
	if _, err := clID.Ping(ctx); !errors.Is(err, ErrResponseIDMismatch) {
		t.Fatalf("mismatch Ping err = %v, want ErrResponseIDMismatch", err)
	}
	if _, err := clID.Ping(ctx); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("follow-up Ping after ID mismatch err = %v, want ErrClientClosed", err)
	}
	_ = clID.Close()
	<-done
}

func TestWindowsServerFatalAcceptCancelsAndClosesActiveConns(t *testing.T) {
	ctx := context.Background()
	subCanceled := make(chan struct{})
	pipe := testPipeName("fatal")
	srv, err := NewServer(ServerConfig{
		SocketPath: pipe,
		Handler: &winFakeHandler{
			subscribeFn: func(sCtx context.Context, _ SubscribeRequest) (<-chan Event, error) {
				ch := make(chan Event, 1)
				ch <- Event{Seq: 1, Kind: "ready", Redacted: true}
				go func() {
					<-sCtx.Done()
					close(ch)
					close(subCanceled)
				}()
				return ch, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	fatalErr := errors.New("synthetic windows fatal accept")
	triggerFatal := make(chan struct{})
	var accepts atomic.Int32
	srv.acceptFn = func(p, ce, se windows.Handle) (bool, error) {
		if accepts.Add(1) <= 2 {
			return srv.acceptOne(p, ce, se)
		}
		<-triggerFatal
		return false, fatalErr
	}
	if err := srv.Listen(ctx); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	serveErrCh := make(chan error, 1)
	go func() { serveErrCh <- srv.Serve(ctx) }()

	idleCli, err := Dial(ctx, pipe)
	if err != nil {
		t.Fatalf("Dial idle: %v", err)
	}
	defer func() { _ = idleCli.Close() }()
	sub, err := idleCli.Subscribe(ctx, SubscribeRequest{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close() }()
	if msg := <-sub.Messages(); msg.Event == nil || msg.Event.Seq != 1 {
		close(triggerFatal)
		t.Fatalf("expected initial ready event, got %+v", msg)
	}
	close(triggerFatal)

	select {
	case sErr := <-serveErrCh:
		if !errors.Is(sErr, fatalErr) {
			t.Fatalf("Serve err = %v, want %v", sErr, fatalErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Windows Serve hung on fatal accept error")
	}
	select {
	case <-subCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("Windows subscribe handler ctx not canceled on fatal accept error")
	}
	if _, err := idleCli.Ping(ctx); err == nil {
		t.Fatal("expected idle Windows client connection closed on fatal accept error")
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("srv.Close after fatal accept: %v", err)
	}
}
