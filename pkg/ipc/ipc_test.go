//go:build unix

package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type fakeHandler struct {
	mu          sync.Mutex
	pingCalls   atomic.Int32
	pingFn      func(ctx context.Context) (PingResult, error)
	lastProbe   ProbeRequest
	lastCancel  CancelTurnRequest
	subscribeFn func(ctx context.Context, req SubscribeRequest) (<-chan Event, error)
}

type fakeTurnHandler struct {
	*fakeHandler
	runTurnFn func(ctx context.Context, req RunTurnRequest) (RunTurnResult, error)
}

func (f *fakeTurnHandler) RunTurn(ctx context.Context, req RunTurnRequest) (RunTurnResult, error) {
	if f.runTurnFn != nil {
		return f.runTurnFn(ctx, req)
	}
	return RunTurnResult{
		TurnID:          "turn-1",
		SessionID:       "sess-1",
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

func (f *fakeHandler) Ping(ctx context.Context) (PingResult, error) {
	f.pingCalls.Add(1)
	if f.pingFn != nil {
		return f.pingFn(ctx)
	}
	return PingResult{
		OK:        true,
		Version:   "1.0.0-test",
		PID:       os.Getpid(),
		Timestamp: 123456789,
	}, nil
}

func (f *fakeHandler) ListServers(context.Context) (PSResult, error) {
	return PSResult{
		Accounts: []AccountSummary{{
			AccountID:  "acct-1",
			Provider:   "codex",
			Generation: 2,
			AuthState:  "logged_in",
			Mode:       "isolated",
		}},
		Servers: []ServerSummary{{
			ServerID:       "srv-1",
			Dialect:        "codexapp",
			Provider:       "codex",
			AccountID:      "acct-1",
			IsolationScope: "isolated",
			State:          "ready",
			PID:            4242,
			PGID:           4242,
		}},
		ActiveLeases:     1,
		PendingApprovals: 2,
	}, nil
}

func (f *fakeHandler) ProbeAccount(_ context.Context, req ProbeRequest) (ProbeResult, error) {
	f.mu.Lock()
	f.lastProbe = req
	f.mu.Unlock()
	bp := int64(8500)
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

func (f *fakeHandler) CancelTurn(_ context.Context, req CancelTurnRequest) (CancelTurnResult, error) {
	f.mu.Lock()
	f.lastCancel = req
	f.mu.Unlock()
	return CancelTurnResult{TurnID: req.TurnID, Cancelled: true}, nil
}

func (f *fakeHandler) Subscribe(ctx context.Context, req SubscribeRequest) (<-chan Event, error) {
	if f.subscribeFn != nil {
		return f.subscribeFn(ctx, req)
	}
	ch := make(chan Event, 2)
	ch <- Event{Seq: 1, Kind: "turn.started", TurnID: req.TurnID, Level: 0, Redacted: true}
	ch <- Event{Seq: 2, Kind: "turn.completed", TurnID: req.TurnID, Level: 0, Redacted: true}
	close(ch)
	return ch, nil
}

func shortSocketPath(t *testing.T, name string) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ipc-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	p := filepath.Join(dir, name)
	if len(p) > MaxSocketPathBytes {
		t.Fatalf("test socket path %d bytes exceeds %d: %s", len(p), MaxSocketPathBytes, p)
	}
	return p
}

func startTestServer(t *testing.T, cfg ServerConfig) (*Server, context.CancelFunc) {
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

func TestRoundTripMethodsAndPermissions(t *testing.T) {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "ipcp-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	// Pre-existing 0755 directory must be rejected WITHOUT calling os.Chmod on it.
	looseDir := filepath.Join(dir, "loose")
	if err := os.MkdirAll(looseDir, 0o755); err != nil { //nolint:gosec // Intentionally loose dir mode to verify rejection without chmod.
		t.Fatalf("MkdirAll looseDir: %v", err)
	}
	if err := os.Chmod(looseDir, 0o755); err != nil { //nolint:gosec // Ensure exact 0755 regardless of umask.
		t.Fatalf("Chmod looseDir: %v", err)
	}
	looseSrv, err := NewServer(ServerConfig{
		SocketPath: filepath.Join(looseDir, "daemon.sock"),
		Handler:    &fakeHandler{},
	})
	if err != nil {
		t.Fatalf("NewServer looseDir: %v", err)
	}
	if err := looseSrv.Listen(ctx); !errors.Is(err, ErrInvalidSocketPath) {
		t.Fatalf("Listen on 0755 dir err = %v, want ErrInvalidSocketPath", err)
	}
	looseInfo, err := os.Stat(looseDir)
	if err != nil {
		t.Fatalf("stat looseDir: %v", err)
	}
	if perm := looseInfo.Mode().Perm(); perm != 0o755 {
		t.Fatalf("looseDir perm mutated to %o, want 0755 untouched", perm)
	}

	// Newly-created missing parent directory gets 0700.
	sockDir := filepath.Join(dir, "run")
	sockPath := filepath.Join(sockDir, "daemon.sock")

	h := &fakeTurnHandler{fakeHandler: &fakeHandler{}}
	startTestServer(t, ServerConfig{SocketPath: sockPath, Handler: h})

	dirInfo, err := os.Stat(sockDir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("socket dir perm = %o, want 0700", perm)
	}
	sockInfo, err := os.Lstat(sockPath)
	if err != nil {
		t.Fatalf("lstat sock: %v", err)
	}
	if perm := sockInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("socket file perm = %o, want 0600", perm)
	}

	cli, err := Dial(ctx, sockPath)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = cli.Close() }()

	pingRes, err := cli.Ping(ctx)
	if err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if !pingRes.OK || pingRes.PID != os.Getpid() {
		t.Fatalf("unexpected PingResult: %+v", pingRes)
	}

	psRes, err := cli.PS(ctx)
	if err != nil {
		t.Fatalf("PS: %v", err)
	}
	if len(psRes.Accounts) != 1 || len(psRes.Servers) != 1 || psRes.ActiveLeases != 1 || psRes.PendingApprovals != 2 {
		t.Fatalf("unexpected PSResult: %+v", psRes)
	}

	probeRes, err := cli.Probe(ctx, ProbeRequest{AccountID: "acct-1", Provider: "codex", Cached: true})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if len(probeRes.Observations) != 1 || probeRes.Observations[0].RemainingBP == nil || *probeRes.Observations[0].RemainingBP != 8500 {
		t.Fatalf("unexpected ProbeResult: %+v", probeRes)
	}

	turnRes, err := cli.RunTurn(ctx, RunTurnRequest{Provider: "agy", Prompt: "hello"})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if turnRes.TurnID != "turn-1" || turnRes.State != "completed" || turnRes.Summary != "ok:hello" {
		t.Fatalf("unexpected RunTurnResult: %+v", turnRes)
	}

	cancelRes, err := cli.CancelTurn(ctx, "turn-99")
	if err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}
	if cancelRes.TurnID != "turn-99" || !cancelRes.Cancelled {
		t.Fatalf("unexpected CancelTurnResult: %+v", cancelRes)
	}

	sub, err := cli.Subscribe(ctx, SubscribeRequest{TurnID: "turn-99"})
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

func TestSocketPathValidationSymlinksAndStaleRecovery(t *testing.T) {
	ctx := context.Background()
	h := &fakeHandler{}

	// 1. > 103 bytes rejected.
	longDir, err := os.MkdirTemp("", "ipc-long-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(longDir) })
	need := (MaxSocketPathBytes + 1) - len(longDir) - 1
	tooLong := filepath.Join(longDir, strings.Repeat("a", need))
	if _, err := NewServer(ServerConfig{SocketPath: tooLong, Handler: h}); !errors.Is(err, ErrSocketPathTooLong) {
		t.Fatalf("NewServer >103B err = %v, want ErrSocketPathTooLong", err)
	}

	// 2. Symlink socket path rejected.
	baseDir, err := os.MkdirTemp("", "ipcs-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(baseDir) })
	symSock := filepath.Join(baseDir, "link.sock")
	if err := os.Symlink(filepath.Join(baseDir, "target.sock"), symSock); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	srvSym, err := NewServer(ServerConfig{SocketPath: symSock, Handler: h})
	if err != nil {
		t.Fatalf("NewServer symlink: %v", err)
	}
	if err := srvSym.Listen(ctx); !errors.Is(err, ErrSymlinkSocket) {
		t.Fatalf("Listen symlink err = %v, want ErrSymlinkSocket", err)
	}

	// 3. Existing non-socket regular file rejected and preserved.
	regPath := filepath.Join(baseDir, "regular.sock")
	if err := os.WriteFile(regPath, []byte("keep"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	srvReg, err := NewServer(ServerConfig{SocketPath: regPath, Handler: h})
	if err != nil {
		t.Fatalf("NewServer regular: %v", err)
	}
	if err := srvReg.Listen(ctx); !errors.Is(err, ErrNotSocket) {
		t.Fatalf("Listen regular file err = %v, want ErrNotSocket", err)
	}
	if b, err := os.ReadFile(regPath); err != nil || string(b) != "keep" { //nolint:gosec // Test verifies regular file is untouched.
		t.Fatalf("regular file altered/removed: b=%q err=%v", string(b), err)
	}

	// 4. Stale dead socket recovered; live socket refused.
	stalePath := filepath.Join(baseDir, "s.sock")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: stalePath, Net: "unix"})
	if err != nil {
		t.Fatalf("ListenUnix stale setup: %v", err)
	}
	ln.SetUnlinkOnClose(false)
	_ = ln.Close()

	startTestServer(t, ServerConfig{SocketPath: stalePath, Handler: h})

	// Second server against live socket must refuse with ErrSocketInUse.
	srvLive, err := NewServer(ServerConfig{SocketPath: stalePath, Handler: h})
	if err != nil {
		t.Fatalf("NewServer live: %v", err)
	}
	if err := srvLive.Listen(ctx); !errors.Is(err, ErrSocketInUse) {
		t.Fatalf("Listen live socket err = %v, want ErrSocketInUse", err)
	}
}

func TestPeerUIDMismatchAndOversizedFrameReject(t *testing.T) {
	ctx := context.Background()
	h := &fakeHandler{}

	// 1. Peer UID mismatch rejected before reading payload.
	sockPeer := shortSocketPath(t, "peer.sock")
	srvPeer, err := NewServer(ServerConfig{SocketPath: sockPeer, Handler: h})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srvPeer.verifyPeer = func(*net.UnixConn) error { return ErrPeerUIDMismatch }
	srvCtx, cancel := context.WithCancel(ctx)
	if err := srvPeer.Listen(srvCtx); err != nil {
		cancel()
		t.Fatalf("Listen: %v", err)
	}
	srvDone := make(chan error, 1)
	go func() { srvDone <- srvPeer.Serve(srvCtx) }()
	t.Cleanup(func() {
		cancel()
		_ = srvPeer.Close()
		if err := <-srvDone; err != nil {
			t.Errorf("srvPeer.Serve: %v", err)
		}
	})

	cliPeer, err := Dial(ctx, sockPeer)
	if err != nil {
		t.Fatalf("Dial peer test: %v", err)
	}
	defer func() { _ = cliPeer.Close() }()
	if _, err := cliPeer.Ping(ctx); err == nil {
		t.Fatalf("expected Ping error on rejected peer UID")
	}
	if h.pingCalls.Load() != 0 {
		t.Fatalf("expected handler Ping not called on peer UID mismatch, got %d", h.pingCalls.Load())
	}
	if err := checkPeerUID(uint32(os.Geteuid() + 1)); !errors.Is(err, ErrPeerUIDMismatch) { //nolint:gosec // Test-only UID+1 comparison.
		t.Fatalf("checkPeerUID mismatch err = %v, want ErrPeerUIDMismatch", err)
	}

	// 2. Oversized frame rejected.
	sockFrame := shortSocketPath(t, "frame.sock")
	startTestServer(t, ServerConfig{
		SocketPath:    sockFrame,
		Handler:       h,
		MaxFrameBytes: 128,
	})
	rawConn, err := net.Dial("unix", sockFrame)
	if err != nil {
		t.Fatalf("Dial unix: %v", err)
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
}

func TestSlowSubscriberIsolationAndLagNotice(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu   sync.Mutex
		subs []chan Event
	)
	h := &fakeHandler{
		subscribeFn: func(sCtx context.Context, _ SubscribeRequest) (<-chan Event, error) {
			ch := make(chan Event, 512)
			mu.Lock()
			subs = append(subs, ch)
			mu.Unlock()
			go func() {
				<-sCtx.Done()
			}()
			return ch, nil
		},
	}

	sockPath := shortSocketPath(t, "sub.sock")
	startTestServer(t, ServerConfig{
		SocketPath:      sockPath,
		Handler:         h,
		SubscribeBuffer: 16,
	})

	// Slow raw UDS subscriber: sends subscribe request and deliberately pauses reading
	// so kernel UDS send buffer + server outbox (cap 16) fill up.
	slowConn, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("Dial slowConn: %v", err)
	}
	defer func() { _ = slowConn.Close() }()
	if err := writeNDJSONFrame(slowConn, Request{ID: "slow", Method: MethodEventsSubscribe}); err != nil {
		t.Fatalf("write slow subscribe: %v", err)
	}

	// Fast client subscriber via ipc.Client, actively draining in a goroutine.
	fastCli, err := Dial(ctx, sockPath)
	if err != nil {
		t.Fatalf("Dial fastCli: %v", err)
	}
	defer func() { _ = fastCli.Close() }()
	fastSub, err := fastCli.Subscribe(ctx, SubscribeRequest{})
	if err != nil {
		t.Fatalf("fastCli.Subscribe: %v", err)
	}
	defer func() { _ = fastSub.Close() }()

	type fastResult struct {
		count  int
		lagged *LagNotice
	}
	fastProgress := make(chan int64, 300)
	fastDone := make(chan fastResult, 1)
	go func() {
		var r fastResult
		for msg := range fastSub.Messages() {
			if msg.Lagged != nil && r.lagged == nil {
				r.lagged = msg.Lagged
			}
			if msg.Event != nil {
				r.count++
				fastProgress <- msg.Event.Seq
			}
		}
		fastDone <- r
	}()

	// Wait until both subscriptions are registered.
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(subs)
		mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 2 subscriptions, got %d", n)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Stream 200 x 4 KiB events (~800 KiB > kernel UDS buffer + outbox) in small
	// batches paced by fastCli so fastCli never overflows while slowConn blocks.
	payload, _ := json.Marshal(map[string]string{"pad": strings.Repeat("p", 4096)})
	const totalEvents = 200
	mu.Lock()
	targets := append([]chan Event(nil), subs...)
	mu.Unlock()
	for i := 1; i <= totalEvents; i++ {
		ev := Event{Seq: int64(i), Kind: "msg.delta", Payload: payload, Redacted: true}
		for _, ch := range targets {
			ch <- ev
		}
		if i%8 == 0 {
			for got := int64(0); got < int64(i); {
				select {
				case got = <-fastProgress:
				case <-time.After(2 * time.Second):
					t.Fatalf("fast subscriber stalled at seq %d/%d", got, i)
				}
			}
		}
	}
	for _, ch := range targets {
		close(ch)
	}

	// Fast subscriber must receive all 200 events cleanly with zero lag.
	fastRes := <-fastDone
	if fastRes.lagged != nil {
		t.Fatalf("fast subscriber unexpectedly lagged: %+v", fastRes.lagged)
	}
	if fastRes.count != totalEvents {
		t.Fatalf("fast subscriber received %d events, want %d", fastRes.count, totalEvents)
	}

	// Slow subscriber drains and must observe a LagNotice.
	slowFramer := NewFramer(slowConn, DefaultMaxFrameBytes, DefaultMaxJSONDepth)
	var sawLag bool
	for {
		raw, err := slowFramer.ReadFrame()
		if err != nil {
			break
		}
		var resp Response
		if err := json.Unmarshal(raw, &resp); err != nil {
			t.Fatalf("unmarshal slow frame: %v", err)
		}
		if resp.Lagged != nil && resp.Lagged.Dropped > 0 {
			sawLag = true
		}
		if resp.Done {
			break
		}
	}
	if !sawLag {
		t.Fatalf("expected slow subscriber to receive LagNotice after buffer overflow")
	}
}

func TestSubscribeCancelAndSocketPathBoundary(t *testing.T) {
	ctx := context.Background()
	h := &fakeHandler{}

	// Exact 103-byte socket path is accepted; 104-byte is rejected.
	longDir, err := os.MkdirTemp("", "ipc-103-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(longDir) })
	exactNeed := MaxSocketPathBytes - len(longDir) - 1
	exactPath := filepath.Join(longDir, strings.Repeat("b", exactNeed))
	if _, err := NewServer(ServerConfig{SocketPath: exactPath, Handler: h}); err != nil {
		t.Fatalf("NewServer exact 103B err = %v, want nil", err)
	}

	// Symlink parent directory rejected.
	realDir := filepath.Join(longDir, "real")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	symDir := filepath.Join(longDir, "symdir")
	if err := os.Symlink(realDir, symDir); err != nil {
		t.Fatalf("Symlink dir: %v", err)
	}
	srvSymDir, err := NewServer(ServerConfig{SocketPath: filepath.Join(symDir, "s.sock"), Handler: h})
	if err != nil {
		t.Fatalf("NewServer symdir: %v", err)
	}
	if err := srvSymDir.Listen(ctx); !errors.Is(err, ErrSymlinkSocket) {
		t.Fatalf("Listen symlink parent dir err = %v, want ErrSymlinkSocket", err)
	}

	// Mid-stream sub.Close() cancels handler subscription context cleanly.
	canceledCh := make(chan struct{})
	hCancel := &fakeHandler{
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
	}
	sockPath := shortSocketPath(t, "cancel.sock")
	startTestServer(t, ServerConfig{SocketPath: sockPath, Handler: hCancel})

	cli, err := Dial(ctx, sockPath)
	if err != nil {
		t.Fatalf("Dial: %v", err)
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
		t.Fatalf("timed out waiting for server subscription context cancellation")
	}
}

func TestClientCallUnblockedByConcurrentClose(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	h := &fakeHandler{
		pingFn: func(ctx context.Context) (PingResult, error) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return PingResult{OK: true}, nil
		},
	}
	sockPath := shortSocketPath(t, "stalled.sock")
	startTestServer(t, ServerConfig{SocketPath: sockPath, Handler: h})

	cli, err := Dial(context.Background(), sockPath)
	if err != nil {
		t.Fatalf("Dial: %v", err)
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
	go func() {
		closeDone <- cli.Close()
	}()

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

func TestServerCloseWhileDrainingPreservesReplacementSocket(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	h1 := &fakeHandler{
		pingFn: func(context.Context) (PingResult, error) {
			close(entered)
			<-release
			return PingResult{OK: true, Version: "old"}, nil
		},
	}
	sockPath := shortSocketPath(t, "replace.sock")

	srv1, err := NewServer(ServerConfig{SocketPath: sockPath, Handler: h1})
	if err != nil {
		t.Fatalf("NewServer srv1: %v", err)
	}
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	if err := srv1.Listen(ctx1); err != nil {
		t.Fatalf("srv1.Listen: %v", err)
	}
	serve1Done := make(chan error, 1)
	go func() { serve1Done <- srv1.Serve(ctx1) }()

	cli1, err := Dial(context.Background(), sockPath)
	if err != nil {
		t.Fatalf("Dial srv1: %v", err)
	}
	defer func() { _ = cli1.Close() }()

	cli1Done := make(chan error, 1)
	go func() {
		_, pErr := cli1.Ping(context.Background())
		cli1Done <- pErr
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for srv1 handler entry")
	}

	// Close srv1 while its handler is still draining; ln.Close() unlinks socket immediately.
	srv1CloseDone := make(chan error, 1)
	go func() { srv1CloseDone <- srv1.Close() }()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, statErr := os.Lstat(sockPath); errors.Is(statErr, os.ErrNotExist) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for srv1 listener unlink")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Bind replacement server srv2 at the exact same socket path while srv1 drains.
	h2 := &fakeHandler{}
	startTestServer(t, ServerConfig{SocketPath: sockPath, Handler: h2})

	// Allow srv1's draining handler and Close() to finish.
	releaseOnce.Do(func() { close(release) })
	select {
	case cErr := <-srv1CloseDone:
		if cErr != nil {
			t.Fatalf("srv1.Close() err: %v", cErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for srv1.Close()")
	}
	if sErr := <-serve1Done; sErr != nil {
		t.Fatalf("srv1.Serve err: %v", sErr)
	}
	pErr := <-cli1Done
	_ = pErr

	// Replacement server socket must remain intact and answer Ping.
	cli2, err := Dial(context.Background(), sockPath)
	if err != nil {
		t.Fatalf("Dial replacement srv2 after srv1 drained: %v", err)
	}
	defer func() { _ = cli2.Close() }()
	res, err := cli2.Ping(context.Background())
	if err != nil || !res.OK {
		t.Fatalf("Ping replacement srv2 = (%+v, %v), want OK", res, err)
	}
}

func TestTurnRunDisconnectAndConnReuse(t *testing.T) {
	ctx := context.Background()

	// (a) Client closes conn mid-RunTurn -> handler observes ctx.Err() != nil.
	entered := make(chan struct{})
	sawCancel := make(chan error, 1)
	hCancel := &fakeTurnHandler{
		fakeHandler: &fakeHandler{},
		runTurnFn: func(tCtx context.Context, _ RunTurnRequest) (RunTurnResult, error) {
			close(entered)
			<-tCtx.Done()
			sawCancel <- tCtx.Err()
			return RunTurnResult{}, tCtx.Err()
		},
	}
	sockCancel := shortSocketPath(t, "tr-cancel.sock")
	startTestServer(t, ServerConfig{SocketPath: sockCancel, Handler: hCancel})

	cliCancel, err := Dial(ctx, sockCancel)
	if err != nil {
		t.Fatalf("Dial cancel: %v", err)
	}
	runErrCh := make(chan error, 1)
	go func() {
		_, rErr := cliCancel.RunTurn(context.Background(), RunTurnRequest{Provider: "agy", Prompt: "wait"})
		runErrCh <- rErr
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RunTurn entry")
	}
	if err := cliCancel.Close(); err != nil {
		t.Fatalf("cliCancel.Close: %v", err)
	}
	select {
	case err := <-sawCancel:
		if err == nil {
			t.Fatal("expected non-nil handler ctx.Err() after client disconnect")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RunTurn context cancellation on disconnect")
	}
	select {
	case rErr := <-runErrCh:
		if rErr == nil {
			t.Fatal("expected client RunTurn error after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for client RunTurn to unblock")
	}

	// (b) Normal RunTurn completes on reused client conn -> follow-up Ping succeeds.
	pipeEntered := make(chan struct{})
	pipeRelease := make(chan struct{})
	var pipeReleaseOnce sync.Once
	t.Cleanup(func() { pipeReleaseOnce.Do(func() { close(pipeRelease) }) })
	var turnCalls atomic.Int32
	hReuse := &fakeTurnHandler{
		fakeHandler: &fakeHandler{},
		runTurnFn: func(tCtx context.Context, req RunTurnRequest) (RunTurnResult, error) {
			if turnCalls.Add(1) == 2 {
				close(pipeEntered)
				select {
				case <-pipeRelease:
				case <-tCtx.Done():
					return RunTurnResult{}, tCtx.Err()
				}
			}
			return RunTurnResult{TurnID: "turn-ok", SessionID: "sess-1", State: "completed", Summary: req.Prompt}, nil
		},
	}
	sockReuse := shortSocketPath(t, "tr-reuse.sock")
	startTestServer(t, ServerConfig{SocketPath: sockReuse, Handler: hReuse})

	cliReuse, err := Dial(ctx, sockReuse)
	if err != nil {
		t.Fatalf("Dial reuse: %v", err)
	}
	defer func() { _ = cliReuse.Close() }()
	tr, err := cliReuse.RunTurn(ctx, RunTurnRequest{Provider: "agy", Prompt: "hello"})
	if err != nil || tr.Summary != "hello" {
		t.Fatalf("RunTurn reuse = (%+v, %v)", tr, err)
	}
	pr, err := cliReuse.Ping(ctx)
	if err != nil || !pr.OK {
		t.Fatalf("follow-up Ping on reused conn = (%+v, %v)", pr, err)
	}

	// (c) Pipelined Ping frame arriving mid-RunTurn must not cancel RunTurn or lose bytes.
	rawConn, err := net.Dial("unix", sockReuse)
	if err != nil {
		t.Fatalf("net.Dial reuse: %v", err)
	}
	defer func() { _ = rawConn.Close() }()
	params, _ := json.Marshal(RunTurnRequest{Provider: "agy", Prompt: "pipelined"})
	if err := writeNDJSONFrame(rawConn, Request{ID: "t1", Method: MethodTurnRun, Params: params}); err != nil {
		t.Fatalf("write pipelined turn.run: %v", err)
	}
	select {
	case <-pipeEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for pipelined RunTurn entry")
	}
	if err := writeNDJSONFrame(rawConn, Request{ID: "p1", Method: MethodPing}); err != nil {
		t.Fatalf("write pipelined ping: %v", err)
	}
	time.Sleep(25 * time.Millisecond)
	pipeReleaseOnce.Do(func() { close(pipeRelease) })

	framer := NewFramer(rawConn, DefaultMaxFrameBytes, DefaultMaxJSONDepth)
	raw1, err := framer.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame turn.run: %v", err)
	}
	var resp1 Response
	if err := json.Unmarshal(raw1, &resp1); err != nil {
		t.Fatalf("unmarshal resp1: %v", err)
	}
	if resp1.ID != "t1" || resp1.Error != nil {
		t.Fatalf("pipelined turn.run resp = %+v, want id=t1 ok", resp1)
	}
	raw2, err := framer.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame ping: %v", err)
	}
	var resp2 Response
	if err := json.Unmarshal(raw2, &resp2); err != nil {
		t.Fatalf("unmarshal resp2: %v", err)
	}
	if resp2.ID != "p1" || resp2.Error != nil {
		t.Fatalf("pipelined ping resp = %+v, want id=p1 ok", resp2)
	}
}

func TestTurnRunPipelinedBytesThenDisconnectCancels(t *testing.T) {
	entered := make(chan struct{})
	canceled := make(chan error, 1)
	var enterOnce sync.Once
	var cancelOnce sync.Once
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	h := &fakeTurnHandler{
		fakeHandler: &fakeHandler{},
		runTurnFn: func(tCtx context.Context, _ RunTurnRequest) (RunTurnResult, error) {
			enterOnce.Do(func() { close(entered) })
			select {
			case <-tCtx.Done():
				cancelOnce.Do(func() { canceled <- tCtx.Err() })
				return RunTurnResult{}, tCtx.Err()
			case <-release:
				return RunTurnResult{State: "completed"}, nil
			}
		},
	}

	sockPath := shortSocketPath(t, "tr-pipe-disc.sock")
	startTestServer(t, ServerConfig{SocketPath: sockPath, Handler: h})

	rawConn, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("net.Dial: %v", err)
	}
	params, _ := json.Marshal(RunTurnRequest{Provider: "agy", Prompt: "blocked"})
	if err := writeNDJSONFrame(rawConn, Request{ID: "t-pipe", Method: MethodTurnRun, Params: params}); err != nil {
		_ = rawConn.Close()
		t.Fatalf("write turn.run: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		_ = rawConn.Close()
		t.Fatal("timed out waiting for RunTurn entry")
	}

	// Pipeline a runtime.ping frame while turn.run is blocked; must NOT cancel turn.run.
	if err := writeNDJSONFrame(rawConn, Request{ID: "p-pipe", Method: MethodPing}); err != nil {
		_ = rawConn.Close()
		t.Fatalf("write pipelined ping: %v", err)
	}
	select {
	case cErr := <-canceled:
		_ = rawConn.Close()
		t.Fatalf("pipelined ping prematurely canceled RunTurn: %v", cErr)
	case <-time.After(40 * time.Millisecond):
	}

	// Now close client conn while the pipelined ping bytes are still unread in kernel buffer.
	if err := rawConn.Close(); err != nil {
		t.Fatalf("rawConn.Close: %v", err)
	}
	select {
	case cErr := <-canceled:
		if cErr == nil {
			t.Fatal("expected non-nil ctx.Err() after pipelined disconnect")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RunTurn cancel after pipelined bytes + disconnect")
	}
}

func TestUnaryCallInvalidatesConnOnDeadlineAndIDMismatch(t *testing.T) {
	// (a) Read deadline expiry invalidates conn so late response cannot bleed into next RPC,
	// while keeping active subscriptions tracked for cli.Close().
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	hSlow := &fakeHandler{
		pingFn: func(pCtx context.Context) (PingResult, error) {
			close(entered)
			select {
			case <-release:
			case <-pCtx.Done():
			}
			return PingResult{OK: true, Version: "late"}, nil
		},
		subscribeFn: func(sCtx context.Context, _ SubscribeRequest) (<-chan Event, error) {
			ch := make(chan Event)
			go func() {
				<-sCtx.Done()
				close(ch)
			}()
			return ch, nil
		},
	}
	sockSlow := shortSocketPath(t, "dl.sock")
	startTestServer(t, ServerConfig{SocketPath: sockSlow, Handler: hSlow})

	cli, err := Dial(context.Background(), sockSlow, WithDialTimeout(2*time.Second), WithMaxFrameBytes(64<<10), WithMaxJSONDepth(16))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	sub, err := cli.Subscribe(context.Background(), SubscribeRequest{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	dlCtx, dlCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer dlCancel()
	if _, err := cli.Ping(dlCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed-out Ping err = %v, want context.DeadlineExceeded", err)
	}
	<-entered
	releaseOnce.Do(func() { close(release) })
	if _, err := cli.Ping(context.Background()); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("follow-up Ping after deadline expiry err = %v, want ErrClientClosed", err)
	}
	if err := cli.Close(); err != nil {
		t.Fatalf("cli.Close: %v", err)
	}
	select {
	case _, ok := <-sub.Messages():
		if ok {
			t.Fatal("expected subscription channel closed after cli.Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscription was not closed by cli.Close after unary invalidation")
	}

	// (b) Mismatched response ID, invalid JSON, and RPCError.
	for _, tc := range []struct {
		name      string
		reply     string
		wantErr   error
		wantClose bool
	}{
		{name: "mismatch_id", reply: `{"id":"999","result":{"ok":true}}` + "\n", wantErr: ErrResponseIDMismatch, wantClose: true},
		{name: "invalid_json", reply: "{bad}\n", wantErr: ErrInvalidJSON, wantClose: true},
		{name: "rpc_error", reply: `{"id":"1","error":{"code":"boom","message":"nope"}}` + "\n", wantClose: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sock := shortSocketPath(t, tc.name+".sock")
			ln, lErr := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
			if lErr != nil {
				t.Fatalf("ListenUnix: %v", lErr)
			}
			ln.SetUnlinkOnClose(true)
			t.Cleanup(func() { _ = ln.Close() })
			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				c, aErr := ln.AcceptUnix()
				if aErr != nil {
					return
				}
				defer func() { _ = c.Close() }()
				fr := NewFramer(c, 4096, 8)
				_, _ = fr.ReadFrame()
				_, _ = c.Write([]byte(tc.reply))
				_, _ = fr.ReadFrame()
			}()

			cl, dErr := Dial(context.Background(), sock)
			if dErr != nil {
				t.Fatalf("Dial: %v", dErr)
			}
			defer func() { _ = cl.Close() }()

			_, pErr := cl.Ping(context.Background())
			if tc.wantErr != nil {
				if !errors.Is(pErr, tc.wantErr) {
					t.Fatalf("Ping err = %v, want %v", pErr, tc.wantErr)
				}
			} else {
				var rpcErr *RPCError
				if !errors.As(pErr, &rpcErr) || rpcErr.Code != "boom" {
					t.Fatalf("Ping err = %v, want RPCError(boom)", pErr)
				}
			}
			if tc.wantClose {
				if _, err := cl.Ping(context.Background()); !errors.Is(err, ErrClientClosed) {
					t.Fatalf("expected invalidated conn (ErrClientClosed), got %v", err)
				}
			}
			_ = cl.Close()
			<-srvDone
		})
	}
}

func TestServerFatalAcceptCancelsAndClosesActiveConns(t *testing.T) {
	subCanceled := make(chan struct{})
	h := &fakeHandler{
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
	}

	sock := shortSocketPath(t, "fatal.sock")
	srv, err := NewServer(ServerConfig{SocketPath: sock, Handler: h})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if srv.Addr() != sock {
		t.Fatalf("Addr() = %q, want %q", srv.Addr(), sock)
	}

	fatalErr := errors.New("synthetic fatal accept failure")
	triggerFatal := make(chan struct{})
	var accepts atomic.Int32
	srv.acceptConn = func(ln *net.UnixListener) (*net.UnixConn, error) {
		if accepts.Add(1) <= 2 {
			return ln.AcceptUnix()
		}
		<-triggerFatal
		return nil, fatalErr
	}

	ctx := context.Background()
	if err := srv.Listen(ctx); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	serveErrCh := make(chan error, 1)
	go func() { serveErrCh <- srv.Serve(ctx) }()

	// Client 1 stays completely idle; client 2 holds an active subscription.
	idleCli, err := Dial(ctx, sock)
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
		t.Fatal("Serve hung on fatal accept error waiting for active connections")
	}

	select {
	case <-subCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("subscribe handler context was not canceled on fatal accept error")
	}

	if _, err := idleCli.Ping(ctx); err == nil {
		t.Fatal("expected idle client connection closed on fatal accept error")
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("srv.Close after fatal accept: %v", err)
	}
}

func TestIPCErrorPathsAndCoverage(t *testing.T) {
	ctx := context.Background()
	base, err := os.MkdirTemp("", "ipccov-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })

	// CheckServerSocket on missing dir is read-only (does not create dir).
	missingDir := filepath.Join(base, "absent")
	if err := CheckServerSocket(ctx, filepath.Join(missingDir, "d.sock")); err != nil {
		t.Fatalf("CheckServerSocket absent dir: %v", err)
	}
	if _, statErr := os.Stat(missingDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("CheckServerSocket mutated filesystem: %v", statErr)
	}

	// Dial validation errors: symlink, regular file, missing socket.
	symSock := filepath.Join(base, "sym.sock")
	if err := os.Symlink(filepath.Join(base, "tgt.sock"), symSock); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if _, err := Dial(ctx, symSock); !errors.Is(err, ErrSymlinkSocket) {
		t.Fatalf("Dial symlink err = %v", err)
	}
	regSock := filepath.Join(base, "reg.sock")
	if err := os.WriteFile(regSock, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := Dial(ctx, regSock); !errors.Is(err, ErrNotSocket) {
		t.Fatalf("Dial regular err = %v", err)
	}
	if _, err := Dial(ctx, filepath.Join(base, "missing.sock")); err == nil {
		t.Fatal("expected Dial missing socket error")
	}

	// ListenAndServe + CheckServerSocket on live socket + invalid RPC dispatches.
	sock := filepath.Join(base, "run", "live.sock")
	h := &fakeTurnHandler{fakeHandler: &fakeHandler{
		subscribeFn: func(_ context.Context, req SubscribeRequest) (<-chan Event, error) {
			if req.TurnID == "fail-sub" {
				return nil, errors.New("sub denied")
			}
			ch := make(chan Event)
			close(ch)
			return ch, nil
		},
	}}
	srv, err := NewServer(ServerConfig{SocketPath: sock, Handler: h})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	sCtx, sCancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe(sCtx) }()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, sErr := os.Lstat(sock); sErr == nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := CheckServerSocket(ctx, sock); !errors.Is(err, ErrSocketInUse) {
		t.Fatalf("CheckServerSocket live err = %v, want ErrSocketInUse", err)
	}

	cli, err := Dial(ctx, sock)
	if err != nil {
		t.Fatalf("Dial live: %v", err)
	}
	// Invalid calls via Client.
	if _, err := cli.CancelTurn(ctx, "   "); err == nil {
		t.Fatal("expected empty turn_id error")
	}
	if _, err := cli.RunTurn(ctx, RunTurnRequest{Prompt: "   "}); err == nil {
		t.Fatal("expected empty prompt error")
	}
	var rpcErr *RPCError
	subFail, err := cli.Subscribe(ctx, SubscribeRequest{TurnID: "fail-sub"})
	if err != nil {
		t.Fatalf("Subscribe fail-sub dial: %v", err)
	}
	for range subFail.Messages() {
	}
	if !errors.As(subFail.Err(), &rpcErr) || rpcErr.Code != "subscribe_failed" {
		t.Fatalf("expected subscribe_failed RPCError, got %v", subFail.Err())
	}
	_ = subFail.Close()

	// Unknown method & invalid params over raw conn.
	raw, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("net.Dial: %v", err)
	}
	fr := NewFramer(raw, 4096, 8)
	for _, line := range []string{
		`{"id":"1","method":"unknown.op"}`,
		`{"id":"2","method":"runtime.probe","params":"bad"}`,
		`{"id":"3","method":"turn.cancel","params":"bad"}`,
		`{"id":"4","method":"turn.run","params":"bad"}`,
	} {
		_, _ = raw.Write([]byte(line + "\n"))
		respRaw, rErr := fr.ReadFrame()
		if rErr != nil {
			t.Fatalf("ReadFrame %s: %v", line, rErr)
		}
		var resp Response
		if jErr := json.Unmarshal(respRaw, &resp); jErr != nil || resp.Error == nil {
			t.Fatalf("expected RPC error for %s, got %s err=%v", line, respRaw, jErr)
		}
	}
	_ = raw.Close()

	// Invalid JSON frame and invalid subscribe params close server handler cleanly.
	rawBad, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("net.Dial bad: %v", err)
	}
	_, _ = rawBad.Write([]byte(`{"id":"5","method":"events.subscribe","params":"bad"}` + "\n"))
	respRaw, _ := NewFramer(rawBad, 4096, 8).ReadFrame()
	if !strings.Contains(string(respRaw), "invalid_params") {
		t.Fatalf("expected invalid_params for subscribe, got %s", respRaw)
	}
	_ = rawBad.Close()

	// Subscribe after Client.Close returns ErrClientClosed.
	_ = cli.Close()
	if _, err := cli.Subscribe(ctx, SubscribeRequest{}); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("Subscribe after Close err = %v, want ErrClientClosed", err)
	}

	sCancel()
	if err := <-done; err != nil {
		t.Fatalf("ListenAndServe err = %v", err)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("srv.Close: %v", err)
	}
}

func TestRunTurnLargeHTMLPayloadUnderDefaultFrameLimit(t *testing.T) {
	var b strings.Builder
	for i := 0; i < 12000; i++ {
		_, _ = fmt.Fprintf(&b, "<tr><td>%05d</td></tr>", i)
	}
	htmlTable := b.String()
	summary := htmlTable[:64*1024]

	sock := shortSocketPath(t, "html.sock")
	h := &fakeTurnHandler{
		runTurnFn: func(_ context.Context, _ RunTurnRequest) (RunTurnResult, error) {
			return RunTurnResult{
				TurnID:       "t-html",
				SessionID:    "s-html",
				State:        "completed",
				Summary:      summary,
				OutputSource: "delta_only",
				Result: RunTurnOutcome{
					Status:           "completed",
					Summary:          summary,
					SummaryTruncated: true,
					Output:           htmlTable,
					OutputSource:     "delta_only",
					OutputBytes:      int64(len(htmlTable)),
				},
			}, nil
		},
	}
	startTestServer(t, ServerConfig{SocketPath: sock, Handler: h})

	cli, err := Dial(context.Background(), sock)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = cli.Close() }()

	res, err := cli.RunTurn(context.Background(), RunTurnRequest{Prompt: "table"})
	if err != nil {
		t.Fatalf("RunTurn large HTML err = %v", err)
	}
	if res.Result.Output != htmlTable || res.Summary != summary || res.Result.Summary != summary {
		t.Fatalf("large HTML roundtrip mismatch: out=%d sum=%d rsum=%d", len(res.Result.Output), len(res.Summary), len(res.Result.Summary))
	}
}
