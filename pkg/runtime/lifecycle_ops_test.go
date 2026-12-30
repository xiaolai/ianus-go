package runtime

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type trackingDialect struct {
	stubDialect
	closedSessions atomic.Int64
	lastClosedSess atomic.Value
}

func (d *trackingDialect) Attach(_ context.Context, _ dialect.Transport, cb dialect.Callbacks, _ dialect.AttachOptions) (dialect.SessionClient, error) {
	d.attachCnt.Add(1)
	return &trackingClient{stubClient: stubClient{d: &d.stubDialect, cb: cb}, td: d}, nil
}

type trackingClient struct {
	stubClient
	td *trackingDialect
}

func (c *trackingClient) CloseSession(_ context.Context, nativeID string) error {
	c.td.closedSessions.Add(1)
	c.td.lastClosedSess.Store(nativeID)
	return nil
}

func TestHardeningOpenSessionEnvAndCreateFailureCleanup(t *testing.T) {
	ctx := t.Context()
	d := &trackingDialect{stubDialect: stubDialect{id: "stub-v1", provider: dialect.ProviderAgy}}
	rt := openStubRuntime(t, &d.stubDialect, 64)
	rt.registry = dialect.NewRegistry(d)
	defer func() { _ = rt.Close(context.Background()) }()

	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "a-sess", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	// Non-empty req.Env must fail closed with dialect.ErrUnsupported.
	if _, err := rt.OpenSession(ctx, OpenSessionRequest{AccountID: acct.AccountID, CWD: t.TempDir(), Env: map[string]string{"FOO": "BAR"}}); !errors.Is(err, dialect.ErrUnsupported) {
		t.Fatalf("expected dialect.ErrUnsupported for OpenSession Env, got %v", err)
	}

	// Duplicate session ID makes CreateSession fail after StartSession succeeded -> CloseSession called.
	sess, err := rt.OpenSession(ctx, OpenSessionRequest{SessionID: "dup-sess", AccountID: acct.AccountID, CWD: t.TempDir()})
	if err != nil {
		t.Fatalf("first OpenSession: %v", err)
	}
	if _, err := rt.OpenSession(ctx, OpenSessionRequest{SessionID: "dup-sess", ServerID: sess.ServerID, CWD: t.TempDir()}); err == nil {
		t.Fatal("expected duplicate session ID CreateSession error")
	}
	if d.closedSessions.Load() != 1 {
		t.Fatalf("expected best-effort CloseSession on CreateSession failure, got %d", d.closedSessions.Load())
	}

	// CloseSession cleans native session, persists SessionClosed, and evicts sessionDigests.
	if err := rt.CloseSession(ctx, sess.SessionID); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	rec, err := rt.store.GetSession(ctx, sess.SessionID)
	if err != nil || state.SessionState(rec.State) != state.SessionClosed {
		t.Fatalf("expected SessionClosed, got %+v err=%v", rec, err)
	}
	rt.mu.Lock()
	_, hasDigest := rt.sessionDigests[sess.SessionID]
	rt.mu.Unlock()
	if hasDigest {
		t.Fatal("expected sessionDigests entry evicted on CloseSession")
	}
	if err := rt.CloseSession(ctx, "missing-sess"); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound, got %v", err)
	}
}

func TestCloseSessionRepeatedDoesNotCloseSharedNativeSession(t *testing.T) {
	ctx := t.Context()
	turnStarted := make(chan struct{})
	releaseTurn := make(chan struct{})
	d := &trackingDialect{stubDialect: stubDialect{
		id:       "stub-v1",
		provider: dialect.ProviderAgy,
		onStart: func(ctx context.Context, _ dialect.StartTurnRequest, _ dialect.Callbacks) (dialect.TurnResult, error) {
			close(turnStarted)
			select {
			case <-releaseTurn:
				return dialect.TurnResult{Status: "completed", StopReason: "end_turn"}, nil
			case <-ctx.Done():
				return dialect.TurnResult{}, ctx.Err()
			}
		},
	}}
	rt := openStubRuntime(t, &d.stubDialect, 64)
	rt.registry = dialect.NewRegistry(d)
	defer func() { _ = rt.Close(context.Background()) }()

	acctOld, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "a-repeat-old", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
	})
	if err != nil {
		t.Fatalf("RegisterAccount old: %v", err)
	}
	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "a-repeat", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	srv, err := rt.StartServer(ctx, acct.AccountID, ServerOptions{CWD: t.TempDir()})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	// Seed session A under a distinct account row sharing "native-stub" so SQLite's
	// per-(provider, account, gen, native_id) index permits opening B with the same NativeID.
	sessA, err := rt.store.CreateSession(ctx, journal.SessionRecord{
		SessionID: "sess-a", ServerID: srv.ServerID, AccountID: acctOld.AccountID,
		Provider: string(account.ProviderAgy), Dialect: srv.Dialect,
		AccountGeneration: acctOld.Generation, NativeID: "native-stub",
		IsolationMode: uint8(state.IsolationIsolated), CWD: t.TempDir(),
		State: uint8(state.SessionActive),
	})
	if err != nil {
		t.Fatalf("seed sess-a: %v", err)
	}
	if err := rt.CloseSession(ctx, sessA.SessionID); err != nil {
		t.Fatalf("first CloseSession A: %v", err)
	}
	if got := d.closedSessions.Load(); got != 1 {
		t.Fatalf("closedSessions after first close A = %d, want 1", got)
	}

	// Open session B sharing the same server and nativeSession ("native-stub").
	sessB, err := rt.OpenSession(ctx, OpenSessionRequest{SessionID: "sess-b", ServerID: srv.ServerID, CWD: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenSession B: %v", err)
	}
	if sessB.NativeID != sessA.NativeID {
		t.Fatalf("expected shared nativeID, got A=%q B=%q", sessA.NativeID, sessB.NativeID)
	}
	turnDone := make(chan TurnResult, 1)
	go func() {
		res, _ := rt.RunTurn(ctx, RunTurnRequest{SessionID: sessB.SessionID, Prompt: "hi"})
		turnDone <- res
	}()
	select {
	case <-turnStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for session B turn to start")
	}

	// Repeated close of already-closed session A must skip client.CloseSession.
	if err := rt.CloseSession(ctx, sessA.SessionID); err != nil {
		t.Fatalf("second CloseSession A: %v", err)
	}
	if got := d.closedSessions.Load(); got != 1 {
		t.Fatalf("repeated CloseSession A called client.CloseSession again: count=%d, want 1", got)
	}
	close(releaseTurn)
	res := <-turnDone
	if res.Err != nil || res.State != state.TurnCompleted {
		t.Fatalf("session B turn = (%+v, %v), want completed", res, res.Err)
	}
}

func TestHardeningSkipStartupReconcileAndSubscribeFromHiSeq(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	dbPath := home + "/runtime.db"
	st, err := journal.Open(dbPath, journal.Options{})
	if err != nil {
		t.Fatalf("journal.Open: %v", err)
	}
	_, _ = st.RegisterAccountTx(ctx, journal.AccountRecord{
		AccountID: "a-skip", Provider: "agy", IsolationMode: journal.IsolationIsolated,
		ProfileDir: home + "/engines/agy/a-skip", AuthState: journal.AuthLoggedIn,
	}, nil)
	_, _ = st.UpsertServer(ctx, journal.ServerRecord{
		ServerID: "srv-skip", Dialect: "acp-v1", Provider: "agy", AccountID: "a-skip",
		IsolationScope: "isolated:a-skip", State: journal.ServerReady, PID: 999995, PGID: 999995, OSStartTime: 1,
	})
	_, _ = st.AcquireLease(ctx, journal.LeaseRecord{
		LeaseID: "lease-skip", ServerID: "srv-skip", PID: 999995, PGID: 999995,
		OSStartTime: 1, LockKey: "server:skip", Status: journal.LeaseStatusActive,
	})
	_ = st.Close()

	cfg := DefaultConfig()
	cfg.HomeDir = home
	cfg.SkipStartupReconcile = true
	rt, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	doc, err := rt.Doctor(ctx)
	if err != nil || doc.ActiveLeases == nil || len(doc.ActiveLeases) != 1 {
		t.Fatalf("expected 1 unreconciled active lease with SkipStartupReconcile, got %+v err=%v", doc.ActiveLeases, err)
	}

	// hiSeq <= afterSeq skips ReadFrom cleanly and captures future publishes.
	hist, sub, err := rt.SubscribeFrom(ctx, 100, activity.FilterAll())
	if err != nil || len(hist) != 0 {
		t.Fatalf("expected empty history for afterSeq=100, got len=%d err=%v", len(hist), err)
	}
	defer sub.Close()
}

func TestHardeningStopServerHandleStateAndStartLockCleanup(t *testing.T) {
	ctx := t.Context()
	d := &stubDialect{id: "stub-v1", provider: dialect.ProviderAgy}
	rt := openStubRuntime(t, d, 64)
	defer func() { _ = rt.Close(context.Background()) }()

	if err := rt.StopServer(ctx, "no-such-server"); !errors.Is(err, ErrServerNotFound) {
		t.Fatalf("expected ErrServerNotFound, got %v", err)
	}

	acct, sess := registerAndOpenStubSession(t, rt, "a-stop", "")
	key := proc.ServerKey{Dialect: "stub-v1", Provider: "agy", AccountID: acct.AccountID, IsolationScope: "isolated:" + acct.AccountID}

	// Simulate handleServerState(ServerRestarting): detaches, closes client, evicts bySrvID.
	rt.handleServerState(sess.ServerID, key, state.ServerDecision{Valid: true, NextState: state.ServerRestarting}, errors.New("boom"))
	if len(rt.ListServers()) != 0 {
		t.Fatalf("expected crashed server detached, got %v", rt.ListServers())
	}
	if d.closeCnt.Load() == 0 {
		t.Fatal("expected crashed client closed by handleServerState")
	}
	if _, ok := rt.leases.lookupKey(sess.ServerID); ok {
		t.Fatal("expected bySrvID evicted on ServerRestarting")
	}
	if err := rt.StopServer(ctx, sess.ServerID); err != nil {
		t.Fatalf("StopServer after restart state: %v", err)
	}

	// startLocks map must be empty once all Start/Stop calls complete.
	rt.startLocksMu.Lock()
	lockCount := len(rt.startLocks)
	rt.startLocksMu.Unlock()
	if lockCount != 0 {
		t.Fatalf("expected 0 retained startLocks entries, got %d", lockCount)
	}

	// Logout and Quarantine stop live servers and bump generation.
	srv2, err := rt.StartServer(ctx, acct.AccountID, ServerOptions{CWD: t.TempDir()})
	if err != nil {
		t.Fatalf("StartServer 2: %v", err)
	}
	loggedOut, _, err := rt.LogoutAccount(ctx, acct.AccountID)
	if err != nil || loggedOut.AuthState != state.AuthLoggedOut || loggedOut.Generation <= acct.Generation {
		t.Fatalf("LogoutAccount = %+v, err=%v", loggedOut, err)
	}
	if len(rt.ListServers()) != 0 {
		t.Fatalf("expected LogoutAccount to stop %s, still live: %+v", srv2.ServerID, rt.ListServers())
	}

	acct2, sess2 := registerAndOpenStubSession(t, rt, "a-quar", "")
	quarantined, _, err := rt.QuarantineAccount(ctx, acct2.AccountID, "bad key")
	if err != nil || !quarantined.Quarantined || quarantined.Generation <= acct2.Generation {
		t.Fatalf("QuarantineAccount = %+v, err=%v", quarantined, err)
	}
	if len(rt.ListServers()) != 0 {
		t.Fatalf("expected QuarantineAccount to stop %s, still live: %+v", sess2.ServerID, rt.ListServers())
	}

	// Ensure StopServer on live server works and leaves zero active leases.
	acct3, sess3 := registerAndOpenStubSession(t, rt, "a-stop-live", "")
	_ = acct3
	if err := rt.StopServer(ctx, sess3.ServerID); err != nil {
		t.Fatalf("StopServer live: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		doc, dErr := rt.Doctor(ctx)
		if dErr == nil && len(doc.ActiveLeases) == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected 0 active leases after StopServer")
}
