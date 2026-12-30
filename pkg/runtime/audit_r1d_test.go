package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const envAuditSleepHelper = "IANUS_AUDIT_SLEEP_HELPER"

func TestHelperSleep(t *testing.T) {
	if os.Getenv(envAuditSleepHelper) != "1" {
		return
	}
	time.Sleep(30 * time.Second)
}

type stubDialect struct {
	id         dialect.DialectID
	provider   dialect.Provider
	attachCnt  atomic.Int64
	initCnt    atomic.Int64
	onInit     func(ctx context.Context) error
	onStart    func(ctx context.Context, req dialect.StartTurnRequest, cb dialect.Callbacks) (dialect.TurnResult, error)
	onClose    func()
	closeCnt   atomic.Int64
	lastCancel atomic.Value
}

func (d *stubDialect) ID() dialect.DialectID { return d.id }
func (d *stubDialect) Provider() dialect.Provider {
	return d.provider
}
func (d *stubDialect) ProtocolVersion() string            { return "1" }
func (d *stubDialect) Capabilities() dialect.Capabilities { return dialect.Capabilities{} }
func (d *stubDialect) BuildLaunchPlan(_ dialect.Profile, _ dialect.LaunchOptions) (dialect.LaunchPlan, error) {
	exe, err := os.Executable()
	if err != nil {
		return dialect.LaunchPlan{}, err
	}
	return dialect.LaunchPlan{
		Binary: exe,
		Args:   []string{"-test.run=^TestHelperSleep$"},
		Env:    append(os.Environ(), envAuditSleepHelper+"=1"),
	}, nil
}
func (d *stubDialect) Attach(_ context.Context, _ dialect.Transport, cb dialect.Callbacks, _ dialect.AttachOptions) (dialect.SessionClient, error) {
	d.attachCnt.Add(1)
	return &stubClient{d: d, cb: cb}, nil
}

type stubClient struct {
	d  *stubDialect
	cb dialect.Callbacks
}

func (c *stubClient) Initialize(ctx context.Context) (dialect.ServerInfo, error) {
	c.d.initCnt.Add(1)
	if c.d.onInit != nil {
		if err := c.d.onInit(ctx); err != nil {
			return dialect.ServerInfo{}, err
		}
	}
	return dialect.ServerInfo{Name: "stub", Version: "1.0"}, nil
}
func (c *stubClient) StartSession(context.Context, dialect.StartSessionRequest) (string, error) {
	return "native-stub", nil
}
func (c *stubClient) ResumeSession(context.Context, dialect.ResumeSessionRequest) error { return nil }
func (c *stubClient) CloseSession(context.Context, string) error                        { return nil }
func (c *stubClient) Done() <-chan struct{}                                             { return make(chan struct{}) }
func (c *stubClient) StartTurn(ctx context.Context, req dialect.StartTurnRequest) (dialect.TurnResult, error) {
	if c.d.onStart != nil {
		return c.d.onStart(ctx, req, c.cb)
	}
	return dialect.TurnResult{Status: "completed", StopReason: "end_turn"}, nil
}
func (c *stubClient) CancelTurn(_ context.Context, _, turnID string) error {
	c.d.lastCancel.Store(turnID)
	return nil
}
func (c *stubClient) Close() error {
	c.d.closeCnt.Add(1)
	if c.d.onClose != nil {
		c.d.onClose()
	}
	return nil
}

func openStubRuntime(t *testing.T, d *stubDialect, bufSize int) *Runtime {
	t.Helper()
	cfg := DefaultConfig()
	cfg.HomeDir = t.TempDir()
	cfg.GOOS = "darwin"
	cfg.KillGrace = 200 * time.Millisecond
	if bufSize > 0 {
		cfg.BusBufferSize = bufSize
	}
	cfg.Registry = dialect.NewRegistry(d)
	rt, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return rt
}

func registerAndOpenStubSession(t *testing.T, rt *Runtime, acctID string, digest string) (account.Account, Session) {
	t.Helper()
	ctx := t.Context()
	acct, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID:      acctID,
			Provider:       account.ProviderAgy,
			Mode:           state.IsolationIsolated,
			AuthState:      state.AuthLoggedIn,
			IdentityDigest: digest,
		},
	})
	if err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}
	sess, err := rt.OpenSession(ctx, OpenSessionRequest{AccountID: acct.AccountID, CWD: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	return acct, sess
}

func TestFix1_TransitionTurnCommitFailureAndOrdering(t *testing.T) {
	ctx := t.Context()
	d := &stubDialect{id: "stub-v1", provider: dialect.ProviderAgy}
	rt := openStubRuntime(t, d, 64)
	defer func() { _ = rt.Close(context.Background()) }()

	_, sess := registerAndOpenStubSession(t, rt, "a-fix1", "")
	// Create a running turn directly in SQLite and memory.
	var digest [32]byte
	if _, err := rt.store.CreateTurn(ctx, journal.TurnRecord{
		TurnID: "t-fix1", SessionID: sess.SessionID, ServerID: sess.ServerID, AccountID: sess.AccountID,
		AccountGeneration: sess.AccountGeneration, Principal: "p1", RequestID: "r1",
		RequestDigest: digest, State: uint8(state.TurnRunning),
	}); err != nil {
		t.Fatalf("CreateTurn: %v", err)
	}
	at := &activeTurn{
		turnID: "t-fix1", sessionID: sess.SessionID, serverID: sess.ServerID, nativeID: sess.NativeID,
		owner: approval.CallerOwner{SessionID: sess.SessionID, TurnID: "t-fix1", AccountID: sess.AccountID, Generation: sess.AccountGeneration, Principal: "p1"},
		st:    state.TurnRunning, provider: account.ProviderAgy, dialectID: "stub-v1",
	}
	rt.mu.Lock()
	rt.turns["t-fix1"] = at
	rt.mu.Unlock()

	// Concurrent valid transitions must stay strictly ordered with SQLite.
	var wg sync.WaitGroup
	for _, ev := range []state.TurnEvent{state.EvTurnFirstOutput, state.EvTurnCancel, state.EvTurnApprovalRequested} {
		wg.Add(1)
		go func(e state.TurnEvent) {
			defer wg.Done()
			if _, err := rt.transitionTurn(ctx, "t-fix1", e, "", ""); err != nil && !errors.Is(err, ErrTurnNotFound) {
				t.Errorf("transitionTurn(%d): %v", e, err)
			}
		}(ev)
	}
	wg.Wait()

	rec, err := rt.store.GetTurn(ctx, "t-fix1")
	if err != nil {
		t.Fatalf("GetTurn: %v", err)
	}
	rt.mu.Lock()
	memState := at.st
	rt.mu.Unlock()
	if state.TurnState(rec.State) != memState {
		t.Fatalf("state divergence: sqlite=%d memory=%d", rec.State, memState)
	}

	// Simulate SQLite state mismatch so CommitTurnTransition fails: memory must NOT mutate or delete.
	if err := rt.store.WithTx(ctx, func(tx *journal.Tx) error {
		_, uErr := tx.UpdateTurnState(ctx, "t-fix1", sess.AccountGeneration, nil, uint8(state.TurnFailed), false, "forced", "drift", nil)
		return uErr
	}); err != nil {
		t.Fatalf("force drift: %v", err)
	}
	if _, err := rt.transitionTurn(ctx, "t-fix1", state.EvTurnComplete, "", ""); err == nil {
		t.Fatal("expected CommitTurnTransition conflict error, got nil")
	}
	rt.mu.Lock()
	stillPresent := rt.turns["t-fix1"] != nil
	afterState := at.st
	rt.mu.Unlock()
	if !stillPresent || afterState != memState {
		t.Fatalf("memory mutated on failed commit: present=%v state=%d want=%d", stillPresent, afterState, memState)
	}
}

func TestFix2_DirectContextCancelPersistsTurnCancelled(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cancelCtx bool
		status    string
	}{
		{name: "context_canceled", cancelCtx: true},
		{name: "result_cancelled", status: "cancelled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			started := make(chan struct{})
			d := &stubDialect{
				id:       "stub-v1",
				provider: dialect.ProviderAgy,
				onStart: func(tCtx context.Context, req dialect.StartTurnRequest, _ dialect.Callbacks) (dialect.TurnResult, error) {
					if req.TurnID == "t-second" {
						return dialect.TurnResult{Status: "completed"}, nil
					}
					close(started)
					if tc.cancelCtx {
						<-tCtx.Done()
						return dialect.TurnResult{}, tCtx.Err()
					}
					return dialect.TurnResult{Status: tc.status}, nil
				},
			}
			rt := openStubRuntime(t, d, 64)
			defer func() { _ = rt.Close(context.WithoutCancel(ctx)) }()
			_, sess := registerAndOpenStubSession(t, rt, "a-fix2", "")

			tCtx, cancel := context.WithCancel(ctx)
			done := make(chan TurnResult, 1)
			go func() {
				res, _ := rt.RunTurn(tCtx, RunTurnRequest{TurnID: "t-cancel", SessionID: sess.SessionID, Prompt: "wait"})
				done <- res
			}()
			<-started
			cancel()
			res := <-done
			if res.State != state.TurnCancelled {
				t.Fatalf("got state %d, want TurnCancelled (%d), err=%v", res.State, state.TurnCancelled, res.Err)
			}
			rec, err := rt.store.GetTurn(ctx, "t-cancel")
			if err != nil || state.TurnState(rec.State) != state.TurnCancelled {
				t.Fatalf("sqlite turn = %+v, err=%v", rec, err)
			}
			// Subsequent turn on same session must succeed (idx_turns_active_session unblocked).
			res2, err := rt.RunTurn(ctx, RunTurnRequest{TurnID: "t-second", SessionID: sess.SessionID, Prompt: "next"})
			if err != nil || res2.State != state.TurnCompleted {
				t.Fatalf("follow-up turn failed: %+v, %v", res2, err)
			}
		})
	}
}

func TestFix3_ApprovalRegistrationRejectsInterruptingAndCommitFailure(t *testing.T) {
	ctx := t.Context()
	d := &stubDialect{id: "stub-v1", provider: dialect.ProviderAgy}
	rt := openStubRuntime(t, d, 64)
	defer func() { _ = rt.Close(context.Background()) }()

	_, sess := registerAndOpenStubSession(t, rt, "a-fix3", "")
	var digest [32]byte
	if _, err := rt.store.CreateTurn(ctx, journal.TurnRecord{
		TurnID: "t-apr", SessionID: sess.SessionID, ServerID: sess.ServerID, AccountID: sess.AccountID,
		AccountGeneration: sess.AccountGeneration, Principal: "p1", RequestID: "r-apr",
		RequestDigest: digest, State: uint8(state.TurnRunning),
	}); err != nil {
		t.Fatalf("CreateTurn: %v", err)
	}
	at := &activeTurn{
		turnID: "t-apr", sessionID: sess.SessionID, serverID: sess.ServerID,
		owner: approval.CallerOwner{SessionID: sess.SessionID, TurnID: "t-apr", AccountID: sess.AccountID, Generation: sess.AccountGeneration, Principal: "p1"},
		st:    state.TurnRunning, provider: account.ProviderAgy, dialectID: "stub-v1",
	}
	rt.mu.Lock()
	rt.turns["t-apr"] = at
	rt.mu.Unlock()

	// Force SQLite drift so EvTurnApprovalRequested commit fails: ticket must NOT stay pending.
	if err := rt.store.WithTx(ctx, func(tx *journal.Tx) error {
		_, uErr := tx.UpdateTurnState(ctx, "t-apr", sess.AccountGeneration, nil, uint8(state.TurnInterrupting), false, "", "", nil)
		return uErr
	}); err != nil {
		t.Fatalf("drift: %v", err)
	}
	if _, err := rt.handleApprovalRequest(ctx, sess.ServerID, dialect.ApprovalRequest{TurnID: "t-apr", Kind: "cmd"}); err == nil {
		t.Fatal("expected approval request error on commit rejection")
	}
	if got := rt.ListPendingApprovals(approval.Filter{TurnID: "t-apr"}); len(got) != 0 {
		t.Fatalf("expected 0 pending approvals after failed transition, got %d", len(got))
	}

	// Interrupting turn refuses registration before creating any ticket.
	rt.mu.Lock()
	at.st = state.TurnInterrupting
	rt.mu.Unlock()
	if _, err := rt.handleApprovalRequest(ctx, sess.ServerID, dialect.ApprovalRequest{TurnID: "t-apr", Kind: "cmd"}); !errors.Is(err, approval.ErrTurnCancelled) {
		t.Fatalf("expected ErrTurnCancelled, got %v", err)
	}
	if got := rt.ListPendingApprovals(approval.Filter{TurnID: "t-apr"}); len(got) != 0 {
		t.Fatalf("expected 0 pending approvals on interrupting turn, got %d", len(got))
	}

	// Closed runtime refuses registration cleanly.
	rt.mu.Lock()
	rt.closed = true
	rt.mu.Unlock()
	if _, err := rt.handleApprovalRequest(ctx, sess.ServerID, dialect.ApprovalRequest{TurnID: "t-apr", Kind: "cmd"}); !errors.Is(err, ErrRuntimeClosed) {
		t.Fatalf("expected ErrRuntimeClosed, got %v", err)
	}
	rt.mu.Lock()
	rt.closed = false
	rt.mu.Unlock()
}

func TestFix4_ConcurrentStartServerSingleAttach(t *testing.T) {
	d := &stubDialect{
		id:       "stub-v1",
		provider: dialect.ProviderAgy,
		onInit: func(context.Context) error {
			time.Sleep(50 * time.Millisecond)
			return nil
		},
	}
	rt := openStubRuntime(t, d, 64)
	defer func() { _ = rt.Close(context.Background()) }()

	ctx := t.Context()
	if _, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "a-fix4", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
	}); err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	const n = 6
	ids := make([]string, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			info, err := rt.StartServer(ctx, "a-fix4", ServerOptions{CWD: t.TempDir()})
			ids[idx] = info.ServerID
			errs[idx] = err
		}(i)
	}
	wg.Wait()
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("StartServer[%d]: %v", i, errs[i])
		}
		if ids[i] != ids[0] {
			t.Fatalf("mismatched ServerID[%d]=%q want %q", i, ids[i], ids[0])
		}
	}
	if got := d.attachCnt.Load(); got != 1 {
		t.Fatalf("Attach called %d times, want 1", got)
	}
	if got := d.initCnt.Load(); got != 1 {
		t.Fatalf("Initialize called %d times, want 1", got)
	}
}

func TestFix5_CloseWaitsForInFlightStartServerAndCleansUp(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	d := &stubDialect{
		id:       "stub-v1",
		provider: dialect.ProviderAgy,
		onInit: func(context.Context) error {
			close(entered)
			<-release
			return nil
		},
	}
	rt := openStubRuntime(t, d, 64)
	ctx := t.Context()
	if _, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "a-fix5", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
	}); err != nil {
		t.Fatalf("RegisterAccount: %v", err)
	}

	startErrCh := make(chan error, 1)
	go func() {
		_, err := rt.StartServer(ctx, "a-fix5", ServerOptions{CWD: t.TempDir()})
		startErrCh <- err
	}()
	<-entered

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- rt.Close(context.Background())
	}()

	// Close must wait for the in-flight StartServer to finish cleanup.
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before in-flight StartServer completed: %v", err)
	case <-time.After(60 * time.Millisecond):
	}
	close(release)

	if err := <-startErrCh; !errors.Is(err, ErrRuntimeClosed) {
		t.Fatalf("StartServer err = %v, want ErrRuntimeClosed", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close err = %v", err)
	}
	if d.closeCnt.Load() == 0 {
		t.Fatal("expected uncommitted dialect client to be closed")
	}
	if got := rt.ListServers(); len(got) != 0 {
		t.Fatalf("expected 0 live servers after Close, got %d", len(got))
	}
}

func TestFix6_FailedRegisterAccountPreservesBackendEnv(t *testing.T) {
	ctx := t.Context()
	d := &stubDialect{id: "stub-v1", provider: dialect.ProviderClaude}
	rt := openStubRuntime(t, d, 64)
	defer func() { _ = rt.Close(context.Background()) }()

	if _, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "c-fix6", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
		BackendEnv:      &account.BackendEnv{Ref: "ref-v1", BaseURL: "https://one.invalid/v1", AuthToken: "tok-v1"},
	}); err != nil {
		t.Fatalf("initial RegisterAccount: %v", err)
	}
	// Duplicate ID must fail without overwriting BackendEnv.
	if _, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "c-fix6", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
		BackendEnv:      &account.BackendEnv{Ref: "ref-v2", BaseURL: "https://two.invalid/v2", AuthToken: "tok-v2"},
	}); err == nil {
		t.Fatal("expected duplicate RegisterAccount to fail")
	}
	// Invalid BackendEnv must fail precheck.
	if _, err := rt.RegisterAccount(ctx, RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{AccountID: "c-fix6", Provider: account.ProviderClaude, Mode: state.IsolationIsolated, AuthState: state.AuthLoggedIn},
		BackendEnv:      &account.BackendEnv{BaseURL: "ftp://bad"},
	}); !errors.Is(err, account.ErrInvalidBackendEnv) {
		t.Fatalf("expected ErrInvalidBackendEnv, got %v", err)
	}

	rp, err := rt.accounts.Resolve(ctx, "c-fix6", 0)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	joined := ""
	for _, kv := range rp.Env {
		joined += kv + "\n"
	}
	if !containsAll(joined, "https://one.invalid/v1", "tok-v1") || containsAny(joined, "https://two.invalid/v2", "tok-v2") {
		t.Fatalf("BackendEnv overwritten on failed RegisterAccount: %s", joined)
	}
}

func TestFix7_IdentityDigestTamperFailsClosed(t *testing.T) {
	ctx := t.Context()
	for _, initialDigest := range []string{account.IdentityDigest(account.ProviderAgy, "orig"), ""} {
		d := &stubDialect{id: "stub-v1", provider: dialect.ProviderAgy}
		rt := openStubRuntime(t, d, 64)
		acct, sess := registerAndOpenStubSession(t, rt, "a-fix7", initialDigest)

		// Tamper identity_digest in SQLite without bumping generation.
		tampered := account.IdentityDigest(account.ProviderAgy, "tampered")
		if _, uErr := rt.store.UpdateAuthState(ctx, acct.AccountID, acct.Generation, uint8(state.AuthLoggedIn), tampered); uErr != nil {
			_ = rt.Close(context.Background())
			t.Fatalf("tamper digest: %v", uErr)
		}
		if _, err := rt.RunTurn(ctx, RunTurnRequest{SessionID: sess.SessionID, Prompt: "hi"}); !errors.Is(err, account.ErrIdentityMismatch) {
			_ = rt.Close(context.Background())
			t.Fatalf("initialDigest=%q: RunTurn err = %v, want ErrIdentityMismatch", initialDigest, err)
		}
		if _, err := rt.OpenSession(ctx, OpenSessionRequest{ServerID: sess.ServerID, CWD: t.TempDir()}); !errors.Is(err, account.ErrIdentityMismatch) {
			_ = rt.Close(context.Background())
			t.Fatalf("initialDigest=%q: OpenSession err = %v, want ErrIdentityMismatch", initialDigest, err)
		}
		_ = rt.Close(context.Background())
	}
}

func TestFix8_ConcurrentRunTurnDedupAndConflict(t *testing.T) {
	ctx := t.Context()
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	d := &stubDialect{
		id:       "stub-v1",
		provider: dialect.ProviderAgy,
		onStart: func(context.Context, dialect.StartTurnRequest, dialect.Callbacks) (dialect.TurnResult, error) {
			started <- struct{}{}
			<-release
			return dialect.TurnResult{Status: "completed"}, nil
		},
	}
	rt := openStubRuntime(t, d, 64)
	defer func() { _ = rt.Close(context.Background()) }()
	_, sess := registerAndOpenStubSession(t, rt, "a-fix8", "")

	// Force the exact race loser path: winner is already inserted in SQLite (active),
	// so loser bypassing initial check (or racing before winner commits) hits ErrConflict/ErrActiveTurnExists.
	var firstRes TurnResult
	var firstErr error
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		firstRes, firstErr = rt.RunTurn(ctx, RunTurnRequest{TurnID: "t-win", SessionID: sess.SessionID, Principal: "p1", RequestID: "rk-1", Prompt: "same"})
	}()
	<-started

	// Same digest while winner is active -> DedupReturnExisting.
	dupRes, dupErr := rt.RunTurn(ctx, RunTurnRequest{TurnID: "t-lose-dup", SessionID: sess.SessionID, Principal: "p1", RequestID: "rk-1", Prompt: "same"})
	if dupErr != nil || !dupRes.Deduplicated || dupRes.TurnID != "t-win" {
		t.Fatalf("dup = %+v, err=%v", dupRes, dupErr)
	}
	// Different digest while winner is active -> ErrDuplicateConflict.
	if _, cErr := rt.RunTurn(ctx, RunTurnRequest{TurnID: "t-lose-conflict", SessionID: sess.SessionID, Principal: "p1", RequestID: "rk-1", Prompt: "other"}); !errors.Is(cErr, state.ErrDuplicateConflict) {
		t.Fatalf("expected ErrDuplicateConflict, got %v", cErr)
	}

	// Also exercise the post-CommitAndPublish conflict fallback directly with 8 concurrent racers.
	close(release)
	wg.Wait()
	if firstErr != nil || firstRes.State != state.TurnCompleted {
		t.Fatalf("winner = %+v, err=%v", firstRes, firstErr)
	}

	// Reset callback for immediate completion and race same request key.
	release2 := make(chan struct{})
	close(release2)
	d.onStart = func(context.Context, dialect.StartTurnRequest, dialect.Callbacks) (dialect.TurnResult, error) {
		return dialect.TurnResult{Status: "completed"}, nil
	}
	var rwg sync.WaitGroup
	errs := make([]error, 8)
	results := make([]TurnResult, 8)
	for i := range 8 {
		rwg.Add(1)
		go func(idx int) {
			defer rwg.Done()
			results[idx], errs[idx] = rt.RunTurn(ctx, RunTurnRequest{SessionID: sess.SessionID, Principal: "p1", RequestID: "rk-race", Prompt: "race"})
		}(i)
	}
	rwg.Wait()
	winners := 0
	for i := range 8 {
		if errs[i] != nil {
			t.Fatalf("racer[%d] err=%v", i, errs[i])
		}
		if !results[i].Deduplicated {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("expected exactly 1 non-dedup winner, got %d", winners)
	}
}

func TestFix9_SubscribeFromGapFreeUnderConcurrentPublish(t *testing.T) {
	ctx := t.Context()
	d := &stubDialect{id: "stub-v1", provider: dialect.ProviderAgy}
	rt := openStubRuntime(t, d, 128)
	defer func() { _ = rt.Close(context.Background()) }()

	const total = 120
	donePub := make(chan struct{})
	go func() {
		defer close(donePub)
		for i := range total {
			rt.publishEnvelope(ctx, activity.Envelope{
				TS: rt.now(), Level: activity.LevelL1, Kind: activity.KindMessageDelta,
				Payload: mustJSON(map[string]int{"i": i}),
			})
		}
	}()

	for attempt := range 20 {
		hist, sub, err := rt.SubscribeFrom(ctx, 0, activity.FilterAll())
		if err != nil {
			t.Fatalf("SubscribeFrom[%d]: %v", attempt, err)
		}
		var live []activity.Envelope
		var rwg sync.WaitGroup
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for {
				select {
				case env, ok := <-sub.Events():
					if !ok {
						return
					}
					live = append(live, env)
				case <-donePub:
					for {
						select {
						case env, ok := <-sub.Events():
							if !ok {
								return
							}
							live = append(live, env)
						default:
							return
						}
					}
				}
			}
		}()
		rwg.Wait()
		dropped := sub.Dropped()
		sub.Close()

		var lastHistSeq int64
		if len(hist) > 0 {
			lastHistSeq = hist[len(hist)-1].Seq
		}
		if len(live) > 0 && live[0].Kind != activity.KindSubscriberLagged && live[0].Seq <= lastHistSeq {
			t.Fatalf("attempt %d: duplicate across seam: lastHist=%d firstLive=%d", attempt, lastHistSeq, live[0].Seq)
		}
		if dropped == 0 {
			stitched := append(hist, live...)
			for i := 1; i < len(stitched); i++ {
				if stitched[i].Seq != stitched[i-1].Seq+1 {
					t.Fatalf("attempt %d: gap/dup between seq %d and %d", attempt, stitched[i-1].Seq, stitched[i].Seq)
				}
			}
		}
	}
	<-donePub
}

func TestFix10_BusEventSinkFiltersCanonicalTurnLifecycleEvents(t *testing.T) {
	ctx := t.Context()
	d := &stubDialect{
		id:       "stub-v1",
		provider: dialect.ProviderAgy,
		onStart: func(_ context.Context, req dialect.StartTurnRequest, cb dialect.Callbacks) (dialect.TurnResult, error) {
			for _, k := range []activity.Kind{
				activity.KindTurnStarted,
				activity.KindTurnCompleted,
				activity.KindTurnFailed,
				activity.KindTurnCancelled,
				activity.KindTurnLost,
				activity.KindApprovalReq,
			} {
				cb.Sink.Emit(activity.Envelope{Level: activity.LevelL0, Kind: k, SessionID: req.SessionID, TurnID: req.TurnID})
			}
			cb.Sink.Emit(activity.Envelope{Level: activity.LevelL2, Kind: activity.KindRawFrame, SessionID: req.SessionID, TurnID: req.TurnID, Raw: json.RawMessage(`{"raw":1}`)})
			cb.Sink.Emit(activity.Envelope{Level: activity.LevelL1, Kind: activity.KindMessageDelta, SessionID: req.SessionID, TurnID: req.TurnID, Payload: json.RawMessage(`{"t":"hi"}`)})
			cb.Sink.Emit(activity.Envelope{Level: activity.LevelL1, Kind: activity.KindToolStarted, SessionID: req.SessionID, TurnID: req.TurnID, Payload: json.RawMessage(`{"tool":"x"}`)})
			return dialect.TurnResult{Status: "completed"}, nil
		},
	}
	rt := openStubRuntime(t, d, 64)
	defer func() { _ = rt.Close(context.Background()) }()
	_, sess := registerAndOpenStubSession(t, rt, "a-fix10", "")

	res, err := rt.RunTurn(ctx, RunTurnRequest{TurnID: "t-fix10", SessionID: sess.SessionID, Prompt: "hi"})
	if err != nil || res.State != state.TurnCompleted {
		t.Fatalf("RunTurn = %+v, %v", res, err)
	}
	hist, sub, err := rt.SubscribeFrom(ctx, 0, activity.FilterAll())
	if err != nil {
		t.Fatalf("SubscribeFrom: %v", err)
	}
	defer sub.Close()
	counts := map[activity.Kind]int{}
	for _, env := range hist {
		counts[env.Kind]++
	}
	if counts[activity.KindTurnStarted] != 1 || counts[activity.KindTurnCompleted] != 1 {
		t.Fatalf("expected exactly 1 started and 1 completed, got %+v", counts)
	}
	if counts[activity.KindTurnFailed] != 0 || counts[activity.KindTurnCancelled] != 0 || counts[activity.KindTurnLost] != 0 || counts[activity.KindApprovalReq] != 0 {
		t.Fatalf("unexpected filtered runtime-owned kinds leaked: %+v", counts)
	}
	if counts[activity.KindRawFrame] != 1 || counts[activity.KindMessageDelta] != 1 || counts[activity.KindToolStarted] != 1 {
		t.Fatalf("expected L2/L1 non-lifecycle events preserved, got %+v", counts)
	}
}

func TestReduceActiveProbePreservesNewerCooldownEvenWithLaterObservedAt(t *testing.T) {
	d := &stubDialect{id: "stub-v1", provider: dialect.ProviderAgy}
	rt := openStubRuntime(t, d, 16)
	defer func() { _ = rt.Close(context.Background()) }()

	t100 := time.Unix(1767000100, 0).UTC()
	t110 := t100.Add(10 * time.Second)
	t120 := t100.Add(20 * time.Second)
	t125 := t100.Add(25 * time.Second)
	until := t120.Add(5 * time.Minute).UnixNano()
	rem50 := int64(5000)
	pct50 := 50.0
	acct := account.Account{AccountID: "a-cd", Provider: account.ProviderAgy, Mode: state.IsolationIsolated, Generation: 1}
	prev := journal.AccountProbeRecord{
		AccountID:     acct.AccountID,
		Generation:    1,
		HasSnapshot:   true,
		ObservedAt:    t100.UnixNano(),
		FetchedAt:     t120.UnixNano(),
		WindowStatus:  uint8(model.WindowAvailable),
		RemainingBP:   &rem50,
		CooldownKind:  uint8(model.CooldownQuota429),
		CooldownUntil: &until,
		BalanceJSON:   encodeBalanceJSON(nil, t120.UnixNano()),
	}
	obs := quota.Observation{
		AccountID:    acct.AccountID,
		Provider:     acct.Provider,
		Generation:   1,
		Availability: quota.AvailabilityObserved,
		ObservedAt:   &t125,
		FetchedAt:    t125,
		Windows:      []quota.QuotaWindow{{ID: "5h", RemainingPct: &pct50, Status: model.WindowAvailable}},
	}
	rec, merged, persist := rt.reduceActiveProbe(acct, obs, prev, true, quota.DefaultTTL, quota.DefaultLowThresholdBP, uint64(t110.UnixNano()))
	if !persist || rec.CooldownKind != uint8(model.CooldownQuota429) || rec.CooldownUntil == nil || *rec.CooldownUntil != until {
		t.Fatalf("expected cooldown preserved when probeStart=110 < setAt=120, got persist=%v rec=%+v", persist, rec)
	}
	if merged.Cooldown == nil || merged.Cooldown.Kind != model.CooldownQuota429 || merged.Cooldown.Until == nil || !merged.Cooldown.Until.Equal(time.Unix(0, until).UTC()) {
		t.Fatalf("merged observation lost cooldown: %+v", merged.Cooldown)
	}
	if merged.Balance != nil {
		t.Fatalf("cooldown_set_at-only metadata leaked into Balance: %+v", merged.Balance)
	}
	_, keptSetAt := decodeBalanceJSON(rec.BalanceJSON)
	if keptSetAt != t120.UnixNano() {
		t.Fatalf("cooldown_set_at = %d, want %d", keptSetAt, t120.UnixNano())
	}
}

func containsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		if !containsStr(s, sub) {
			return false
		}
	}
	return true
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if containsStr(s, sub) {
			return true
		}
	}
	return false
}

func containsStr(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
