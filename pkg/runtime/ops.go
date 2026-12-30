package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func (rt *Runtime) registerAccount(ctx context.Context, req RegisterAccountRequest) (account.Account, error) {
	if req.BackendEnv != nil {
		if req.Mode == state.IsolationNative {
			return account.Account{}, account.ErrBackendEnvNativeForbidden
		}
		if req.Provider != account.ProviderClaude {
			return account.Account{}, account.ErrBackendEnvProvider
		}
		if err := rt.accounts.RegisterBackendEnv(req.AccountID, *req.BackendEnv); err != nil {
			return account.Account{}, err
		}
		if req.BackendEnvRef == "" && req.BackendEnv.Ref != "" {
			req.BackendEnvRef = req.BackendEnv.Ref
		}
	}
	return rt.accounts.Register(ctx, req.RegisterRequest)
}

func (rt *Runtime) startServer(ctx context.Context, accountID string, opts ServerOptions) (ServerInfo, error) {
	rp, err := rt.accounts.Resolve(ctx, accountID, opts.ExpectedGen)
	if err != nil {
		return ServerInfo{}, err
	}
	d, ok := rt.registry.ForProvider(dialect.Provider(rp.Account.Provider))
	if !ok {
		return ServerInfo{}, fmt.Errorf("%w: %s", ErrDialectNotFound, rp.Account.Provider)
	}
	key := proc.ServerKey{
		Dialect:        string(d.ID()),
		Provider:       string(rp.Account.Provider),
		AccountID:      rp.Account.AccountID,
		IsolationScope: rp.IsolationScope,
	}

	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		return ServerInfo{}, ErrRuntimeClosed
	}
	if existing, found := rt.serversByKey[key]; found {
		if _, live := rt.pool.Get(key); live {
			info := snapshotServer(existing)
			rt.mu.Unlock()
			return info, nil
		}
		delete(rt.servers, existing.srv.ID())
		delete(rt.serversByKey, key)
	}
	rt.mu.Unlock()

	bin := opts.BinaryPath
	if bin == "" && rt.cfg.BinaryOverrides != nil {
		bin = rt.cfg.BinaryOverrides[rp.Account.Provider]
	}
	plan, err := d.BuildLaunchPlan(profileToDialect(rp), dialect.LaunchOptions{
		BinaryPath: bin, CWD: opts.CWD, Model: opts.Model, ReasoningEffort: opts.ReasoningEffort,
		AdditionalDirs: opts.AdditionalDirs, NoPersistence: opts.NoPersistence,
		ClaudeBare: opts.ClaudeBare, ExtraFlags: opts.ExtraFlags,
	})
	if err != nil {
		_ = rp.CleanupGrokSock()
		return ServerInfo{}, err
	}
	rt.leases.registerKey(key)
	srv, reused, err := rt.pool.Acquire(ctx, key, planToProc(plan))
	if err != nil {
		_ = rp.CleanupGrokSock()
		return ServerInfo{}, err
	}
	if reused {
		rt.mu.Lock()
		if existing, found := rt.servers[srv.ID()]; found {
			info := snapshotServer(existing)
			rt.mu.Unlock()
			return info, nil
		}
		rt.mu.Unlock()
	}

	serverID := srv.ID()
	cb := dialect.Callbacks{
		Sink:          busEventSink{rt: rt},
		OnFirstOutput: rt.handleFirstOutput,
		Approvals: dialect.ApprovalHandlerFunc(func(aCtx context.Context, req dialect.ApprovalRequest) (dialect.ApprovalDecision, error) {
			return rt.handleApprovalRequest(aCtx, serverID, req)
		}),
	}
	client, err := d.Attach(ctx, dialect.Transport{ReadCloser: srv.Stdout(), WriteCloser: srv.Stdin(), StderrRing: srv.StderrBytes}, cb, dialect.AttachOptions{
		ServerID: serverID, AccountID: rp.Account.AccountID, ClientName: opts.ClientName, ClientVersion: opts.ClientVersion,
		MaxFrameBytes: rt.cfg.MaxFrameBytes, MaxJSONDepth: rt.cfg.MaxJSONDepth, Redactor: rt.redactor, Clock: rt.cfg.Clock,
	})
	if err != nil {
		_ = rt.pool.Stop(ctx, key)
		_ = rp.CleanupGrokSock()
		return ServerInfo{}, err
	}
	protoInfo, err := client.Initialize(ctx)
	if err != nil {
		_ = rt.pool.Stop(ctx, key)
		_ = client.Close()
		_ = rp.CleanupGrokSock()
		return ServerInfo{}, err
	}

	att := &attachedServer{key: key, srv: srv, client: client, dialect: d, profile: rp, info: protoInfo}
	rt.mu.Lock()
	rt.servers[serverID] = att
	rt.serversByKey[key] = att
	rt.mu.Unlock()
	return snapshotServer(att), nil
}

func (rt *Runtime) openSession(ctx context.Context, req OpenSessionRequest) (Session, error) {
	serverID := req.ServerID
	if serverID == "" {
		if req.AccountID == "" {
			return Session{}, fmt.Errorf("%w: server_id or account_id required", ErrServerNotFound)
		}
		info, err := rt.StartServer(ctx, req.AccountID, req.ServerOpts)
		if err != nil {
			return Session{}, err
		}
		serverID = info.ServerID
	}
	rt.mu.Lock()
	att, ok := rt.servers[serverID]
	rt.mu.Unlock()
	if !ok {
		return Session{}, fmt.Errorf("%w: %s", ErrServerNotFound, serverID)
	}
	sid := req.SessionID
	if sid == "" {
		sid = fmt.Sprintf("sess-%d-%d", rt.now().UnixNano(), rt.nextSessionID.Add(1))
	}
	var (
		nativeID string
		err      error
	)
	if req.ResumeNativeID != "" {
		nativeID = req.ResumeNativeID
		err = att.client.ResumeSession(ctx, dialect.ResumeSessionRequest{SessionID: sid, NativeID: nativeID, CWD: req.CWD})
	} else {
		nativeID, err = att.client.StartSession(ctx, dialect.StartSessionRequest{SessionID: sid, CWD: req.CWD, Model: req.Model, Env: req.Env})
	}
	if err != nil {
		return Session{}, err
	}
	rec, err := rt.store.CreateSession(ctx, journal.SessionRecord{
		SessionID: sid, ServerID: serverID, AccountID: att.profile.Account.AccountID,
		Provider: string(att.profile.Account.Provider), Dialect: att.key.Dialect,
		AccountGeneration: att.profile.Account.Generation, NativeID: nativeID,
		IsolationMode: uint8(att.profile.Account.Mode), CWD: req.CWD, State: uint8(state.SessionActive),
	})
	if err != nil {
		return Session{}, err
	}
	return sessionFromJournal(rec), nil
}

func (rt *Runtime) runTurn(ctx context.Context, req RunTurnRequest) (TurnResult, error) {
	sess, err := rt.store.GetSession(ctx, req.SessionID)
	if err != nil {
		return TurnResult{}, err
	}
	principal := req.Principal
	if principal == "" {
		principal = defaultPrincipal
	}
	turnID := req.TurnID
	if turnID == "" {
		turnID = fmt.Sprintf("turn-%d-%d", rt.now().UnixNano(), rt.nextTurnID.Add(1))
	}
	reqID := req.RequestID
	if reqID == "" {
		reqID = turnID
	}
	digest := turnRequestDigest(req.Prompt, req.Model)
	if existing, gErr := rt.store.GetTurnByRequestKey(ctx, principal, req.SessionID, reqID); gErr == nil {
		switch state.CheckRequestDigest(existing.RequestDigest, true, digest) {
		case state.DedupReturnExisting:
			return TurnResult{TurnID: existing.TurnID, SessionID: existing.SessionID, State: state.TurnState(existing.State), CommittedOutput: existing.CommittedOutput, Deduplicated: true}, nil
		case state.DedupRejectConflict:
			return TurnResult{}, state.ErrDuplicateConflict
		case state.DedupAcceptNew:
		}
	} else if !errors.Is(gErr, journal.ErrNotFound) {
		return TurnResult{}, gErr
	}

	acct, err := rt.store.GetAccount(ctx, sess.AccountID)
	if err != nil {
		return TurnResult{}, err
	}
	if _, err := rt.accounts.VerifyOwnership(ctx, sess.AccountID, sess.AccountGeneration, acct.IdentityDigest); err != nil {
		return TurnResult{}, err
	}
	rt.mu.Lock()
	att, ok := rt.servers[sess.ServerID]
	rt.mu.Unlock()
	if !ok {
		return TurnResult{}, fmt.Errorf("%w: %s", ErrServerNotFound, sess.ServerID)
	}

	rt.publishMu.Lock()
	_, err = rt.store.CommitAndPublish(ctx, func(tx *journal.Tx) ([]journal.ActivityRecord, error) {
		if _, cErr := tx.CreateTurn(ctx, journal.TurnRecord{
			TurnID: turnID, SessionID: sess.SessionID, ServerID: sess.ServerID, AccountID: sess.AccountID,
			AccountGeneration: sess.AccountGeneration, Principal: principal, RequestID: reqID,
			RequestDigest: digest, State: uint8(state.TurnRunning),
		}); cErr != nil {
			return nil, cErr
		}
		return []journal.ActivityRecord{{
			ServerID: sess.ServerID, SessionID: sess.SessionID, TurnID: turnID, AccountID: sess.AccountID,
			Provider: sess.Provider, Dialect: sess.Dialect, Level: uint8(activity.LevelL0),
			Kind: string(activity.KindTurnStarted), Payload: mustJSON(map[string]any{"state": state.TurnRunning}),
		}}, nil
	}, rt.publishCommitted)
	rt.publishMu.Unlock()
	if err != nil {
		return TurnResult{}, err
	}

	at := &activeTurn{
		turnID: turnID, sessionID: sess.SessionID, serverID: sess.ServerID, nativeID: sess.NativeID,
		owner: approval.CallerOwner{SessionID: sess.SessionID, TurnID: turnID, AccountID: sess.AccountID, Generation: sess.AccountGeneration, Principal: principal},
		st:    state.TurnRunning, client: att.client, provider: account.Provider(sess.Provider), dialectID: sess.Dialect,
	}
	rt.mu.Lock()
	rt.turns[turnID] = at
	rt.mu.Unlock()
	res := rt.executeTurn(ctx, at, req.Prompt, req.Model)
	return res, res.Err
}

func (rt *Runtime) cancelTurn(ctx context.Context, turnID string) error {
	rt.mu.Lock()
	at := rt.turns[turnID]
	rt.mu.Unlock()
	if at == nil {
		return fmt.Errorf("%w: %s", ErrTurnNotFound, turnID)
	}
	if _, err := rt.transitionTurn(ctx, turnID, state.EvTurnCancel, "", ""); err != nil && !errors.Is(err, ErrTurnNotFound) {
		return err
	}
	return at.client.CancelTurn(ctx, at.nativeID, turnID)
}

func (rt *Runtime) subscribeFrom(ctx context.Context, afterSeq int64, filter activity.Filter) ([]activity.Envelope, *activity.Subscription, error) {
	sub := rt.bus.Subscribe(filter, rt.cfg.BusBufferSize)
	jf := activityFilterToJournal(filter)
	var history []activity.Envelope
	cursor := afterSeq
	for {
		page, err := rt.store.ReadFrom(ctx, cursor, jf, journal.DefaultReadLimit)
		if err != nil {
			sub.Close()
			return nil, nil, err
		}
		for _, rec := range page {
			history = append(history, envFromJournal(rec))
		}
		if len(page) < journal.DefaultReadLimit {
			break
		}
		cursor = page[len(page)-1].Seq
	}
	return history, sub, nil
}

func (rt *Runtime) closeRuntime(ctx context.Context) error {
	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		return nil
	}
	rt.closed = true
	atts := make([]*attachedServer, 0, len(rt.servers))
	for _, att := range rt.servers {
		atts = append(atts, att)
	}
	turnIDs := make([]string, 0, len(rt.turns))
	for tid := range rt.turns {
		turnIDs = append(turnIDs, tid)
	}
	rt.servers = make(map[string]*attachedServer)
	rt.serversByKey = make(map[proc.ServerKey]*attachedServer)
	rt.mu.Unlock()

	for _, tid := range turnIDs {
		rt.approvals.FailTurn(tid, approval.ErrTurnCancelled)
	}
	for _, att := range atts {
		rt.approvals.FailServer(att.srv.ID(), approval.ErrServerLost)
	}
	var firstErr error
	if err := rt.pool.StopAll(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	for _, att := range atts {
		if err := ignoreClosed(att.client.Close()); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := att.profile.CleanupGrokSock(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	rt.bus.Close()
	if err := rt.store.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// ignoreClosed suppresses os.ErrClosed returned by dialect transports whose
// underlying *os.File pipes were already closed by proc.Pool.StopAll.
func ignoreClosed(err error) error {
	if err == nil || errors.Is(err, os.ErrClosed) {
		if err == nil {
			return nil
		}
		if multi, ok := err.(interface{ Unwrap() []error }); ok {
			var keep []error
			for _, sub := range multi.Unwrap() {
				if sub != nil && !errors.Is(sub, os.ErrClosed) {
					keep = append(keep, sub)
				}
			}
			return errors.Join(keep...)
		}
		return nil
	}
	return err
}

func snapshotServer(att *attachedServer) ServerInfo {
	id := att.srv.Identity()
	return ServerInfo{
		ServerID: att.srv.ID(), Dialect: att.key.Dialect, Provider: att.profile.Account.Provider,
		AccountID: att.profile.Account.AccountID, IsolationScope: att.key.IsolationScope,
		State: att.srv.State(), PID: id.PID, PGID: id.PGID, OSStartTime: id.OSStartTime, Protocol: att.info,
	}
}
