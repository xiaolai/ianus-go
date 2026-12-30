package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

var allowedBackendExtraKeys = map[string]struct{}{
	"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": {},
	"DISABLE_TELEMETRY":                        {},
	"DO_NOT_TRACK":                             {},
	"NO_COLOR":                                 {},
	"TERM":                                     {},
	"ANTHROPIC_DEFAULT_SONNET_MODEL":           {},
	"ANTHROPIC_DEFAULT_OPUS_MODEL":             {},
	"ANTHROPIC_DEFAULT_HAIKU_MODEL":            {},
}

func validateBackendEnvPrecheck(env account.BackendEnv) error {
	for _, f := range []struct{ name, val string }{
		{"Ref", env.Ref}, {"BaseURL", env.BaseURL}, {"AuthToken", env.AuthToken},
		{"APIKey", env.APIKey}, {"Model", env.Model}, {"SmallModel", env.SmallModel},
	} {
		if hasControlChar(f.val) {
			return fmt.Errorf("%w: unsafe control character in %s", account.ErrInvalidBackendEnv, f.name)
		}
	}
	if env.BaseURL != "" {
		u, err := url.Parse(env.BaseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("%w: BaseURL must be an http(s) URL with host", account.ErrInvalidBackendEnv)
		}
	}
	for k, v := range env.Extra {
		if _, ok := allowedBackendExtraKeys[k]; !ok {
			return fmt.Errorf("%w: Extra key %q is not allowlisted", account.ErrInvalidBackendEnv, k)
		}
		if hasControlChar(v) {
			return fmt.Errorf("%w: unsafe control character in Extra[%q]", account.ErrInvalidBackendEnv, k)
		}
	}
	return nil
}

func hasControlChar(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func (rt *Runtime) registerAccount(ctx context.Context, req RegisterAccountRequest) (account.Account, error) {
	if req.BackendEnv != nil {
		if req.Mode == state.IsolationNative {
			return account.Account{}, account.ErrBackendEnvNativeForbidden
		}
		if req.Provider != account.ProviderClaude {
			return account.Account{}, account.ErrBackendEnvProvider
		}
		if err := validateBackendEnvPrecheck(*req.BackendEnv); err != nil {
			return account.Account{}, err
		}
		if req.BackendEnvRef == "" && req.BackendEnv.Ref != "" {
			req.BackendEnvRef = req.BackendEnv.Ref
		}
	}

	rt.accountEnvMu.Lock()
	defer rt.accountEnvMu.Unlock()
	acct, err := rt.accounts.Register(ctx, req.RegisterRequest)
	if err != nil {
		return account.Account{}, err
	}
	if req.BackendEnv != nil {
		if err := rt.accounts.RegisterBackendEnv(req.AccountID, *req.BackendEnv); err != nil {
			return account.Account{}, err
		}
	}
	return acct, nil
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
	if _, err := rt.accounts.VerifyOwnership(ctx, att.profile.Account.AccountID, att.profile.Account.Generation, att.profile.Account.IdentityDigest); err != nil {
		return Session{}, err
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
	rt.mu.Lock()
	rt.sessionDigests[sid] = att.profile.Account.IdentityDigest
	rt.mu.Unlock()
	return sessionFromJournal(rec), nil
}

func (rt *Runtime) checkTurnDedup(ctx context.Context, principal, sessionID, reqID string, digest [32]byte) (TurnResult, bool, error) {
	existing, gErr := rt.store.GetTurnByRequestKey(ctx, principal, sessionID, reqID)
	if errors.Is(gErr, journal.ErrNotFound) {
		return TurnResult{}, false, nil
	}
	if gErr != nil {
		return TurnResult{}, false, gErr
	}
	switch state.CheckRequestDigest(existing.RequestDigest, true, digest) {
	case state.DedupReturnExisting:
		return TurnResult{TurnID: existing.TurnID, SessionID: existing.SessionID, State: state.TurnState(existing.State), CommittedOutput: existing.CommittedOutput, Deduplicated: true}, true, nil
	case state.DedupRejectConflict:
		return TurnResult{}, false, state.ErrDuplicateConflict
	case state.DedupAcceptNew:
		return TurnResult{}, false, nil
	default:
		return TurnResult{}, false, state.ErrDuplicateConflict
	}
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
	if dup, hit, dErr := rt.checkTurnDedup(ctx, principal, req.SessionID, reqID, digest); dErr != nil {
		return TurnResult{}, dErr
	} else if hit {
		return dup, nil
	}

	rt.mu.Lock()
	att, ok := rt.servers[sess.ServerID]
	boundDigest, hasSessionDigest := rt.sessionDigests[sess.SessionID]
	rt.mu.Unlock()
	if !ok {
		return TurnResult{}, fmt.Errorf("%w: %s", ErrServerNotFound, sess.ServerID)
	}
	expectedDigest := att.profile.Account.IdentityDigest
	if hasSessionDigest {
		expectedDigest = boundDigest
	}
	if _, err := rt.accounts.VerifyOwnership(ctx, sess.AccountID, sess.AccountGeneration, expectedDigest); err != nil {
		return TurnResult{}, err
	}

	at := &activeTurn{
		turnID: turnID, sessionID: sess.SessionID, serverID: sess.ServerID, nativeID: sess.NativeID,
		owner: approval.CallerOwner{SessionID: sess.SessionID, TurnID: turnID, AccountID: sess.AccountID, Generation: sess.AccountGeneration, Principal: principal},
		st:    state.TurnRunning, client: att.client, provider: account.Provider(sess.Provider), dialectID: sess.Dialect,
	}

	rt.publishMu.Lock()
	rt.mu.Lock()
	closed := rt.closed
	_, liveServer := rt.servers[sess.ServerID]
	rt.mu.Unlock()
	if closed {
		rt.publishMu.Unlock()
		return TurnResult{}, ErrRuntimeClosed
	}
	if !liveServer {
		rt.publishMu.Unlock()
		return TurnResult{}, fmt.Errorf("%w: %s", ErrServerNotFound, sess.ServerID)
	}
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
	if err == nil {
		rt.mu.Lock()
		rt.turns[turnID] = at
		rt.mu.Unlock()
	}
	rt.publishMu.Unlock()
	if err != nil {
		if errors.Is(err, journal.ErrConflict) || errors.Is(err, journal.ErrActiveTurnExists) {
			if dup, hit, dErr := rt.checkTurnDedup(ctx, principal, req.SessionID, reqID, digest); dErr != nil {
				return TurnResult{}, dErr
			} else if hit {
				return dup, nil
			}
		}
		return TurnResult{}, err
	}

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
	// Hold publishMu across Subscribe and SQLite replay so no publisher can slip
	// between them and cause duplicates or pre-return buffer overflow.
	rt.publishMu.Lock()
	defer rt.publishMu.Unlock()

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
	rt.servers = make(map[string]*attachedServer)
	rt.serversByKey = make(map[proc.ServerKey]*attachedServer)
	rt.mu.Unlock()

	// Drain any handleApprovalRequest holding publishMu before failing pending
	// tickets; subsequent requests see rt.closed == true and refuse to register.
	rt.publishMu.Lock()
	rt.mu.Lock()
	turnIDs := make([]string, 0, len(rt.turns))
	for tid := range rt.turns {
		turnIDs = append(turnIDs, tid)
	}
	rt.mu.Unlock()
	for _, tid := range turnIDs {
		rt.approvals.FailTurn(tid, approval.ErrTurnCancelled)
	}
	for _, att := range atts {
		rt.approvals.FailServer(att.srv.ID(), approval.ErrServerLost)
	}
	rt.publishMu.Unlock()

	var firstErr error
	if err := rt.pool.StopAll(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	rt.startWG.Wait()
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
