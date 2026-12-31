package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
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
	if len(req.Env) > 0 {
		return Session{}, fmt.Errorf("%w: openSession env overrides not supported by dialects", dialect.ErrUnsupported)
	}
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
	if req.ServerOpts.DialectOverride != "" && att.key.Dialect != string(req.ServerOpts.DialectOverride) {
		return Session{}, fmt.Errorf("%w: server %s uses dialect %q, requested %q", ErrDialectNotFound, serverID, att.key.Dialect, req.ServerOpts.DialectOverride)
	}
	sid := req.SessionID
	if sid == "" {
		sid = fmt.Sprintf("sess-%d-%d", rt.now().UnixNano(), rt.nextSessionID.Add(1))
	}
	if _, err := rt.accounts.VerifyOwnership(ctx, att.profile.Account.AccountID, att.profile.Account.Generation, att.profile.Account.IdentityDigest); err != nil {
		return Session{}, err
	}
	releaseSlot, commitSlot, err := rt.reserveServerSessionSlot(ctx, serverID, dialect.DialectID(att.key.Dialect))
	if err != nil {
		return Session{}, err
	}
	defer releaseSlot()

	var (
		nativeID   string
		startedNew bool
	)
	if req.ResumeNativeID != "" {
		nativeID = req.ResumeNativeID
		err = att.client.ResumeSession(ctx, dialect.ResumeSessionRequest{SessionID: sid, NativeID: nativeID, CWD: req.CWD})
	} else {
		nativeID, err = att.client.StartSession(ctx, dialect.StartSessionRequest{SessionID: sid, CWD: req.CWD, Model: req.Model, Env: req.Env})
		startedNew = err == nil
	}
	if err != nil {
		return Session{}, err
	}
	var rec journal.SessionRecord
	err = commitSlot(func() error {
		var cErr error
		rec, cErr = rt.store.CreateSession(ctx, journal.SessionRecord{
			SessionID: sid, ServerID: serverID, AccountID: att.profile.Account.AccountID,
			Provider: string(att.profile.Account.Provider), Dialect: att.key.Dialect,
			AccountGeneration: att.profile.Account.Generation, NativeID: nativeID,
			IsolationMode: uint8(att.profile.Account.Mode), CWD: req.CWD, State: uint8(state.SessionActive),
		})
		return cErr
	})
	if err != nil {
		if startedNew && nativeID != "" {
			_ = att.client.CloseSession(context.WithoutCancel(ctx), nativeID)
		}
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
		res := TurnResult{
			TurnID:          existing.TurnID,
			SessionID:       existing.SessionID,
			State:           state.TurnState(existing.State),
			CommittedOutput: existing.CommittedOutput,
			Deduplicated:    true,
		}
		if res.State.IsTerminal() {
			if recOut, rErr := rt.ReconstructTurnOutcome(ctx, existing.TurnID); rErr == nil && recOut.Evidence != ReplayEvidenceInsufficient {
				var summary string
				summaryTrunc := recOut.SummaryTruncated
				if recOut.State != state.TurnCompleted {
					summaryTrunc = false
				} else if recOut.Output != "" {
					b := dialect.NewBoundedUTF8(dialect.MaxSummaryBytes)
					b.WriteString(recOut.Output)
					summary = b.String()
					summaryTrunc = recOut.SummaryTruncated || b.Truncated()
				}
				res.Result = dialect.TurnResult{
					Status:           recOut.Status,
					StopReason:       recOut.StopReason,
					Summary:          summary,
					SummaryTruncated: summaryTrunc,
					Output:           recOut.Output,
					OutputSource:     recOut.OutputSource,
					OutputItemID:     recOut.OutputItemID,
					OutputBytes:      recOut.OutputBytes,
					OutputTruncated:  recOut.OutputTruncated,
					ErrorCode:        recOut.ErrorCode,
					Error:            recOut.Error,
					Conflict:         recOut.Conflict,
				}
			}
		}
		return res, true, nil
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
	// Hold publishMu only to subscribe and snapshot hiSeq so replay paging
	// never stalls live publishers, while sub captures strictly seq > hiSeq.
	rt.publishMu.Lock()
	sub := rt.bus.Subscribe(filter, rt.cfg.BusBufferSize)
	hiSeq, err := rt.store.LatestSeq(ctx)
	rt.publishMu.Unlock()
	if err != nil {
		sub.Close()
		return nil, nil, err
	}
	if hiSeq <= afterSeq {
		return nil, sub, nil
	}

	jf := activityFilterToJournal(filter)
	jf.MaxSeq = hiSeq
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
		if cursor >= hiSeq {
			break
		}
	}
	return history, sub, nil
}

func snapshotServer(att *attachedServer) ServerInfo {
	id := att.srv.Identity()
	return ServerInfo{
		ServerID: att.srv.ID(), Dialect: att.key.Dialect, Provider: att.profile.Account.Provider,
		AccountID: att.profile.Account.AccountID, IsolationScope: att.key.IsolationScope,
		State: att.srv.State(), PID: id.PID, PGID: id.PGID, OSStartTime: id.OSStartTime, Protocol: att.info,
	}
}
