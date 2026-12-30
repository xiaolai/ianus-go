package runtime

import (
	"context"
	"errors"
	"fmt"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func (rt *Runtime) maxSessionsForDialect(dialectID dialect.DialectID) int {
	if len(rt.cfg.MaxSessionsPerServer) == 0 {
		return 0
	}
	return rt.cfg.MaxSessionsPerServer[dialectID]
}

func (rt *Runtime) reserveServerSessionSlot(ctx context.Context, serverID string, dialectID dialect.DialectID) (func(), error) {
	limit := rt.maxSessionsForDialect(dialectID)
	if limit <= 0 {
		return func() {}, nil
	}

	rt.sessionCapMu.Lock()
	defer rt.sessionCapMu.Unlock()

	active, err := rt.store.CountActiveSessionsForServer(ctx, serverID)
	if err != nil {
		return nil, err
	}

	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		return nil, ErrRuntimeClosed
	}
	if _, ok := rt.servers[serverID]; !ok {
		rt.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrServerNotFound, serverID)
	}
	inflight := rt.inflightSessions[serverID]
	if active+inflight >= limit {
		rt.mu.Unlock()
		return nil, fmt.Errorf("%w: server=%s dialect=%s active=%d limit=%d", ErrServerCapacityExceeded, serverID, dialectID, active+inflight, limit)
	}
	rt.inflightSessions[serverID] = inflight + 1
	rt.mu.Unlock()

	return func() {
		rt.sessionCapMu.Lock()
		rt.mu.Lock()
		if cur := rt.inflightSessions[serverID]; cur <= 1 {
			delete(rt.inflightSessions, serverID)
		} else {
			rt.inflightSessions[serverID] = cur - 1
		}
		rt.mu.Unlock()
		rt.sessionCapMu.Unlock()
	}, nil
}

func (rt *Runtime) forkSession(ctx context.Context, req ForkSessionRequest) (Session, error) {
	rt.mu.Lock()
	closed := rt.closed
	rt.mu.Unlock()
	if closed {
		return Session{}, ErrRuntimeClosed
	}
	if req.SourceSessionID == "" {
		return Session{}, fmt.Errorf("%w: source_session_id required", ErrSessionNotFound)
	}

	src, err := rt.store.GetSession(ctx, req.SourceSessionID)
	if err != nil {
		if errors.Is(err, journal.ErrNotFound) {
			return Session{}, fmt.Errorf("%w: %s", ErrSessionNotFound, req.SourceSessionID)
		}
		return Session{}, err
	}

	rt.mu.Lock()
	att, ok := rt.servers[src.ServerID]
	boundDigest, hasDigest := rt.sessionDigests[src.SessionID]
	rt.mu.Unlock()
	if !ok {
		return Session{}, fmt.Errorf("%w: %s", ErrServerNotFound, src.ServerID)
	}
	expectedDigest := att.profile.Account.IdentityDigest
	if hasDigest {
		expectedDigest = boundDigest
	}
	if _, err := rt.accounts.VerifyOwnership(ctx, src.AccountID, src.AccountGeneration, expectedDigest); err != nil {
		return Session{}, err
	}
	if att.profile.Account.Generation != src.AccountGeneration {
		return Session{}, fmt.Errorf("%w: server generation=%d source=%d", state.ErrGenerationMismatch, att.profile.Account.Generation, src.AccountGeneration)
	}
	if state.SessionState(src.State) == state.SessionClosed {
		return Session{}, fmt.Errorf("%w: source session %s is closed", ErrSessionNotFound, src.SessionID)
	}
	if src.NativeID == "" {
		return Session{}, fmt.Errorf("%w: source session %s has no native_id", ErrUnsupportedCapability, src.SessionID)
	}

	forkClient, ok := att.client.(dialect.ForkClient)
	if !ok || !att.info.Capabilities.Fork {
		return Session{}, fmt.Errorf("%w: dialect %s does not support session/fork", ErrUnsupportedCapability, att.key.Dialect)
	}

	releaseSlot, err := rt.reserveServerSessionSlot(ctx, src.ServerID, dialect.DialectID(att.key.Dialect))
	if err != nil {
		return Session{}, err
	}
	defer releaseSlot()

	sid := req.SessionID
	if sid == "" {
		sid = fmt.Sprintf("sess-%d-%d", rt.now().UnixNano(), rt.nextSessionID.Add(1))
	}
	cwd := req.CWD
	if cwd == "" {
		cwd = src.CWD
	}

	nativeID, err := forkClient.ForkSession(ctx, dialect.ForkSessionRequest{
		SessionID:      sid,
		SourceNativeID: src.NativeID,
		CWD:            cwd,
		Model:          req.Model,
	})
	if err != nil {
		return Session{}, err
	}

	var saved journal.SessionRecord
	rt.publishMu.Lock()
	_, err = rt.store.CommitAndPublish(ctx, func(tx *journal.Tx) ([]journal.ActivityRecord, error) {
		var cErr error
		saved, cErr = tx.CreateSession(ctx, journal.SessionRecord{
			SessionID:         sid,
			ServerID:          src.ServerID,
			AccountID:         att.profile.Account.AccountID,
			Provider:          string(att.profile.Account.Provider),
			Dialect:           att.key.Dialect,
			AccountGeneration: att.profile.Account.Generation,
			NativeID:          nativeID,
			IsolationMode:     uint8(att.profile.Account.Mode),
			CWD:               cwd,
			State:             uint8(state.SessionActive),
		})
		if cErr != nil {
			return nil, cErr
		}
		return []journal.ActivityRecord{{
			ServerID:  src.ServerID,
			SessionID: sid,
			AccountID: att.profile.Account.AccountID,
			Provider:  string(att.profile.Account.Provider),
			Dialect:   att.key.Dialect,
			Level:     uint8(activity.LevelL0),
			Kind:      string(activity.KindSessionState),
			Payload: mustJSON(map[string]any{
				"state":                  state.SessionActive,
				"forked_from_session_id": src.SessionID,
				"forked_from_native_id":  src.NativeID,
				"native_id":              nativeID,
			}),
		}}, nil
	}, rt.publishCommitted)
	rt.publishMu.Unlock()
	if err != nil {
		if nativeID != "" {
			_ = att.client.CloseSession(context.WithoutCancel(ctx), nativeID)
		}
		return Session{}, err
	}

	rt.mu.Lock()
	rt.sessionDigests[sid] = att.profile.Account.IdentityDigest
	rt.mu.Unlock()
	return sessionFromJournal(saved), nil
}
