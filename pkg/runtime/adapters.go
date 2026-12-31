package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

// journalAccountStore adapts *journal.Store to account.Store.
type journalAccountStore struct {
	store *journal.Store
}

func (a *journalAccountStore) RegisterAccountTx(ctx context.Context, req account.RegisterRequest, checkOverlap func(existingDirs []string) error) (account.Account, error) {
	rec, err := a.store.RegisterAccountTx(ctx, journal.AccountRecord{
		AccountID:      req.AccountID,
		Provider:       string(req.Provider),
		IsolationMode:  uint8(req.Mode),
		ProfileDir:     req.ProfileDir,
		AuthState:      uint8(req.AuthState),
		IdentityDigest: req.IdentityDigest,
		BackendEnvRef:  req.BackendEnvRef,
	}, checkOverlap)
	if err != nil {
		return account.Account{}, mapJournalAccountErr(err)
	}
	return accountFromJournal(rec), nil
}

func (a *journalAccountStore) GetAccount(ctx context.Context, accountID string) (account.Account, error) {
	rec, err := a.store.GetAccount(ctx, accountID)
	if err != nil {
		return account.Account{}, mapJournalAccountErr(err)
	}
	return accountFromJournal(rec), nil
}

func (a *journalAccountStore) ListAccounts(ctx context.Context, provider account.Provider) ([]account.Account, error) {
	recs, err := a.store.ListAccounts(ctx, string(provider))
	if err != nil {
		return nil, mapJournalAccountErr(err)
	}
	out := make([]account.Account, 0, len(recs))
	for _, rec := range recs {
		out = append(out, accountFromJournal(rec))
	}
	return out, nil
}

func (a *journalAccountStore) UpdateAuthState(ctx context.Context, accountID string, auth state.AuthState, identityDigest string) (account.Account, error) {
	rec, err := a.store.UpdateAuthState(ctx, accountID, 0, uint8(auth), identityDigest)
	if err != nil {
		return account.Account{}, mapJournalAccountErr(err)
	}
	return accountFromJournal(rec), nil
}

func (a *journalAccountStore) LogoutAtomic(ctx context.Context, accountID string) (account.Account, int, error) {
	rec, fenced, err := a.store.LogoutAccountAtomic(ctx, accountID, 0)
	if err != nil {
		return account.Account{}, 0, mapJournalAccountErr(err)
	}
	return accountFromJournal(rec), fenced, nil
}

func (a *journalAccountStore) QuarantineAtomic(ctx context.Context, accountID string, note string) (account.Account, int, error) {
	rec, fenced, err := a.store.QuarantineAccountAtomic(ctx, accountID, 0, note)
	if err != nil {
		return account.Account{}, 0, mapJournalAccountErr(err)
	}
	return accountFromJournal(rec), fenced, nil
}

func (a *journalAccountStore) HasActiveNativeSlot(ctx context.Context, provider account.Provider, excludeAccountID string) (bool, error) {
	return a.store.HasActiveNativeSlot(ctx, string(provider), excludeAccountID)
}

func accountFromJournal(rec journal.AccountRecord) account.Account {
	return account.Account{
		AccountID:      rec.AccountID,
		Provider:       account.Provider(rec.Provider),
		Mode:           state.IsolationMode(rec.IsolationMode),
		ProfileDir:     rec.ProfileDir,
		Generation:     rec.Generation,
		AuthState:      state.AuthState(rec.AuthState),
		IdentityDigest: rec.IdentityDigest,
		Quarantined:    rec.Quarantined,
		BackendEnvRef:  rec.BackendEnvRef,
	}
}

func mapJournalAccountErr(err error) error {
	switch {
	case errors.Is(err, journal.ErrSingleSlotNativeConflict):
		return fmt.Errorf("%w: %w", state.ErrSingleSlotNativeConflict, err)
	case errors.Is(err, journal.ErrGenerationMismatch):
		return fmt.Errorf("%w: %w", state.ErrGenerationMismatch, err)
	default:
		return err
	}
}

// journalLeaseStore adapts *journal.Store to proc.LeaseStore.
type journalLeaseStore struct {
	store   *journal.Store
	clock   state.Clock
	nextSeq atomic.Uint64

	mu      sync.RWMutex
	byLock  map[string]proc.ServerKey
	bySrvID map[string]proc.ServerKey
}

func newJournalLeaseStore(store *journal.Store, clock state.Clock) *journalLeaseStore {
	return &journalLeaseStore{
		store:   store,
		clock:   clock,
		byLock:  make(map[string]proc.ServerKey),
		bySrvID: make(map[string]proc.ServerKey),
	}
}

func (l *journalLeaseStore) registerKey(key proc.ServerKey) {
	l.mu.Lock()
	l.byLock["server:"+key.String()] = key
	l.mu.Unlock()
}

func (l *journalLeaseStore) bindServerID(serverID string, key proc.ServerKey) {
	l.mu.Lock()
	l.bySrvID[serverID] = key
	l.mu.Unlock()
}

func (l *journalLeaseStore) lookupKey(serverID string) (proc.ServerKey, bool) {
	l.mu.RLock()
	k, ok := l.bySrvID[serverID]
	l.mu.RUnlock()
	return k, ok
}

func (l *journalLeaseStore) evictServerID(serverID string) {
	l.mu.Lock()
	delete(l.bySrvID, serverID)
	l.mu.Unlock()
}

func (l *journalLeaseStore) AcquireLease(ctx context.Context, serverID, turnID string, id proc.ProcessIdentity, lockKey string) (string, error) {
	l.mu.RLock()
	key, hasKey := l.byLock[lockKey]
	l.mu.RUnlock()
	if hasKey {
		l.bindServerID(serverID, key)
		if _, err := l.store.UpsertServer(ctx, journal.ServerRecord{
			ServerID:       serverID,
			Dialect:        key.Dialect,
			Provider:       key.Provider,
			AccountID:      key.AccountID,
			IsolationScope: key.IsolationScope,
			State:          uint8(state.ServerStarting),
			PID:            id.PID,
			PGID:           id.PGID,
			OSStartTime:    id.OSStartTime,
		}); err != nil {
			return "", err
		}
	}

	now := time.Now().UTC().UnixNano()
	if l.clock != nil {
		now = l.clock.Now().UTC().UnixNano()
	}
	leaseID := fmt.Sprintf("lease-%s-%d-%d", serverID, now, l.nextSeq.Add(1))
	saved, err := l.store.AcquireLease(ctx, journal.LeaseRecord{
		LeaseID:     leaseID,
		ServerID:    serverID,
		TurnID:      turnID,
		PID:         id.PID,
		PGID:        id.PGID,
		OSStartTime: id.OSStartTime,
		LockKey:     lockKey,
		Status:      journal.LeaseStatusActive,
	})
	if err != nil {
		return "", err
	}
	return saved.LeaseID, nil
}

func (l *journalLeaseStore) ReleaseLease(ctx context.Context, leaseID string, status string) error {
	return l.store.ReleaseLease(ctx, leaseID, status)
}

func (l *journalLeaseStore) UpdateServerPID(ctx context.Context, serverID string, id proc.ProcessIdentity, st state.ServerState, attempts uint64, lastErr string) error {
	err := l.store.UpdateServerPID(ctx, serverID, id.PID, id.PGID, id.OSStartTime, uint8(st), attempts, lastErr)
	if errors.Is(err, journal.ErrNotFound) {
		if key, ok := l.lookupKey(serverID); ok {
			_, upsertErr := l.store.UpsertServer(ctx, journal.ServerRecord{
				ServerID:        serverID,
				Dialect:         key.Dialect,
				Provider:        key.Provider,
				AccountID:       key.AccountID,
				IsolationScope:  key.IsolationScope,
				State:           uint8(st),
				RestartAttempts: attempts,
				LastError:       lastErr,
				PID:             id.PID,
				PGID:            id.PGID,
				OSStartTime:     id.OSStartTime,
			})
			return upsertErr
		}
	}
	return err
}

func profileToDialect(rp account.ResolvedProfile) dialect.Profile {
	return dialect.Profile{
		AccountID:      rp.Account.AccountID,
		Provider:       dialect.Provider(rp.Account.Provider),
		Mode:           rp.Account.Mode,
		IsolationScope: rp.IsolationScope,
		VendorHome:     rp.VendorHome,
		HomeDir:        rp.HomeDir,
		XDGConfigDir:   rp.XDGConfigDir,
		XDGDataDir:     rp.XDGDataDir,
		XDGCacheDir:    rp.XDGCacheDir,
		XDGStateDir:    rp.XDGStateDir,
		TmpDir:         rp.TmpDir,
		AgyAppDataRel:  rp.AgyAppDataRel,
		GrokLeaderSock: rp.GrokLeaderSock,
		Env:            rp.Env,
	}
}

func planToProc(plan dialect.LaunchPlan) proc.LaunchSpec {
	return proc.LaunchSpec{
		Binary: plan.Binary,
		Args:   plan.Args,
		Env:    plan.Env,
		Dir:    plan.Dir,
	}
}

func approvalToDialectDecision(dec approval.Decision) dialect.ApprovalDecision {
	var kind dialect.ApprovalDecisionKind
	switch dec.Kind {
	case approval.DecisionAllowOnce:
		kind = dialect.ApprovalAllowOnce
	case approval.DecisionAllowSession:
		kind = dialect.ApprovalAllowSession
	case approval.DecisionDeny:
		kind = dialect.ApprovalDeny
	case approval.DecisionCancel:
		kind = dialect.ApprovalCancel
	}
	return dialect.ApprovalDecision{
		Kind:     kind,
		OptionID: dec.OptionID,
		Reason:   dec.Reason,
		Actor:    dec.Actor,
		Answers:  dec.Answers,
	}
}

func envToJournal(e activity.Envelope) journal.ActivityRecord {
	var ts int64
	if !e.TS.IsZero() {
		ts = e.TS.UTC().UnixNano()
	}
	return journal.ActivityRecord{
		TS:        ts,
		ServerID:  e.ServerID,
		SessionID: e.SessionID,
		TurnID:    e.TurnID,
		AccountID: e.AccountID,
		Provider:  e.Provider,
		Dialect:   e.Dialect,
		Level:     uint8(e.Level),
		Kind:      string(e.Kind),
		Payload:   e.Payload,
		Raw:       e.Raw,
		Redacted:  e.Redacted,
	}
}

func envFromJournal(rec journal.ActivityRecord) activity.Envelope {
	return activity.Envelope{
		Seq:       rec.Seq,
		TS:        time.Unix(0, rec.TS).UTC(),
		ServerID:  rec.ServerID,
		SessionID: rec.SessionID,
		TurnID:    rec.TurnID,
		AccountID: rec.AccountID,
		Provider:  rec.Provider,
		Dialect:   rec.Dialect,
		Level:     activity.Level(rec.Level),
		Kind:      activity.Kind(rec.Kind),
		Redacted:  rec.Redacted,
		Payload:   rec.Payload,
		Raw:       rec.Raw,
	}
}

func activityFilterToJournal(f activity.Filter) journal.ActivityFilter {
	kinds := make([]string, len(f.Kinds))
	for i, k := range f.Kinds {
		kinds[i] = string(k)
	}
	return journal.ActivityFilter{
		ServerID:  f.ServerID,
		SessionID: f.SessionID,
		TurnID:    f.TurnID,
		AccountID: f.AccountID,
		MaxLevel:  journal.LevelPtr(uint8(f.MaxLevel)),
		Kinds:     kinds,
	}
}

func sessionFromJournal(rec journal.SessionRecord) Session {
	return Session{
		SessionID:         rec.SessionID,
		ServerID:          rec.ServerID,
		AccountID:         rec.AccountID,
		Provider:          account.Provider(rec.Provider),
		Dialect:           rec.Dialect,
		AccountGeneration: rec.AccountGeneration,
		NativeID:          rec.NativeID,
		IsolationMode:     state.IsolationMode(rec.IsolationMode),
		CWD:               rec.CWD,
		State:             state.SessionState(rec.State),
	}
}

// busEventSink implements dialect.EventSink with strict commit-before-broadcast.
type busEventSink struct {
	rt *Runtime
}

func isRuntimeOwnedActivityKind(kind activity.Kind) bool {
	switch kind {
	case activity.KindTurnStarted, activity.KindTurnCompleted, activity.KindTurnFailed,
		activity.KindTurnCancelled, activity.KindTurnLost, activity.KindApprovalReq,
		activity.KindQuotaObserved, activity.KindAccountStatus:
		return true
	case activity.KindServerState, activity.KindSessionState, activity.KindMessageDelta,
		activity.KindMessageCompleted, activity.KindThoughtDelta, activity.KindToolStarted, activity.KindToolUpdated,
		activity.KindToolCompleted, activity.KindSubagentStarted, activity.KindSubagentDone,
		activity.KindApprovalRes, activity.KindUsageUpdated, activity.KindPlanUpdated,
		activity.KindRawFrame, activity.KindDiagnosticStderr, activity.KindSubscriberLagged:
		return false
	default:
		return false
	}
}

func (s busEventSink) Emit(env activity.Envelope) {
	// Runtime is the sole publisher of canonical turn lifecycle and
	// approval.requested events (with approval_id + generation) after commit.
	if isRuntimeOwnedActivityKind(env.Kind) {
		return
	}
	s.rt.publishEnvelope(context.Background(), env)
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return b
}
