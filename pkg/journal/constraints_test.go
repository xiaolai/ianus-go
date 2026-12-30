package journal

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"
)

func seedGraph(t *testing.T, ctx context.Context, store *Store, baseDir string) (AccountRecord, ServerRecord, SessionRecord) {
	t.Helper()
	acct, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-1",
		Provider:      "codex",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(baseDir, "acct-1"),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("RegisterAccountTx: %v", err)
	}
	srv, err := store.UpsertServer(ctx, ServerRecord{
		ServerID:       "srv-1",
		Dialect:        "codexapp-v1",
		Provider:       "codex",
		AccountID:      acct.AccountID,
		IsolationScope: "isolated:acct-1",
		State:          ServerReady,
		PID:            1001,
		PGID:           1001,
		OSStartTime:    500,
	})
	if err != nil {
		t.Fatalf("UpsertServer: %v", err)
	}
	sess, err := store.CreateSession(ctx, SessionRecord{
		SessionID:         "sess-1",
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		Provider:          "codex",
		Dialect:           "codexapp-v1",
		AccountGeneration: acct.Generation,
		NativeID:          "native-1",
		IsolationMode:     IsolationIsolated,
		CWD:               baseDir,
		State:             SessionActive,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	return acct, srv, sess
}

func TestPartialUniqueIndexesAndDedup(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})
	baseDir := filepath.Dir(dbPath)
	acct, srv, sess := seedGraph(t, ctx, store, baseDir)

	d1 := sha256.Sum256([]byte("req-1"))
	d2 := sha256.Sum256([]byte("req-2"))

	// First active turn succeeds.
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-1",
		SessionID:         sess.SessionID,
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "user-1",
		RequestID:         "r1",
		RequestDigest:     d1,
		State:             TurnRunning,
	}); err != nil {
		t.Fatalf("CreateTurn turn-1: %v", err)
	}

	// Second active turn on the same session is rejected by idx_turns_active_session.
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-2",
		SessionID:         sess.SessionID,
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "user-1",
		RequestID:         "r2",
		RequestDigest:     d2,
		State:             TurnAwaitingApproval,
	}); !errors.Is(err, ErrActiveTurnExists) {
		t.Fatalf("second active turn err = %v, want ErrActiveTurnExists", err)
	}

	// Completing turn-1 frees the active turn slot and preserves committed_output monotonicity.
	expRunning := TurnRunning
	updated, _, err := store.CommitTurnTransition(ctx, TurnTransition{
		TurnID:        "turn-1",
		ExpectedGen:   acct.Generation,
		ExpectedState: &expRunning,
		NextState:     TurnCompleted,
		Committed:     true,
		Activities:    []ActivityRecord{{Level: LevelL0, Kind: "turn.completed"}},
	}, nil)
	if err != nil || !updated.CommittedOutput || updated.CompletedAt == nil {
		t.Fatalf("CommitTurnTransition = (%+v, %v)", updated, err)
	}

	// Attempting to clear committed_output back to false must stay true.
	if _, _, err := store.CommitTurnTransition(ctx, TurnTransition{
		TurnID:    "turn-1",
		NextState: TurnCompleted,
		Committed: false,
	}, nil); err != nil {
		t.Fatalf("second CommitTurnTransition: %v", err)
	}
	recheck, err := store.GetTurn(ctx, "turn-1")
	if err != nil || !recheck.CommittedOutput {
		t.Fatalf("committed_output regressed: %+v, err=%v", recheck, err)
	}

	// Duplicate (principal, session_id, request_id) fails with ErrConflict even after completion.
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-dup",
		SessionID:         sess.SessionID,
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "user-1",
		RequestID:         "r1",
		RequestDigest:     d1,
		State:             TurnRunning,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate request key err = %v, want ErrConflict", err)
	}

	// Now a fresh request_id can start an active turn on sess-1.
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-2",
		SessionID:         sess.SessionID,
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "user-1",
		RequestID:         "r2",
		RequestDigest:     d2,
		State:             TurnRunning,
	}); err != nil {
		t.Fatalf("CreateTurn turn-2 after completion: %v", err)
	}

	// Single-slot native constraint: second non-logged-out native account rejected.
	native1, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "native-a",
		Provider:      "grok",
		IsolationMode: IsolationNative,
		ProfileDir:    filepath.Join(baseDir, "grok-native-a"),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("Register native-a: %v", err)
	}
	taken, err := store.HasActiveNativeSlot(ctx, "grok", "native-b")
	if err != nil || !taken {
		t.Fatalf("HasActiveNativeSlot = (%v, %v), want (true, nil)", taken, err)
	}
	if _, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "native-b",
		Provider:      "grok",
		IsolationMode: IsolationNative,
		ProfileDir:    filepath.Join(baseDir, "grok-native-b"),
		AuthState:     AuthUnverified,
	}, nil); !errors.Is(err, ErrSingleSlotNativeConflict) {
		t.Fatalf("second native err = %v, want ErrSingleSlotNativeConflict", err)
	}

	// Logging out native-a frees the single_slot_native index.
	if _, _, err := store.LogoutAccountAtomic(ctx, native1.AccountID, 1); err != nil {
		t.Fatalf("LogoutAccountAtomic native-a: %v", err)
	}
	if _, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "native-b",
		Provider:      "grok",
		IsolationMode: IsolationNative,
		ProfileDir:    filepath.Join(baseDir, "grok-native-b"),
		AuthState:     AuthLoggedIn,
	}, nil); err != nil {
		t.Fatalf("Register native-b after logout: %v", err)
	}

	// Duplicate native session binding fails with ErrConflict.
	if _, err := store.CreateSession(ctx, SessionRecord{
		SessionID:         "sess-dup-native",
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		Provider:          "codex",
		Dialect:           "codexapp-v1",
		AccountGeneration: acct.Generation,
		NativeID:          "native-1",
		IsolationMode:     IsolationIsolated,
		CWD:               baseDir,
		State:             SessionActive,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate native session err = %v, want ErrConflict", err)
	}
}

func TestGenerationFencingAndOverlapCheck(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})
	baseDir := filepath.Dir(dbPath)
	acct, srv, sess := seedGraph(t, ctx, store, baseDir)

	// checkOverlap runs inside BEGIN IMMEDIATE with existing dirs.
	var seen []string
	_, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-overlap",
		Provider:      "codex",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(baseDir, "acct-1", "nested"),
		AuthState:     AuthLoggedIn,
	}, func(existing []string) error {
		seen = append(seen, existing...)
		return errors.New("overlap detected")
	})
	if err == nil || len(seen) != 1 || seen[0] != acct.ProfileDir {
		t.Fatalf("overlap check got err=%v seen=%v", err, seen)
	}

	// Quarantine bumps generation and fences active session to SessionClosed.
	qAcct, fenced, err := store.QuarantineAccountAtomic(ctx, acct.AccountID, 1, "compromised")
	if err != nil || !qAcct.Quarantined || qAcct.Generation != 2 || fenced != 1 {
		t.Fatalf("QuarantineAccountAtomic = (%+v, fenced=%d, err=%v)", qAcct, fenced, err)
	}
	gotSess, err := store.GetSession(ctx, sess.SessionID)
	if err != nil || gotSess.State != SessionClosed {
		t.Fatalf("session after quarantine = (%+v, %v), want Closed", gotSess, err)
	}

	// Stale generation writes fail closed.
	if _, err := store.UpdateAuthState(ctx, acct.AccountID, 1, AuthLoggedIn, "dig"); !errors.Is(err, ErrGenerationMismatch) {
		t.Fatalf("stale UpdateAuthState err = %v, want ErrGenerationMismatch", err)
	}
	if _, err := store.CreateSession(ctx, SessionRecord{
		SessionID:         "sess-stale",
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		Provider:          "codex",
		Dialect:           "codexapp-v1",
		AccountGeneration: 1,
		IsolationMode:     IsolationIsolated,
		CWD:               baseDir,
		State:             SessionActive,
	}); !errors.Is(err, ErrGenerationMismatch) {
		t.Fatalf("stale CreateSession err = %v, want ErrGenerationMismatch", err)
	}
	if err := store.UpdateSessionState(ctx, sess.SessionID, 1, SessionActive, ""); !errors.Is(err, ErrGenerationMismatch) {
		t.Fatalf("stale UpdateSessionState err = %v, want ErrGenerationMismatch", err)
	}
	d := sha256.Sum256([]byte("stale-turn"))
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-stale",
		SessionID:         sess.SessionID,
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: 1,
		Principal:         "u",
		RequestID:         "r-stale",
		RequestDigest:     d,
		State:             TurnRunning,
	}); !errors.Is(err, ErrGenerationMismatch) {
		t.Fatalf("stale CreateTurn err = %v, want ErrGenerationMismatch", err)
	}
}
