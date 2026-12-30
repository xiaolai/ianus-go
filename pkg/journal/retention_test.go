package journal

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func seedRetentionAccount(t *testing.T, ctx context.Context, st *Store, id string) {
	t.Helper()
	_, err := st.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     id,
		Provider:      "codex",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(filepath.Dir(st.Path()), id),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("RegisterAccountTx(%s): %v", id, err)
	}
}

func seedRetentionServer(t *testing.T, ctx context.Context, st *Store, serverID, accountID string, state uint8) {
	t.Helper()
	_, err := st.UpsertServer(ctx, ServerRecord{
		ServerID:       serverID,
		Dialect:        "codexapp",
		Provider:       "codex",
		AccountID:      accountID,
		IsolationScope: "isolated",
		State:          state,
	})
	if err != nil {
		t.Fatalf("UpsertServer(%s): %v", serverID, err)
	}
}

func seedRetentionSession(t *testing.T, ctx context.Context, st *Store, sessionID, serverID, accountID string, state uint8) {
	t.Helper()
	_, err := st.CreateSession(ctx, SessionRecord{
		SessionID:         sessionID,
		ServerID:          serverID,
		AccountID:         accountID,
		Provider:          "codex",
		Dialect:           "codexapp",
		AccountGeneration: 1,
		IsolationMode:     IsolationIsolated,
		CWD:               "/tmp",
		State:             state,
	})
	if err != nil {
		t.Fatalf("CreateSession(%s): %v", sessionID, err)
	}
}

func createRetentionTurn(t *testing.T, ctx context.Context, st *Store, turnID, sessionID, serverID, accountID string, state uint8) {
	t.Helper()
	_, err := st.CreateTurn(ctx, TurnRecord{
		TurnID:            turnID,
		SessionID:         sessionID,
		ServerID:          serverID,
		AccountID:         accountID,
		AccountGeneration: 1,
		Principal:         "local",
		RequestID:         turnID,
		RequestDigest:     sha256.Sum256([]byte(turnID)),
		State:             state,
	})
	if err != nil {
		t.Fatalf("CreateTurn(%s): %v", turnID, err)
	}
}

func requireSeqUint64(t *testing.T, seq int64) uint64 {
	t.Helper()
	if seq <= 0 {
		t.Fatalf("expected positive seq, got %d", seq)
	}
	u, err := strconv.ParseUint(strconv.FormatInt(seq, 10), 10, 64)
	if err != nil {
		t.Fatalf("ParseUint(%d): %v", seq, err)
	}
	return u
}

func appendRetentionActivity(t *testing.T, ctx context.Context, st *Store, serverID, sessionID, turnID, accountID, kind string) int64 {
	t.Helper()
	rec, err := st.CommitActivity(ctx, ActivityRecord{
		ServerID:  serverID,
		SessionID: sessionID,
		TurnID:    turnID,
		AccountID: accountID,
		Provider:  "codex",
		Dialect:   "codexapp",
		Level:     LevelL1,
		Kind:      kind,
		Payload:   json.RawMessage(`{"ok":true}`),
	}, nil)
	if err != nil {
		t.Fatalf("CommitActivity(%s): %v", kind, err)
	}
	return rec.Seq
}

func TestPruneActivitiesProtectsActiveEntitiesAndLeases(t *testing.T) {
	ctx := context.Background()
	st, _, clk := openTestStore(t, Options{})
	seedRetentionAccount(t, ctx, st, "acct-1")

	// 1. Non-terminal servers (Starting, Ready, Degraded, Restarting).
	seedRetentionServer(t, ctx, st, "srv-ready", "acct-1", ServerReady)
	seedRetentionServer(t, ctx, st, "srv-degraded", "acct-1", ServerDegraded)

	// 2. Stopped server with non-closed sessions (Active, Detached, Resuming).
	seedRetentionServer(t, ctx, st, "srv-stopped-sess", "acct-1", ServerStopped)
	seedRetentionSession(t, ctx, st, "sess-active", "srv-stopped-sess", "acct-1", SessionActive)
	seedRetentionSession(t, ctx, st, "sess-detached", "srv-stopped-sess", "acct-1", SessionDetached)
	seedRetentionSession(t, ctx, st, "sess-resuming", "srv-stopped-sess", "acct-1", SessionResuming)

	// 3. Stopped server + closed session + non-terminal turn.
	seedRetentionServer(t, ctx, st, "srv-stopped-turn", "acct-1", ServerStopped)
	seedRetentionSession(t, ctx, st, "sess-closed-turn", "srv-stopped-turn", "acct-1", SessionClosed)
	createRetentionTurn(t, ctx, st, "turn-awaiting", "sess-closed-turn", "srv-stopped-turn", "acct-1", TurnAwaitingApproval)

	// 4. Stopped server + closed session + completed turn + active lease.
	seedRetentionServer(t, ctx, st, "srv-lease", "acct-1", ServerStopped)
	seedRetentionSession(t, ctx, st, "sess-lease", "srv-lease", "acct-1", SessionClosed)
	createRetentionTurn(t, ctx, st, "turn-lease-done", "sess-lease", "srv-lease", "acct-1", TurnCompleted)
	if _, err := st.AcquireLease(ctx, LeaseRecord{
		LeaseID:  "lease-live",
		ServerID: "srv-lease",
		TurnID:   "turn-lease-done",
		PID:      1234,
		PGID:     1234,
		LockKey:  "lock-live",
		Status:   LeaseStatusActive,
	}); err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}

	// 5. Fully terminal server, closed session, completed turn, released lease.
	seedRetentionServer(t, ctx, st, "srv-done", "acct-1", ServerStopped)
	seedRetentionSession(t, ctx, st, "sess-done", "srv-done", "acct-1", SessionClosed)
	createRetentionTurn(t, ctx, st, "turn-done", "sess-done", "srv-done", "acct-1", TurnCompleted)
	if _, err := st.AcquireLease(ctx, LeaseRecord{
		LeaseID:  "lease-released",
		ServerID: "srv-done",
		TurnID:   "turn-done",
		PID:      1235,
		PGID:     1235,
		LockKey:  "lock-released",
		Status:   LeaseStatusReleased,
	}); err != nil {
		t.Fatalf("AcquireLease released: %v", err)
	}

	// Protected rows (seqs 1..8).
	s1 := appendRetentionActivity(t, ctx, st, "srv-ready", "", "", "acct-1", "srv.ready")
	s2 := appendRetentionActivity(t, ctx, st, "srv-degraded", "", "", "acct-1", "srv.degraded")
	s3 := appendRetentionActivity(t, ctx, st, "srv-stopped-sess", "sess-active", "", "acct-1", "sess.active")
	s4 := appendRetentionActivity(t, ctx, st, "srv-stopped-sess", "sess-detached", "", "acct-1", "sess.detached")
	s5 := appendRetentionActivity(t, ctx, st, "srv-stopped-sess", "sess-resuming", "", "acct-1", "sess.resuming")
	s6 := appendRetentionActivity(t, ctx, st, "srv-stopped-turn", "sess-closed-turn", "turn-awaiting", "acct-1", "turn.awaiting")
	s7 := appendRetentionActivity(t, ctx, st, "srv-lease", "sess-lease", "turn-lease-done", "acct-1", "lease.live")
	s8 := appendRetentionActivity(t, ctx, st, "srv-stopped-sess", "", "", "acct-1", "srv.unreconciled")

	// Prunable terminal rows (seqs 9..11).
	_ = appendRetentionActivity(t, ctx, st, "srv-done", "sess-done", "turn-done", "acct-1", "turn.done.1")
	_ = appendRetentionActivity(t, ctx, st, "srv-done", "sess-done", "turn-done", "acct-1", "turn.done.2")
	_ = appendRetentionActivity(t, ctx, st, "", "", "", "acct-1", "global.old")

	clk.Advance(48 * time.Hour)

	// Dry-run must match real run counts without mutating.
	dry, err := st.PruneActivities(ctx, PruneOptions{
		OlderThan: 24 * time.Hour,
		DryRun:    true,
	})
	if err != nil {
		t.Fatalf("PruneActivities DryRun: %v", err)
	}
	if dry.ActivitiesDeleted != 3 || dry.ProtectedRows != 8 || dry.FirstRemainingSeq != requireSeqUint64(t, s1) {
		t.Fatalf("DryRun = %+v, want deleted=3 protected=8 first=%d", dry, s1)
	}

	allBefore, err := st.ReadFrom(ctx, 0, ActivityFilter{}, 100)
	if err != nil {
		t.Fatalf("ReadFrom before prune: %v", err)
	}
	if len(allBefore) != 11 {
		t.Fatalf("DryRun mutated rows: got %d, want 11", len(allBefore))
	}

	res, err := st.PruneActivities(ctx, PruneOptions{
		OlderThan: 24 * time.Hour,
	})
	if err != nil {
		t.Fatalf("PruneActivities: %v", err)
	}
	if res != dry {
		t.Fatalf("PruneActivities = %+v, want %+v", res, dry)
	}

	remaining, err := st.ReadFrom(ctx, 0, ActivityFilter{}, 100)
	if err != nil {
		t.Fatalf("ReadFrom after prune: %v", err)
	}
	wantSeqs := []int64{s1, s2, s3, s4, s5, s6, s7, s8}
	if len(remaining) != len(wantSeqs) {
		t.Fatalf("remaining len = %d, want %d", len(remaining), len(wantSeqs))
	}
	for i, rec := range remaining {
		if rec.Seq != wantSeqs[i] {
			t.Fatalf("remaining[%d].Seq = %d, want %d", i, rec.Seq, wantSeqs[i])
		}
	}
}

func TestPruneActivitiesHonorsBeforeSeqOlderThanAndKeepMinRows(t *testing.T) {
	ctx := context.Background()
	st, _, clk := openTestStore(t, Options{})
	seedRetentionAccount(t, ctx, st, "acct-1")
	seedRetentionServer(t, ctx, st, "srv-1", "acct-1", ServerStopped)
	seedRetentionSession(t, ctx, st, "sess-1", "srv-1", "acct-1", SessionClosed)

	// 4 old rows at t0.
	for i := 0; i < 4; i++ {
		appendRetentionActivity(t, ctx, st, "srv-1", "sess-1", "", "acct-1", "old.event")
	}
	clk.Advance(20 * time.Hour)
	// 2 mid-age rows at t0+20h.
	mid1 := appendRetentionActivity(t, ctx, st, "srv-1", "sess-1", "", "acct-1", "mid.1")
	mid2 := appendRetentionActivity(t, ctx, st, "srv-1", "sess-1", "", "acct-1", "mid.2")
	clk.Advance(10 * time.Hour)
	// 2 recent rows at t0+30h.
	new1 := appendRetentionActivity(t, ctx, st, "srv-1", "sess-1", "", "acct-1", "new.1")
	new2 := appendRetentionActivity(t, ctx, st, "srv-1", "sess-1", "", "acct-1", "new.2")

	// BeforeSeq=4 (seqs 1..3 eligible) AND OlderThan=24h (t0+6h cutoff, seqs 1..4 eligible)
	// with KeepMinRows=6 (seqs 3..8 protected) => only seqs 1 and 2 deleted.
	res1, err := st.PruneActivities(ctx, PruneOptions{
		BeforeSeq:   4,
		OlderThan:   24 * time.Hour,
		KeepMinRows: 6,
	})
	if err != nil {
		t.Fatalf("PruneActivities #1: %v", err)
	}
	if res1.ActivitiesDeleted != 2 || res1.ProtectedRows != 1 || res1.FirstRemainingSeq != 3 {
		t.Fatalf("res1 = %+v, want deleted=2 protected=1 first=3", res1)
	}

	// Prune remaining with KeepMinRows=3 (protects mid2, new1, new2), BeforeSeq=0, OlderThan=0.
	res2, err := st.PruneActivities(ctx, PruneOptions{
		KeepMinRows: 3,
	})
	if err != nil {
		t.Fatalf("PruneActivities #2: %v", err)
	}
	if res2.ActivitiesDeleted != 3 || res2.ProtectedRows != 3 || res2.FirstRemainingSeq != requireSeqUint64(t, mid2) {
		t.Fatalf("res2 = %+v, want deleted=3 protected=3 first=%d", res2, mid2)
	}

	_ = mid1
	rem, err := st.ReadFrom(ctx, 0, ActivityFilter{}, 100)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if len(rem) != 3 || rem[0].Seq != mid2 || rem[1].Seq != new1 || rem[2].Seq != new2 {
		t.Fatalf("unexpected remaining rows: %+v", rem)
	}
}

func TestPruneActivitiesValidationAndErrors(t *testing.T) {
	ctx := context.Background()
	st, dbPath, _ := openTestStore(t, Options{})

	if _, err := st.PruneActivities(ctx, PruneOptions{OlderThan: -time.Second}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative OlderThan err = %v, want ErrInvalidInput", err)
	}
	if _, err := st.PruneActivities(ctx, PruneOptions{KeepMinRows: -1}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative KeepMinRows err = %v, want ErrInvalidInput", err)
	}

	ro, err := OpenReadOnly(dbPath, Options{})
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	defer func() { _ = ro.Close() }()
	if _, err := ro.PruneActivities(ctx, PruneOptions{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("read-only PruneActivities err = %v, want ErrInvalidInput", err)
	}
	if err := ro.Compact(ctx); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("read-only Compact err = %v, want ErrInvalidInput", err)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := st.PruneActivities(ctx, PruneOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed PruneActivities err = %v, want ErrClosed", err)
	}
	if err := st.Compact(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed Compact err = %v, want ErrClosed", err)
	}
}

func TestCompactTruncatesWALAndPreservesConsistency(t *testing.T) {
	ctx := context.Background()
	st, dbPath, _ := openTestStore(t, Options{})
	seedRetentionAccount(t, ctx, st, "acct-1")
	seedRetentionServer(t, ctx, st, "srv-1", "acct-1", ServerStopped)
	seedRetentionSession(t, ctx, st, "sess-1", "srv-1", "acct-1", SessionClosed)

	largePayload, _ := json.Marshal(map[string]string{"blob": string(make([]byte, 2048))})
	for i := 0; i < 40; i++ {
		if _, err := st.CommitActivity(ctx, ActivityRecord{
			ServerID:  "srv-1",
			SessionID: "sess-1",
			AccountID: "acct-1",
			Provider:  "codex",
			Dialect:   "codexapp",
			Level:     LevelL1,
			Kind:      "bulk.event",
			Payload:   largePayload,
		}, nil); err != nil {
			t.Fatalf("CommitActivity(%d): %v", i, err)
		}
	}

	res, err := st.PruneActivities(ctx, PruneOptions{KeepMinRows: 5})
	if err != nil {
		t.Fatalf("PruneActivities: %v", err)
	}
	if res.ActivitiesDeleted != 35 {
		t.Fatalf("ActivitiesDeleted = %d, want 35", res.ActivitiesDeleted)
	}

	if err := st.Compact(ctx); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	if walInfo, err := os.Stat(dbPath + "-wal"); err == nil && walInfo.Size() != 0 {
		t.Fatalf("expected truncated WAL size 0 after Compact, got %d", walInfo.Size())
	}
	dbInfo, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat db: %v", err)
	}
	if runtime.GOOS != "windows" {
		if perm := dbInfo.Mode().Perm(); perm != 0o600 {
			t.Fatalf("db perm after Compact = %o, want 0600", perm)
		}
	}

	var integrity string
	if err := st.db.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integrity); err != nil {
		t.Fatalf("integrity_check: %v", err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check = %q, want ok", integrity)
	}

	rem, err := st.ReadFrom(ctx, 0, ActivityFilter{}, 100)
	if err != nil {
		t.Fatalf("ReadFrom after Compact: %v", err)
	}
	if len(rem) != 5 {
		t.Fatalf("remaining rows = %d, want 5", len(rem))
	}
	nextSeq := appendRetentionActivity(t, ctx, st, "srv-1", "sess-1", "", "acct-1", "post.compact")
	if nextSeq <= rem[len(rem)-1].Seq {
		t.Fatalf("expected monotonic seq > %d after Compact, got %d", rem[len(rem)-1].Seq, nextSeq)
	}
}
