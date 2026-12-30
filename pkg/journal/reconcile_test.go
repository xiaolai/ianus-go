package journal

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"sync"
	"testing"
)

func TestLeasesAndReconcileCrash(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})
	baseDir := filepath.Dir(dbPath)
	acct, srvDead, sessDead := seedGraph(t, ctx, store, baseDir)

	srvLive, err := store.UpsertServer(ctx, ServerRecord{
		ServerID:       "srv-live",
		Dialect:        "codexapp-v1",
		Provider:       "codex",
		AccountID:      acct.AccountID,
		IsolationScope: "isolated:acct-1-live",
		State:          ServerReady,
		PID:            2002,
		PGID:           2002,
		OSStartTime:    700,
	})
	if err != nil {
		t.Fatalf("UpsertServer srv-live: %v", err)
	}
	sessLive, err := store.CreateSession(ctx, SessionRecord{
		SessionID:         "sess-live",
		ServerID:          srvLive.ServerID,
		AccountID:         acct.AccountID,
		Provider:          "codex",
		Dialect:           "codexapp-v1",
		AccountGeneration: acct.Generation,
		IsolationMode:     IsolationIsolated,
		CWD:               baseDir,
		State:             SessionActive,
	})
	if err != nil {
		t.Fatalf("CreateSession sess-live: %v", err)
	}

	dDead := sha256.Sum256([]byte("dead"))
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-dead",
		SessionID:         sessDead.SessionID,
		ServerID:          srvDead.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "p",
		RequestID:         "req-dead",
		RequestDigest:     dDead,
		State:             TurnRunning,
	}); err != nil {
		t.Fatalf("CreateTurn turn-dead: %v", err)
	}
	dLive := sha256.Sum256([]byte("live"))
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-live",
		SessionID:         sessLive.SessionID,
		ServerID:          srvLive.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "p",
		RequestID:         "req-live",
		RequestDigest:     dLive,
		State:             TurnRunning,
	}); err != nil {
		t.Fatalf("CreateTurn turn-live: %v", err)
	}

	if _, err := store.AcquireLease(ctx, LeaseRecord{
		LeaseID: "l-dead", ServerID: srvDead.ServerID, TurnID: "turn-dead",
		PID: 1001, PGID: 1001, OSStartTime: 500, LockKey: "turn:turn-dead",
	}); err != nil {
		t.Fatalf("AcquireLease l-dead: %v", err)
	}
	if _, err := store.AcquireLease(ctx, LeaseRecord{
		LeaseID: "l-dup", ServerID: srvDead.ServerID,
		PID: 1001, PGID: 1001, OSStartTime: 500, LockKey: "turn:turn-dead",
	}); !errors.Is(err, ErrActiveLeaseConflict) {
		t.Fatalf("duplicate active lock err = %v, want ErrActiveLeaseConflict", err)
	}
	if _, err := store.AcquireLease(ctx, LeaseRecord{
		LeaseID: "l-live", ServerID: srvLive.ServerID, TurnID: "turn-live",
		PID: 2002, PGID: 2002, OSStartTime: 700, LockKey: "turn:turn-live",
	}); err != nil {
		t.Fatalf("AcquireLease l-live: %v", err)
	}

	var emitted []ActivityRecord
	report, err := store.ReconcileCrash(ctx, func(pid int, startTime uint64) bool {
		return pid == 2002 && startTime == 700
	}, func(recs []ActivityRecord) {
		emitted = append(emitted, recs...)
	})
	if err != nil {
		t.Fatalf("ReconcileCrash: %v", err)
	}
	if report.CheckedLeases != 2 || report.LostLeases != 1 || report.LostTurns != 1 || report.DetachedServers != 1 || report.DetachedSessions != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}
	if len(emitted) != 3 {
		t.Fatalf("expected 3 L0 events (server, session, turn), got %+v", emitted)
	}

	deadTurn, _ := store.GetTurn(ctx, "turn-dead")
	liveTurn, _ := store.GetTurn(ctx, "turn-live")
	deadSrv, _ := store.GetServer(ctx, srvDead.ServerID)
	liveSrv, _ := store.GetServer(ctx, srvLive.ServerID)
	deadSess, _ := store.GetSession(ctx, sessDead.SessionID)
	liveSess, _ := store.GetSession(ctx, sessLive.SessionID)

	if deadTurn.State != TurnLost || liveTurn.State != TurnRunning {
		t.Fatalf("turns: dead=%d live=%d", deadTurn.State, liveTurn.State)
	}
	if deadSrv.State != ServerStopped || liveSrv.State != ServerReady {
		t.Fatalf("servers: dead=%d live=%d", deadSrv.State, liveSrv.State)
	}
	if deadSess.State != SessionDetached || liveSess.State != SessionActive {
		t.Fatalf("sessions: dead=%d live=%d", deadSess.State, liveSess.State)
	}

	activeLeases, err := store.ListActiveLeases(ctx)
	if err != nil || len(activeLeases) != 1 || activeLeases[0].LeaseID != "l-live" {
		t.Fatalf("activeLeases = %+v, err=%v", activeLeases, err)
	}
	if err := store.ReleaseLease(ctx, "l-live", LeaseStatusReleased); err != nil {
		t.Fatalf("ReleaseLease: %v", err)
	}
	if err := store.DeleteLease(ctx, "l-dead"); err != nil {
		t.Fatalf("DeleteLease: %v", err)
	}
	allLeases, err := store.ListLeases(ctx)
	if err != nil || len(allLeases) != 1 || allLeases[0].Status != LeaseStatusReleased {
		t.Fatalf("allLeases = %+v, err=%v", allLeases, err)
	}
}

func TestConcurrentWritersAndImportCheckpoints(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})
	acct, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-cp",
		Provider:      "codex",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(filepath.Dir(dbPath), "acct-cp"),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("RegisterAccountTx: %v", err)
	}

	const workers = 8
	const perWorker = 20
	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				if _, err := store.CommitActivity(ctx, ActivityRecord{
					AccountID: acct.AccountID,
					Level:     LevelL1,
					Kind:      "message.delta",
				}, nil); err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent CommitActivity err: %v", err)
	}

	recs, err := store.ReadFrom(ctx, 0, ActivityFilter{}, workers*perWorker+10)
	if err != nil || len(recs) != workers*perWorker {
		t.Fatalf("concurrent count = %d, err=%v", len(recs), err)
	}
	for i, r := range recs {
		if r.Seq != int64(i+1) {
			t.Fatalf("gap/reorder at %d: got seq %d", i, r.Seq)
		}
	}

	cp, err := store.UpsertImportCheckpoint(ctx, ImportCheckpointRecord{
		CheckpointID:   "cp-1",
		Provider:       "codex",
		AccountID:      acct.AccountID,
		SourcePathHash: "sha256:abc",
		CursorToken:    "cur-1",
		ItemsImported:  5,
		LastDigest:     "sha256:def",
	})
	if err != nil {
		t.Fatalf("UpsertImportCheckpoint: %v", err)
	}
	gotCP, err := store.GetImportCheckpoint(ctx, cp.CheckpointID)
	if err != nil || gotCP.ItemsImported != 5 || gotCP.CursorToken != "cur-1" {
		t.Fatalf("GetImportCheckpoint = (%+v, %v)", gotCP, err)
	}
}

func TestReconcileCrashStaleLeaseOnRestartedLiveServer(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})
	baseDir := filepath.Dir(dbPath)
	acct, srv, sessOld := seedGraph(t, ctx, store, baseDir)

	// Server restarted under the same server_id with a new (pid, os_start_time).
	if err := store.UpdateServerPID(ctx, srv.ServerID, 2002, 2002, 700, ServerReady, 1, ""); err != nil {
		t.Fatalf("UpdateServerPID: %v", err)
	}
	sessNew, err := store.CreateSession(ctx, SessionRecord{
		SessionID:         "sess-new",
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		Provider:          "codex",
		Dialect:           "codexapp-v1",
		AccountGeneration: acct.Generation,
		IsolationMode:     IsolationIsolated,
		CWD:               baseDir,
		State:             SessionActive,
	})
	if err != nil {
		t.Fatalf("CreateSession sess-new: %v", err)
	}

	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-old",
		SessionID:         sessOld.SessionID,
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "p",
		RequestID:         "req-old",
		RequestDigest:     sha256.Sum256([]byte("old")),
		State:             TurnRunning,
	}); err != nil {
		t.Fatalf("CreateTurn turn-old: %v", err)
	}
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-new",
		SessionID:         sessNew.SessionID,
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "p",
		RequestID:         "req-new",
		RequestDigest:     sha256.Sum256([]byte("new")),
		State:             TurnRunning,
	}); err != nil {
		t.Fatalf("CreateTurn turn-new: %v", err)
	}

	// Stale lease from the old crashed process (1001, 500) + live lease from replacement (2002, 700).
	if _, err := store.AcquireLease(ctx, LeaseRecord{
		LeaseID: "l-old", ServerID: srv.ServerID, TurnID: "turn-old",
		PID: 1001, PGID: 1001, OSStartTime: 500, LockKey: "turn:turn-old",
	}); err != nil {
		t.Fatalf("AcquireLease l-old: %v", err)
	}
	if _, err := store.AcquireLease(ctx, LeaseRecord{
		LeaseID: "l-new", ServerID: srv.ServerID, TurnID: "turn-new",
		PID: 2002, PGID: 2002, OSStartTime: 700, LockKey: "turn:turn-new",
	}); err != nil {
		t.Fatalf("AcquireLease l-new: %v", err)
	}

	var emitted []ActivityRecord
	report, err := store.ReconcileCrash(ctx, func(pid int, startTime uint64) bool {
		return pid == 2002 && startTime == 700
	}, func(recs []ActivityRecord) {
		emitted = append(emitted, recs...)
	})
	if err != nil {
		t.Fatalf("ReconcileCrash: %v", err)
	}
	if report.CheckedLeases != 2 || report.LostLeases != 1 || report.StaleLocksReleased != 1 ||
		report.DetachedServers != 0 || report.DetachedSessions != 0 || report.LostTurns != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}
	if len(emitted) != 1 || emitted[0].Kind != "turn.lost" || emitted[0].TurnID != "turn-old" {
		t.Fatalf("unexpected emitted events: %+v", emitted)
	}

	gotSrv, _ := store.GetServer(ctx, srv.ServerID)
	gotSessOld, _ := store.GetSession(ctx, sessOld.SessionID)
	gotSessNew, _ := store.GetSession(ctx, sessNew.SessionID)
	gotTurnOld, _ := store.GetTurn(ctx, "turn-old")
	gotTurnNew, _ := store.GetTurn(ctx, "turn-new")
	if gotSrv.State != ServerReady {
		t.Fatalf("live replacement server stopped: state=%d", gotSrv.State)
	}
	if gotSessOld.State != SessionActive || gotSessNew.State != SessionActive {
		t.Fatalf("sessions on live replacement server detached: old=%d new=%d", gotSessOld.State, gotSessNew.State)
	}
	if gotTurnOld.State != TurnLost || gotTurnNew.State != TurnRunning {
		t.Fatalf("turns: old=%d new=%d, want lost/running", gotTurnOld.State, gotTurnNew.State)
	}
	activeLeases, err := store.ListActiveLeases(ctx)
	if err != nil || len(activeLeases) != 1 || activeLeases[0].LeaseID != "l-new" {
		t.Fatalf("activeLeases = %+v, err=%v", activeLeases, err)
	}
}

func TestReconcileCrashStaleLeaseSharedTurnAndDeadServerNoLease(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})
	baseDir := filepath.Dir(dbPath)
	acct, srv, sess := seedGraph(t, ctx, store, baseDir)

	if err := store.UpdateServerPID(ctx, srv.ServerID, 2002, 2002, 700, ServerReady, 1, ""); err != nil {
		t.Fatalf("UpdateServerPID: %v", err)
	}
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-shared",
		SessionID:         sess.SessionID,
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "p",
		RequestID:         "req-shared",
		RequestDigest:     sha256.Sum256([]byte("shared")),
		State:             TurnRunning,
	}); err != nil {
		t.Fatalf("CreateTurn turn-shared: %v", err)
	}
	// Stale lease without matching lock key plus a live lease holding turn-shared.
	if _, err := store.AcquireLease(ctx, LeaseRecord{
		LeaseID: "l-stale", ServerID: srv.ServerID, TurnID: "turn-shared",
		PID: 1001, PGID: 1001, OSStartTime: 500, LockKey: "srv:old-1",
	}); err != nil {
		t.Fatalf("AcquireLease l-stale: %v", err)
	}
	if _, err := store.AcquireLease(ctx, LeaseRecord{
		LeaseID: "l-live", ServerID: srv.ServerID, TurnID: "turn-shared",
		PID: 2002, PGID: 2002, OSStartTime: 700, LockKey: "turn:turn-shared",
	}); err != nil {
		t.Fatalf("AcquireLease l-live: %v", err)
	}

	report, err := store.ReconcileCrash(ctx, func(pid int, startTime uint64) bool {
		return pid == 2002 && startTime == 700
	}, nil)
	if err != nil {
		t.Fatalf("ReconcileCrash: %v", err)
	}
	if report.LostLeases != 1 || report.LostTurns != 0 || report.DetachedServers != 0 {
		t.Fatalf("unexpected report: %+v", report)
	}
	if got, _ := store.GetTurn(ctx, "turn-shared"); got.State != TurnRunning {
		t.Fatalf("turn-shared state = %d, want TurnRunning", got.State)
	}
}

func TestReconcileCrashStoppedServerWithOrphansNoLease(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})
	baseDir := filepath.Dir(dbPath)
	acct, srv, sess := seedGraph(t, ctx, store, baseDir)

	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-orphan",
		SessionID:         sess.SessionID,
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "p",
		RequestID:         "req-orphan",
		RequestDigest:     sha256.Sum256([]byte("orphan")),
		State:             TurnRunning,
	}); err != nil {
		t.Fatalf("CreateTurn turn-orphan: %v", err)
	}
	// Crash right after persisting ServerStopped with no remaining active lease.
	if err := store.UpdateServerPID(ctx, srv.ServerID, 1001, 1001, 500, ServerStopped, 1, "stopped"); err != nil {
		t.Fatalf("UpdateServerPID ServerStopped: %v", err)
	}

	// Cleanly stopped server with closed session and completed turn must stay untouched.
	srvClean, err := store.UpsertServer(ctx, ServerRecord{
		ServerID:       "srv-clean",
		Dialect:        "codexapp-v1",
		Provider:       "codex",
		AccountID:      acct.AccountID,
		IsolationScope: "isolated:acct-1-clean",
		State:          ServerStopped,
		PID:            1002,
		PGID:           1002,
		OSStartTime:    501,
	})
	if err != nil {
		t.Fatalf("UpsertServer srv-clean: %v", err)
	}
	sessClean, err := store.CreateSession(ctx, SessionRecord{
		SessionID:         "sess-clean",
		ServerID:          srvClean.ServerID,
		AccountID:         acct.AccountID,
		Provider:          "codex",
		Dialect:           "codexapp-v1",
		AccountGeneration: acct.Generation,
		IsolationMode:     IsolationIsolated,
		CWD:               baseDir,
		State:             SessionClosed,
	})
	if err != nil {
		t.Fatalf("CreateSession sess-clean: %v", err)
	}
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-clean",
		SessionID:         sessClean.SessionID,
		ServerID:          srvClean.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "p",
		RequestID:         "req-clean",
		RequestDigest:     sha256.Sum256([]byte("clean")),
		State:             TurnCompleted,
	}); err != nil {
		t.Fatalf("CreateTurn turn-clean: %v", err)
	}

	var emitted []ActivityRecord
	report, err := store.ReconcileCrash(ctx, func(int, uint64) bool { return false }, func(recs []ActivityRecord) {
		emitted = append(emitted, recs...)
	})
	if err != nil {
		t.Fatalf("ReconcileCrash: %v", err)
	}
	if report.CheckedLeases != 0 || report.DetachedServers != 0 || report.DetachedSessions != 1 || report.LostTurns != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}
	if len(emitted) != 2 {
		t.Fatalf("expected 2 events (session.state, turn.lost) and no duplicate server.state, got %+v", emitted)
	}
	for _, ev := range emitted {
		if ev.Kind == "server.state" {
			t.Fatalf("must not emit duplicate server.state for stopped server: %+v", ev)
		}
	}

	gotSrv, _ := store.GetServer(ctx, srv.ServerID)
	gotSess, _ := store.GetSession(ctx, sess.SessionID)
	gotTurn, _ := store.GetTurn(ctx, "turn-orphan")
	if gotSrv.State != ServerStopped || gotSrv.LastError != "stopped" {
		t.Fatalf("stopped server unexpectedly modified: %+v", gotSrv)
	}
	if gotSess.State != SessionDetached {
		t.Fatalf("orphaned session state = %d, want SessionDetached", gotSess.State)
	}
	if gotTurn.State != TurnLost {
		t.Fatalf("orphaned turn state = %d, want TurnLost", gotTurn.State)
	}

	// idx_turns_active_session must now be unblocked for a new turn on the session.
	if _, err := store.CreateTurn(ctx, TurnRecord{
		TurnID:            "turn-after",
		SessionID:         sess.SessionID,
		ServerID:          srv.ServerID,
		AccountID:         acct.AccountID,
		AccountGeneration: acct.Generation,
		Principal:         "p",
		RequestID:         "req-after",
		RequestDigest:     sha256.Sum256([]byte("after")),
		State:             TurnRunning,
	}); err != nil {
		t.Fatalf("CreateTurn after reconciling stopped server failed (index blocked?): %v", err)
	}

	// Reconciling a stopped server with only an orphaned active turn (closed session) also seals it.
	if err := store.UpdateSessionState(ctx, sess.SessionID, acct.Generation, SessionClosed, ""); err != nil {
		t.Fatalf("UpdateSessionState closed: %v", err)
	}
	report2, err := store.ReconcileCrash(ctx, func(int, uint64) bool { return false }, nil)
	if err != nil {
		t.Fatalf("second ReconcileCrash: %v", err)
	}
	if report2.DetachedServers != 0 || report2.DetachedSessions != 0 || report2.LostTurns != 1 {
		t.Fatalf("unexpected second report: %+v", report2)
	}
	if got, _ := store.GetTurn(ctx, "turn-after"); got.State != TurnLost {
		t.Fatalf("turn-after state = %d, want TurnLost", got.State)
	}
}
