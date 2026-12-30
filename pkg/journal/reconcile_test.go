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
