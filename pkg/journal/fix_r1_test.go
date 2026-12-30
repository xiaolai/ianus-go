package journal

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestOpenReadOnlyMissingAndNoCreate(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist", "runtime.db")
	st, err := OpenReadOnly(missing, Options{})
	if !errors.Is(err, os.ErrNotExist) || st != nil {
		t.Fatalf("OpenReadOnly(missing) = (%v, %v), want (nil, os.ErrNotExist)", st, err)
	}
	if _, statErr := os.Stat(filepath.Dir(missing)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("OpenReadOnly created missing parent dir, stat err=%v", statErr)
	}
	if _, err := OpenReadOnly(":memory:", Options{}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("OpenReadOnly(:memory:) err = %v, want os.ErrNotExist", err)
	}
}

func TestOpenReadOnlyV1NoMigrationAndFutureVersionRejected(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v1.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open v1: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, schemaV1DDL); err != nil {
		t.Fatalf("apply schemaV1DDL: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `INSERT INTO schema_migrations(version, applied_at) VALUES (1, 100)`); err != nil {
		t.Fatalf("insert migration v1: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `INSERT INTO accounts(account_id, provider, isolation_mode, profile_dir, generation, auth_state, created_at, updated_at) VALUES ('v1-acct', 'codex', 0, '/tmp/v1', 1, 1, 100, 100)`); err != nil {
		t.Fatalf("insert v1 account: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `PRAGMA user_version = 1`); err != nil {
		t.Fatalf("set user_version=1: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close v1 db: %v", err)
	}

	ro, err := OpenReadOnly(dbPath, Options{})
	if err != nil {
		t.Fatalf("OpenReadOnly(v1): %v", err)
	}
	if !ro.ReadOnly() || ro.UserVersion() != 1 {
		t.Fatalf("OpenReadOnly(v1) flags = (readOnly=%v, userVersion=%d), want (true, 1)", ro.ReadOnly(), ro.UserVersion())
	}
	accts, err := ro.ListAccounts(ctx, "")
	if err != nil || len(accts) != 1 || accts[0].AccountID != "v1-acct" {
		t.Fatalf("ListAccounts on v1 RO = (%+v, %v)", accts, err)
	}
	if err := ro.WithTx(ctx, func(_ *Tx) error { return nil }); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("WithTx on read-only store err = %v, want ErrInvalidInput", err)
	}
	if err := ro.Close(); err != nil {
		t.Fatalf("ro.Close: %v", err)
	}

	// Verify DB on disk stayed at user_version = 1 with no account_probes table.
	verifyDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open verify: %v", err)
	}
	defer func() { _ = verifyDB.Close() }()
	var ver int
	if err := verifyDB.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&ver); err != nil {
		t.Fatalf("query user_version: %v", err)
	}
	if ver != 1 {
		t.Fatalf("OpenReadOnly migrated v1 DB to user_version=%d", ver)
	}
	var cnt int
	if err := verifyDB.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table' AND name='account_probes'`).Scan(&cnt); err != nil {
		t.Fatalf("query sqlite_master: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("OpenReadOnly created account_probes table on v1 DB")
	}

	// Future schema version must fail with ErrUnsupportedSchemaVersion.
	if _, err := verifyDB.ExecContext(ctx, `PRAGMA user_version = 99`); err != nil {
		t.Fatalf("set user_version=99: %v", err)
	}
	if _, err := OpenReadOnly(dbPath, Options{}); !errors.Is(err, ErrUnsupportedSchemaVersion) {
		t.Fatalf("OpenReadOnly(v99) err = %v, want ErrUnsupportedSchemaVersion", err)
	}
}

func TestMutateAccountProbeAtomicSkipGenFenceAndOnCommit(t *testing.T) {
	ctx := context.Background()
	clk := state.NewFakeClock(time.Unix(1767000000, 0).UTC())
	store, err := Open(filepath.Join(t.TempDir(), "mutate.db"), Options{Clock: clk})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	acct, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-m1",
		Provider:      "codex",
		IsolationMode: IsolationIsolated,
		ProfileDir:    "/tmp/acct-m1",
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("RegisterAccountTx: %v", err)
	}

	if _, _, _, err := store.MutateAccountProbe(ctx, acct.AccountID, ProbeScopeAccount, "", nil, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("nil fn err = %v, want ErrInvalidInput", err)
	}

	// persist=false skips upsert and never calls onCommit.
	var commitCalled bool
	_, acts, persisted, err := store.MutateAccountProbe(ctx, acct.AccountID, ProbeScopeAccount, "", func(_ AccountProbeRecord, curGen int64, found bool) (AccountProbeRecord, []ActivityRecord, bool, error) {
		if curGen != 1 || found {
			t.Fatalf("unexpected initial state curGen=%d found=%v", curGen, found)
		}
		return AccountProbeRecord{AccountID: acct.AccountID, Scope: ProbeScopeAccount, Generation: curGen}, nil, false, nil
	}, func(AccountProbeRecord, []ActivityRecord) {
		commitCalled = true
	})
	if err != nil || persisted || commitCalled || len(acts) != 0 {
		t.Fatalf("skip case = (persisted=%v, commitCalled=%v, acts=%d, err=%v)", persisted, commitCalled, len(acts), err)
	}

	// Generation mismatch fails closed.
	_, _, _, err = store.MutateAccountProbe(ctx, acct.AccountID, ProbeScopeAccount, "", func(_ AccountProbeRecord, _ int64, _ bool) (AccountProbeRecord, []ActivityRecord, bool, error) {
		return AccountProbeRecord{
			AccountID: acct.AccountID, Scope: ProbeScopeAccount, Generation: 99,
			Source: ProbeSourceCLIJSON, Availability: ProbeAvailObserved,
		}, nil, true, nil
	}, func(AccountProbeRecord, []ActivityRecord) {
		commitCalled = true
	})
	if !errors.Is(err, ErrGenerationMismatch) || commitCalled {
		t.Fatalf("gen mismatch = (err=%v, commitCalled=%v), want ErrGenerationMismatch and false", err, commitCalled)
	}

	// Key mismatch fails closed.
	_, _, _, err = store.MutateAccountProbe(ctx, acct.AccountID, ProbeScopeAccount, "", func(_ AccountProbeRecord, curGen int64, _ bool) (AccountProbeRecord, []ActivityRecord, bool, error) {
		return AccountProbeRecord{
			AccountID: "other-acct", Scope: ProbeScopeAccount, Generation: curGen,
			Source: ProbeSourceCLIJSON, Availability: ProbeAvailObserved,
		}, nil, true, nil
	}, nil)
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("key mismatch err = %v, want ErrInvalidInput", err)
	}

	// Successful commit redacts, inserts monotonic seq activity, and invokes onCommit after commit.
	canary := "sk-proj-" + strings.Repeat("X", 24)
	rem := int64(8000)
	wantRec := AccountProbeRecord{
		AccountID:    acct.AccountID,
		Scope:        ProbeScopeAccount,
		Generation:   1,
		Source:       ProbeSourceCLIJSON,
		Availability: ProbeAvailObserved,
		ObservedAt:   clk.Now().UnixNano(),
		HasSnapshot:  true,
		WindowStatus: WindowAvailable,
		RemainingBP:  &rem,
		LastError:    "Bearer " + canary,
	}
	wantActs := []ActivityRecord{
		{Level: LevelL1, Kind: "quota.observed", Payload: []byte(`{"note":"Bearer ` + canary + `"}`)},
	}
	var seenInCommit bool
	saved, committed, persisted, err := store.MutateAccountProbe(ctx, acct.AccountID, ProbeScopeAccount, "", func(_ AccountProbeRecord, curGen int64, _ bool) (AccountProbeRecord, []ActivityRecord, bool, error) {
		wantRec.Generation = curGen
		return wantRec, wantActs, true, nil
	}, func(rec AccountProbeRecord, committedActs []ActivityRecord) {
		got, found, gErr := store.GetAccountProbe(ctx, rec.AccountID, rec.Scope, rec.ScopeKey)
		if gErr != nil || !found || got.RemainingBP == nil || *got.RemainingBP != 8000 {
			t.Fatalf("onCommit could not read committed row: got=%+v found=%v err=%v", got, found, gErr)
		}
		if len(committedActs) != 1 || committedActs[0].Seq <= 0 {
			t.Fatalf("unexpected committed activities in onCommit: %+v", committedActs)
		}
		seenInCommit = true
	})
	if err != nil || !persisted || !seenInCommit || len(committed) != 1 {
		t.Fatalf("commit case = (persisted=%v, seen=%v, committed=%d, err=%v)", persisted, seenInCommit, len(committed), err)
	}
	if strings.Contains(saved.LastError, canary) || strings.Contains(string(committed[0].Payload), canary) {
		t.Fatalf("canary leaked: err=%q payload=%s", saved.LastError, committed[0].Payload)
	}
}
