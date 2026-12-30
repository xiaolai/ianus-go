package journal

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/internal/testutil"
	"github.com/xiaolai/ianus-go/pkg/state"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func openTestStore(t *testing.T, opts Options) (*Store, string, *state.FakeClock) {
	t.Helper()
	env := testutil.HermeticEnv(t)
	dbDir := filepath.Join(env.Root, "journal-data")
	dbPath := filepath.Join(dbDir, "ianus.db")
	clk := state.NewFakeClock(time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC))
	if opts.Clock == nil {
		opts.Clock = clk
	}
	store, err := Open(dbPath, opts)
	if err != nil {
		t.Fatalf("Open(%s): %v", dbPath, err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	return store, dbPath, clk
}

func TestOpenSchemaPermissionsAndReopen(t *testing.T) {
	ctx := context.Background()
	store, dbPath, clk := openTestStore(t, Options{})

	dirInfo, err := os.Stat(filepath.Dir(dbPath))
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if runtime.GOOS != "windows" {
		if perm := dirInfo.Mode().Perm(); perm != 0o700 {
			t.Fatalf("db dir perm = %o, want 0700", perm)
		}
	}
	dbInfo, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat db: %v", err)
	}
	if runtime.GOOS != "windows" {
		if perm := dbInfo.Mode().Perm(); perm != 0o600 {
			t.Fatalf("db file perm = %o, want 0600", perm)
		}
	}

	var userVersion int
	if err := store.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&userVersion); err != nil {
		t.Fatalf("query user_version: %v", err)
	}
	if userVersion != SchemaVersion {
		t.Fatalf("user_version = %d, want %d", userVersion, SchemaVersion)
	}

	wantTables := []string{
		"schema_migrations", "accounts", "servers", "sessions",
		"turns", "leases", "activities", "import_checkpoints",
		"account_probes",
	}
	for _, tbl := range wantTables {
		var name string
		if err := store.db.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name=?`, tbl).Scan(&name); err != nil {
			t.Fatalf("missing table %s: %v", tbl, err)
		}
	}

	acct, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-1",
		Provider:      "codex",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(filepath.Dir(dbPath), "p1"),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("RegisterAccountTx: %v", err)
	}
	ev, err := store.CommitActivity(ctx, ActivityRecord{
		AccountID: acct.AccountID,
		Provider:  "codex",
		Level:     LevelL0,
		Kind:      "server.state",
		Payload:   json.RawMessage(`{"state":1}`),
	}, nil)
	if err != nil {
		t.Fatalf("CommitActivity: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Close is idempotent.
	if err := store.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// Simulate reopen after crash.
	reopened, err := Open(dbPath, Options{Clock: clk})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	gotAcct, err := reopened.GetAccount(ctx, "acct-1")
	if err != nil {
		t.Fatalf("GetAccount after reopen: %v", err)
	}
	if gotAcct.AccountID != "acct-1" || gotAcct.Generation != 1 {
		t.Fatalf("unexpected account after reopen: %+v", gotAcct)
	}
	gotEvents, err := reopened.ReadFrom(ctx, 0, ActivityFilter{}, 10)
	if err != nil {
		t.Fatalf("ReadFrom after reopen: %v", err)
	}
	if len(gotEvents) != 1 || gotEvents[0].Seq != ev.Seq {
		t.Fatalf("unexpected activities after reopen: %+v", gotEvents)
	}

	// Future schema version must fail closed.
	if _, err := reopened.db.ExecContext(ctx, `PRAGMA user_version = 99`); err != nil {
		t.Fatalf("bump user_version: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close before future check: %v", err)
	}
	if _, err := Open(dbPath, Options{Clock: clk}); !errors.Is(err, ErrUnsupportedSchemaVersion) {
		t.Fatalf("future schema err = %v, want ErrUnsupportedSchemaVersion", err)
	}
}

func TestReadFromGapFreeOrderingAndFilter(t *testing.T) {
	ctx := context.Background()
	store, _, clk := openTestStore(t, Options{})

	var seqs []int64
	inputs := []ActivityRecord{
		{ServerID: "s1", SessionID: "sess-a", TurnID: "t1", AccountID: "a1", Level: LevelL0, Kind: "turn.started"},
		{ServerID: "s1", SessionID: "sess-a", TurnID: "t1", AccountID: "a1", Level: LevelL1, Kind: "message.delta", Payload: json.RawMessage(`{"text":"hi"}`)},
		{ServerID: "s1", SessionID: "sess-a", TurnID: "t1", AccountID: "a1", Level: LevelL2, Kind: "raw.frame", Raw: json.RawMessage(`{"ok":true}`)},
		{ServerID: "s2", SessionID: "sess-b", TurnID: "t2", AccountID: "a2", Level: LevelL0, Kind: "turn.completed"},
		{ServerID: "s1", SessionID: "sess-a", TurnID: "t1", AccountID: "a1", Level: LevelL0, Kind: "turn.completed"},
	}
	for _, in := range inputs {
		clk.Advance(time.Millisecond)
		saved, err := store.CommitActivity(ctx, in, nil)
		if err != nil {
			t.Fatalf("CommitActivity: %v", err)
		}
		seqs = append(seqs, saved.Seq)
	}
	for i := range seqs {
		if seqs[i] != int64(i+1) {
			t.Fatalf("seqs[%d] = %d, want %d", i, seqs[i], i+1)
		}
	}

	last, err := store.LastSeq(ctx)
	if err != nil || last != 5 {
		t.Fatalf("LastSeq = (%d, %v), want (5, nil)", last, err)
	}

	// Paginated catch-up after seq=1 recovers 2,3 then 4,5 with no gaps/dups.
	p1, err := store.ReadFrom(ctx, 1, ActivityFilter{}, 2)
	if err != nil || len(p1) != 2 || p1[0].Seq != 2 || p1[1].Seq != 3 {
		t.Fatalf("page 1 = %+v, err=%v", p1, err)
	}
	p2, err := store.ReadFrom(ctx, p1[len(p1)-1].Seq, ActivityFilter{}, 10)
	if err != nil || len(p2) != 2 || p2[0].Seq != 4 || p2[1].Seq != 5 {
		t.Fatalf("page 2 = %+v, err=%v", p2, err)
	}

	// Explicit L0 filter excludes L1/L2 (distinct from nil MaxLevel).
	l0Only, err := store.ReadFrom(ctx, 0, ActivityFilter{
		SessionID: "sess-a",
		MaxLevel:  LevelPtr(LevelL0),
	}, 20)
	if err != nil || len(l0Only) != 2 || l0Only[0].Kind != "turn.started" || l0Only[1].Kind != "turn.completed" {
		t.Fatalf("l0Only = %+v, err=%v", l0Only, err)
	}

	byKind, err := store.ReadFrom(ctx, 0, ActivityFilter{
		AccountID: "a1",
		Kinds:     []string{"raw.frame", "message.delta"},
	}, 20)
	if err != nil || len(byKind) != 2 || byKind[0].Seq != 2 || byKind[1].Seq != 3 {
		t.Fatalf("byKind = %+v, err=%v", byKind, err)
	}
	if _, err := store.ReadFrom(ctx, -1, ActivityFilter{}, 10); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative afterSeq err = %v, want ErrInvalidInput", err)
	}
}

func TestPreDiskSecretCanary(t *testing.T) {
	ctx := context.Background()

	customToken := "CANARY_CUSTOM_ENDPOINT_TOKEN_987654" //nolint:gosec // Synthetic test canary.
	canaries := []string{
		customToken,
		"sk-CANARY1234567890abcdef123456",
		"CANARY_BEARER_HEADER_XYZ",
		"CANARY_JSON_PASSWORD_SECRET",
		"CANARY_JSON_TOKEN_VALUE",
		"CANARY_NESTED_APIKEY_VALUE",
		"CANARY_TRAILING_RAW_SECRET",
		"CANARY_DIAG_ERROR_SECRET",
		"CANARY_QUARANTINE_NOTE_SECRET",
	}
	redactFn := func(s string) string {
		return strings.ReplaceAll(s, customToken, "[REDACTED]")
	}
	store, dbPath, _ := openTestStore(t, Options{Redact: redactFn})

	// Seed account/server/turn with secrets in diagnostic fields.
	acct, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-canary",
		Provider:      "claude",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(filepath.Dir(dbPath), "acct-canary"),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("RegisterAccountTx: %v", err)
	}
	if _, _, err := store.QuarantineAccountAtomic(ctx, acct.AccountID, 1, "note password=CANARY_QUARANTINE_NOTE_SECRET"); err != nil {
		t.Fatalf("QuarantineAccountAtomic: %v", err)
	}
	_, err = store.UpsertServer(ctx, ServerRecord{
		ServerID:       "srv-canary",
		Dialect:        "claudestream-v1",
		Provider:       "claude",
		AccountID:      acct.AccountID,
		IsolationScope: "isolated:acct-canary",
		State:          ServerDegraded,
		LastError:      "auth failed Bearer CANARY_DIAG_ERROR_SECRET " + customToken,
	})
	if err != nil {
		t.Fatalf("UpsertServer: %v", err)
	}

	_, err = store.CommitActivity(ctx, ActivityRecord{
		ServerID:  "srv-canary",
		AccountID: acct.AccountID,
		Level:     LevelL2,
		Kind:      "raw.frame",
		Payload: json.RawMessage(`{
			"note": "Authorization: Bearer CANARY_BEARER_HEADER_XYZ and ` + customToken + `",
			"password": "CANARY_JSON_PASSWORD_SECRET",
			"token": "CANARY_JSON_TOKEN_VALUE",
			"nested": {"x-api-key": "CANARY_NESTED_APIKEY_VALUE"},
			"prefixed": "sk-CANARY1234567890abcdef123456"
		}`),
		Raw: json.RawMessage(`{"ok":true} secret=CANARY_TRAILING_RAW_SECRET`),
	}, nil)
	if err != nil {
		t.Fatalf("CommitActivity: %v", err)
	}

	// Verify via SQLite SELECT on a fresh handle.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	defer func() { _ = rawDB.Close() }()

	var dump strings.Builder
	var qNote, srvErr string
	if err := rawDB.QueryRowContext(ctx, `SELECT quarantine_note FROM accounts WHERE account_id='acct-canary'`).Scan(&qNote); err != nil {
		t.Fatalf("select account: %v", err)
	}
	if err := rawDB.QueryRowContext(ctx, `SELECT last_error FROM servers WHERE server_id='srv-canary'`).Scan(&srvErr); err != nil {
		t.Fatalf("select server: %v", err)
	}
	dump.WriteString(qNote)
	dump.WriteString(srvErr)

	var (
		payloadBytes, rawBytes []byte
		redactedFlag           int
	)
	if err := rawDB.QueryRowContext(ctx, `SELECT payload_json, raw_json, redacted FROM activities LIMIT 1`).Scan(&payloadBytes, &rawBytes, &redactedFlag); err != nil {
		t.Fatalf("select activity: %v", err)
	}
	if redactedFlag != 1 {
		t.Fatalf("redacted flag = %d, want 1", redactedFlag)
	}
	dump.Write(payloadBytes)
	dump.Write(rawBytes)
	for _, canary := range canaries {
		if strings.Contains(dump.String(), canary) {
			t.Fatalf("SQLite SELECT leaked canary %q in %s", canary, dump.String())
		}
	}

	// Raw file byte scan across DB, -wal, and -shm files.
	for _, path := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		data, err := os.ReadFile(path) //nolint:gosec // Test temp DB path.
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		for _, canary := range canaries {
			if bytes.Contains(data, []byte(canary)) {
				t.Fatalf("raw file %s leaked canary %q", path, canary)
			}
		}
	}
}

func TestCommitBeforeBroadcastAndRollbackSuppressesCallback(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})

	reader, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	defer func() { _ = reader.Close() }()

	called := false
	saved, err := store.CommitActivity(ctx, ActivityRecord{
		Level: LevelL0,
		Kind:  "server.state",
	}, func(rec ActivityRecord) {
		called = true
		var count int
		if err := reader.QueryRowContext(ctx, `SELECT COUNT(1) FROM activities WHERE seq = ?`, rec.Seq).Scan(&count); err != nil {
			t.Errorf("reader query inside onCommit: %v", err)
		}
		if count != 1 {
			t.Errorf("onCommit ran before commit became visible: count=%d", count)
		}
		// Re-entering Store inside onCommit must not deadlock writeMu.
		if _, err := store.LastSeq(ctx); err != nil {
			t.Errorf("LastSeq inside onCommit: %v", err)
		}
	})
	if err != nil || !called || saved.Seq != 1 {
		t.Fatalf("CommitActivity = (%+v, %v), called=%v", saved, err, called)
	}

	// Failed transaction must roll back and never invoke onCommit.
	rollbackCalled := false
	_, err = store.CommitAndPublish(ctx, func(tx *Tx) ([]ActivityRecord, error) {
		if _, err := tx.InsertActivity(ctx, ActivityRecord{Level: LevelL0, Kind: "should.rollback"}); err != nil {
			return nil, err
		}
		return nil, errors.New("boom")
	}, func([]ActivityRecord) {
		rollbackCalled = true
	})
	if err == nil || rollbackCalled {
		t.Fatalf("expected error without callback; err=%v rollbackCalled=%v", err, rollbackCalled)
	}
	if last, err := store.LastSeq(ctx); err != nil || last != 1 {
		t.Fatalf("LastSeq after rollback = (%d, %v), want (1, nil)", last, err)
	}
}

func TestHardeningLatestSeqMaxSeqEmptySlicesAndIndexes(t *testing.T) {
	ctx := context.Background()
	store, dbPath, clk := openTestStore(t, Options{})

	// Fresh DB creates -wal/-shm during migration and marks walTightened once.
	if !store.walTightened.Load() {
		t.Fatalf("expected walTightened=true after Open on fresh WAL DB")
	}

	// Empty store: LatestSeq == 0 and list/read methods return non-nil empty slices.
	latest, err := store.LatestSeq(ctx)
	if err != nil || latest != 0 {
		t.Fatalf("empty LatestSeq = (%d, %v), want (0, nil)", latest, err)
	}
	emptyActs, err := store.ReadFrom(ctx, 0, ActivityFilter{}, 10)
	if err != nil || emptyActs == nil || len(emptyActs) != 0 {
		t.Fatalf("empty ReadFrom = (%#v, %v), want non-nil empty slice", emptyActs, err)
	}
	emptyLeases, err := store.ListActiveLeases(ctx)
	if err != nil || emptyLeases == nil || len(emptyLeases) != 0 {
		t.Fatalf("empty ListActiveLeases = (%#v, %v), want non-nil empty slice", emptyLeases, err)
	}
	emptyAccts, err := store.ListAccounts(ctx, "")
	if err != nil || emptyAccts == nil || len(emptyAccts) != 0 {
		t.Fatalf("empty ListAccounts = (%#v, %v), want non-nil empty slice", emptyAccts, err)
	}

	// Insert 5 activities and verify LatestSeq + MaxSeq upper bound.
	for range 5 {
		clk.Advance(time.Millisecond)
		if _, err := store.CommitActivity(ctx, ActivityRecord{
			ServerID: "srv-idx",
			Level:    LevelL0,
			Kind:     "ping",
		}, nil); err != nil {
			t.Fatalf("CommitActivity: %v", err)
		}
	}
	latest, err = store.LatestSeq(ctx)
	if err != nil || latest != 5 {
		t.Fatalf("LatestSeq = (%d, %v), want (5, nil)", latest, err)
	}
	bounded, err := store.ReadFrom(ctx, 1, ActivityFilter{MaxSeq: 3}, 10)
	if err != nil || len(bounded) != 2 || bounded[0].Seq != 2 || bounded[1].Seq != 3 {
		t.Fatalf("ReadFrom(1, MaxSeq=3) = (%+v, %v), want seqs [2,3]", bounded, err)
	}
	emptyBounded, err := store.ReadFrom(ctx, 3, ActivityFilter{MaxSeq: 3}, 10)
	if err != nil || emptyBounded == nil || len(emptyBounded) != 0 {
		t.Fatalf("ReadFrom(3, MaxSeq=3) = (%#v, %v), want non-nil empty slice", emptyBounded, err)
	}
	if _, err := store.ReadFrom(ctx, 0, ActivityFilter{MaxSeq: -1}, 10); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative MaxSeq err = %v, want ErrInvalidInput", err)
	}

	// Verify all three hardening indexes exist and are selected by EXPLAIN QUERY PLAN.
	planCases := []struct {
		index string
		query string
		args  []any
	}{
		{
			index: "idx_activities_server_seq",
			query: `EXPLAIN QUERY PLAN SELECT seq FROM activities WHERE server_id = ? AND seq > ? ORDER BY seq ASC`,
			args:  []any{"srv-idx", 0},
		},
		{
			index: "idx_sessions_server_state",
			query: `EXPLAIN QUERY PLAN SELECT session_id FROM sessions WHERE server_id = ? AND state = ?`,
			args:  []any{"srv-idx", SessionActive},
		},
		{
			index: "idx_turns_server_state",
			query: `EXPLAIN QUERY PLAN SELECT turn_id FROM turns WHERE server_id = ? AND state = ?`,
			args:  []any{"srv-idx", TurnRunning},
		},
	}
	for _, tc := range planCases {
		var name string
		if err := store.db.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='index' AND name=?`, tc.index).Scan(&name); err != nil {
			t.Fatalf("missing index %s: %v", tc.index, err)
		}
		rows, err := store.db.QueryContext(ctx, tc.query, tc.args...)
		if err != nil {
			t.Fatalf("EXPLAIN QUERY PLAN for %s: %v", tc.index, err)
		}
		var plan strings.Builder
		for rows.Next() {
			var id, parent, notUsed int
			var detail string
			if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
				_ = rows.Close()
				t.Fatalf("scan plan for %s: %v", tc.index, err)
			}
			plan.WriteString(detail)
			plan.WriteByte('\n')
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("close plan rows for %s: %v", tc.index, err)
		}
		if !strings.Contains(plan.String(), tc.index) {
			t.Fatalf("query plan did not use %s:\n%s", tc.index, plan.String())
		}
	}

	// Verify reopen after checkpoint tightens newly created -wal/-shm once on first commit.
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := Open(dbPath, Options{Clock: clk})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if _, err := reopened.CommitActivity(ctx, ActivityRecord{Level: LevelL0, Kind: "after-reopen"}, nil); err != nil {
		t.Fatalf("CommitActivity after reopen: %v", err)
	}
	if !reopened.walTightened.Load() {
		t.Fatalf("expected walTightened=true after first commit on reopened DB")
	}
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat %s: %v", p, err)
		}
		if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s perm = %o, want 0600", p, fi.Mode().Perm())
		}
	}
}

func TestBuildDSNWindowsDrivePath(t *testing.T) {
	dsn := buildDSN("C:/Users/a/ianus.db", false, 5*time.Second)
	if !strings.HasPrefix(dsn, "file:///C:/Users/a/ianus.db?") {
		t.Fatalf("buildDSN drive path = %q, want prefix file:///C:/Users/a/ianus.db?", dsn)
	}
	roDSN := buildReadOnlyDSN("C:/Users/a/ianus.db", 5*time.Second)
	if !strings.HasPrefix(roDSN, "file:///C:/Users/a/ianus.db?") {
		t.Fatalf("buildReadOnlyDSN drive path = %q, want prefix file:///C:/Users/a/ianus.db?", roDSN)
	}
	unixDSN := buildDSN("/tmp/my dir/ianus.db", false, 5*time.Second)
	if !strings.HasPrefix(unixDSN, "file:///tmp/my%20dir/ianus.db?") {
		t.Fatalf("buildDSN unix path with space = %q, want prefix file:///tmp/my%%20dir/ianus.db?", unixDSN)
	}
	if runtime.GOOS == "windows" {
		winDSN := buildDSN(`C:\Users\a\ianus.db`, false, 5*time.Second)
		if !strings.HasPrefix(winDSN, "file:///C:/Users/a/ianus.db?") {
			t.Fatalf("buildDSN backslash path = %q, want prefix file:///C:/Users/a/ianus.db?", winDSN)
		}
		winRO := buildReadOnlyDSN(`C:\Users\a\ianus.db`, 5*time.Second)
		if !strings.HasPrefix(winRO, "file:///C:/Users/a/ianus.db?") {
			t.Fatalf("buildReadOnlyDSN backslash path = %q, want prefix file:///C:/Users/a/ianus.db?", winRO)
		}
	}
}
