package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/internal/testutil"
)

func int64Ptr(v int64) *int64    { return &v }
func stringPtr(v string) *string { return &v }

func TestSchemaV2FreshDBAndCheckConstraints(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})

	var userVersion int
	if err := store.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&userVersion); err != nil {
		t.Fatalf("query user_version: %v", err)
	}
	if userVersion != 2 || SchemaVersion != 2 {
		t.Fatalf("user_version=%d SchemaVersion=%d, want 2", userVersion, SchemaVersion)
	}

	for _, ver := range []int{1, 2} {
		var got int
		if err := store.db.QueryRowContext(ctx, `SELECT version FROM schema_migrations WHERE version = ?`, ver).Scan(&got); err != nil {
			t.Fatalf("missing schema_migrations row %d: %v", ver, err)
		}
	}

	var tblName, idxName string
	if err := store.db.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name='account_probes'`).Scan(&tblName); err != nil {
		t.Fatalf("missing table account_probes: %v", err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='index' AND name='idx_account_probes_obs'`).Scan(&idxName); err != nil {
		t.Fatalf("missing index idx_account_probes_obs: %v", err)
	}

	acct, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-chk",
		Provider:      "codex",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(filepath.Dir(dbPath), "acct-chk"),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("RegisterAccountTx: %v", err)
	}

	// Verify SQLite CHECK constraints directly via SQL INSERT statements.
	badInserts := []struct {
		name string
		sql  string
	}{
		{
			name: "window_status_0_with_non_null_remaining_bp",
			sql: `INSERT INTO account_probes(account_id, scope, scope_key, generation, source, availability, observed_at, fetched_at, ttl_ns, has_snapshot, stale, window_status, remaining_bp, cooldown_until, cooldown_kind, updated_at)
			      VALUES ('acct-chk', 'account', '', 1, 'cli_json', 'observed', 100, 100, 1000, 1, 0, 0, 5000, NULL, 0, 100)`,
		},
		{
			name: "window_status_1_with_null_remaining_bp",
			sql: `INSERT INTO account_probes(account_id, scope, scope_key, generation, source, availability, observed_at, fetched_at, ttl_ns, has_snapshot, stale, window_status, remaining_bp, cooldown_until, cooldown_kind, updated_at)
			      VALUES ('acct-chk', 'account', '', 1, 'cli_json', 'observed', 100, 100, 1000, 1, 0, 1, NULL, NULL, 0, 100)`,
		},
		{
			name: "window_status_3_with_nonzero_remaining_bp",
			sql: `INSERT INTO account_probes(account_id, scope, scope_key, generation, source, availability, observed_at, fetched_at, ttl_ns, has_snapshot, stale, window_status, remaining_bp, cooldown_until, cooldown_kind, updated_at)
			      VALUES ('acct-chk', 'account', '', 1, 'cli_json', 'observed', 100, 100, 1000, 1, 0, 3, 1, NULL, 0, 100)`,
		},
		{
			name: "remaining_bp_out_of_range",
			sql: `INSERT INTO account_probes(account_id, scope, scope_key, generation, source, availability, observed_at, fetched_at, ttl_ns, has_snapshot, stale, window_status, remaining_bp, cooldown_until, cooldown_kind, updated_at)
			      VALUES ('acct-chk', 'account', '', 1, 'cli_json', 'observed', 100, 100, 1000, 1, 0, 1, 10001, NULL, 0, 100)`,
		},
		{
			name: "cooldown_kind_0_with_non_null_cooldown_until",
			sql: `INSERT INTO account_probes(account_id, scope, scope_key, generation, source, availability, observed_at, fetched_at, ttl_ns, has_snapshot, stale, window_status, remaining_bp, cooldown_until, cooldown_kind, updated_at)
			      VALUES ('acct-chk', 'account', '', 1, 'cli_json', 'observed', 100, 100, 1000, 1, 0, 0, NULL, 999, 0, 100)`,
		},
		{
			name: "cooldown_kind_1_with_null_cooldown_until",
			sql: `INSERT INTO account_probes(account_id, scope, scope_key, generation, source, availability, observed_at, fetched_at, ttl_ns, has_snapshot, stale, window_status, remaining_bp, cooldown_until, cooldown_kind, updated_at)
			      VALUES ('acct-chk', 'account', '', 1, 'cli_json', 'observed', 100, 100, 1000, 1, 0, 0, NULL, NULL, 1, 100)`,
		},
		{
			name: "cooldown_until_non_positive",
			sql: `INSERT INTO account_probes(account_id, scope, scope_key, generation, source, availability, observed_at, fetched_at, ttl_ns, has_snapshot, stale, window_status, remaining_bp, cooldown_until, cooldown_kind, updated_at)
			      VALUES ('acct-chk', 'account', '', 1, 'cli_json', 'observed', 100, 100, 1000, 1, 0, 0, NULL, 0, 1, 100)`,
		},
		{
			name: "invalid_scope",
			sql: `INSERT INTO account_probes(account_id, scope, scope_key, generation, source, availability, observed_at, fetched_at, ttl_ns, has_snapshot, stale, window_status, remaining_bp, cooldown_until, cooldown_kind, updated_at)
			      VALUES ('acct-chk', 'provider', '', 1, 'cli_json', 'observed', 0, 100, 1000, 0, 0, 0, NULL, NULL, 0, 100)`,
		},
		{
			name: "foreign_key_missing_account",
			sql: `INSERT INTO account_probes(account_id, scope, scope_key, generation, source, availability, observed_at, fetched_at, ttl_ns, has_snapshot, stale, window_status, remaining_bp, cooldown_until, cooldown_kind, updated_at)
			      VALUES ('missing-acct', 'account', '', 1, 'cli_json', 'observed', 0, 100, 1000, 0, 0, 0, NULL, NULL, 0, 100)`,
		},
	}
	for _, tc := range badInserts {
		if _, err := store.db.ExecContext(ctx, tc.sql); err == nil {
			t.Fatalf("%s: expected SQLite CHECK/FK constraint error, got nil", tc.name)
		}
	}
	_ = acct
}

func TestV1ToV2MigrationPreservesAllRowsAndRejectsV3(t *testing.T) {
	ctx := context.Background()
	env := testutil.HermeticEnv(t)
	dbPath := filepath.Join(env.Root, "v1-data", "ianus.db")
	absPath, err := preparePrivateDBPath(dbPath)
	if err != nil {
		t.Fatalf("preparePrivateDBPath: %v", err)
	}

	// Build a genuine v1 SQLite database before opening with journal.Open.
	rawDB, err := sql.Open("sqlite", buildDSN(absPath, false, DefaultBusyTimeout))
	if err != nil {
		t.Fatalf("open raw v1 sqlite: %v", err)
	}
	const v1Time = int64(1700000000000000000)
	if _, err := rawDB.ExecContext(ctx, schemaV1DDL); err != nil {
		_ = rawDB.Close()
		t.Fatalf("exec schemaV1DDL: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `INSERT INTO schema_migrations(version, applied_at) VALUES (1, ?)`, v1Time); err != nil {
		_ = rawDB.Close()
		t.Fatalf("insert migration v1: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `PRAGMA user_version = 1`); err != nil {
		_ = rawDB.Close()
		t.Fatalf("set user_version=1: %v", err)
	}

	digest := sha256.Sum256([]byte("v1-req"))
	profileDir := filepath.Join(env.Root, "profiles", "acct-v1")
	seedStmts := []struct {
		query string
		args  []any
	}{
		{
			query: `INSERT INTO accounts(account_id, provider, isolation_mode, profile_dir, generation, auth_state, identity_digest, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			args:  []any{"acct-v1", "codex", IsolationIsolated, profileDir, 3, AuthLoggedIn, "dig-v1", v1Time, v1Time},
		},
		{
			query: `INSERT INTO servers(server_id, dialect, provider, account_id, isolation_scope, state, started_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			args:  []any{"srv-v1", "codexapp-v1", "codex", "acct-v1", "isolated:acct-v1", ServerReady, v1Time, v1Time},
		},
		{
			query: `INSERT INTO sessions(session_id, server_id, account_id, provider, dialect, account_generation, native_id, isolation_mode, cwd, state, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			args:  []any{"sess-v1", "srv-v1", "acct-v1", "codex", "codexapp-v1", 3, "nat-v1", IsolationIsolated, env.Root, SessionActive, v1Time, v1Time},
		},
		{
			query: `INSERT INTO turns(turn_id, session_id, server_id, account_id, account_generation, principal, request_id, request_digest, state, committed_output, started_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			args:  []any{"turn-v1", "sess-v1", "srv-v1", "acct-v1", 3, "caesar", "req-v1", digest[:], TurnCompleted, 1, v1Time, v1Time},
		},
		{
			query: `INSERT INTO leases(lease_id, server_id, turn_id, pid, pgid, os_start_time, lock_key, status, acquired_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			args:  []any{"lease-v1", "srv-v1", "turn-v1", 42, 42, 999, "server:codex:acct-v1", LeaseStatusReleased, v1Time},
		},
		{
			query: `INSERT INTO activities(ts, server_id, session_id, turn_id, account_id, provider, dialect, level, kind, payload_json, redacted) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)`,
			args:  []any{v1Time, "srv-v1", "sess-v1", "turn-v1", "acct-v1", "codex", "codexapp-v1", LevelL0, "turn.completed", []byte(`{"ok":true}`)},
		},
		{
			query: `INSERT INTO import_checkpoints(checkpoint_id, provider, account_id, source_path_hash, cursor_token, items_imported, last_digest, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			args:  []any{"cp-v1", "codex", "acct-v1", "hash-1", "cur-9", 7, "dig-9", v1Time},
		},
	}
	for _, st := range seedStmts {
		if _, err := rawDB.ExecContext(ctx, st.query, st.args...); err != nil {
			_ = rawDB.Close()
			t.Fatalf("seed v1 row: %v", err)
		}
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close raw v1 db: %v", err)
	}

	// Reopen through journal.Open -> must migrate v1 -> v2 preserving every v1 row.
	store, err := Open(absPath, Options{})
	if err != nil {
		t.Fatalf("Open v1 db for migration: %v", err)
	}

	var userVersion int
	if err := store.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&userVersion); err != nil {
		_ = store.Close()
		t.Fatalf("read user_version after migration: %v", err)
	}
	if userVersion != 2 {
		_ = store.Close()
		t.Fatalf("user_version after migration = %d, want 2", userVersion)
	}

	acct, err := store.GetAccount(ctx, "acct-v1")
	if err != nil || acct.Generation != 3 || acct.IdentityDigest != "dig-v1" {
		_ = store.Close()
		t.Fatalf("v1 account after migration = (%+v, %v)", acct, err)
	}
	srv, err := store.GetServer(ctx, "srv-v1")
	if err != nil || srv.AccountID != "acct-v1" {
		_ = store.Close()
		t.Fatalf("v1 server after migration = (%+v, %v)", srv, err)
	}
	sess, err := store.GetSession(ctx, "sess-v1")
	if err != nil || sess.NativeID != "nat-v1" {
		_ = store.Close()
		t.Fatalf("v1 session after migration = (%+v, %v)", sess, err)
	}
	turn, err := store.GetTurn(ctx, "turn-v1")
	if err != nil || !turn.CommittedOutput || turn.RequestDigest != digest {
		_ = store.Close()
		t.Fatalf("v1 turn after migration = (%+v, %v)", turn, err)
	}
	leases, err := store.ListLeases(ctx)
	if err != nil || len(leases) != 1 || leases[0].LeaseID != "lease-v1" {
		_ = store.Close()
		t.Fatalf("v1 leases after migration = (%+v, %v)", leases, err)
	}
	acts, err := store.ReadFrom(ctx, 0, ActivityFilter{}, 10)
	if err != nil || len(acts) != 1 || acts[0].Kind != "turn.completed" {
		_ = store.Close()
		t.Fatalf("v1 activities after migration = (%+v, %v)", acts, err)
	}
	cp, err := store.GetImportCheckpoint(ctx, "cp-v1")
	if err != nil || cp.ItemsImported != 7 || cp.CursorToken != "cur-9" {
		_ = store.Close()
		t.Fatalf("v1 checkpoint after migration = (%+v, %v)", cp, err)
	}

	// Verify account_probes works immediately on migrated store.
	if _, _, err := store.UpsertAccountProbe(ctx, AccountProbeRecord{
		AccountID:    "acct-v1",
		Scope:        ProbeScopeAccount,
		Generation:   3,
		Source:       ProbeSourceCLIJSON,
		Availability: ProbeAvailObserved,
		HasSnapshot:  true,
		ObservedAt:   v1Time,
		TTLNS:        300_000_000_000,
		WindowStatus: WindowAvailable,
		RemainingBP:  int64Ptr(8500),
		WindowsJSON:  []byte(`[{"id":"5h","remaining_pct":85}]`),
	}, nil, nil); err != nil {
		_ = store.Close()
		t.Fatalf("UpsertAccountProbe on migrated v2 db: %v", err)
	}

	// Version 3 must fail closed with ErrUnsupportedSchemaVersion.
	if _, err := store.db.ExecContext(ctx, `PRAGMA user_version = 3`); err != nil {
		_ = store.Close()
		t.Fatalf("set user_version=3: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := Open(absPath, Options{}); !errors.Is(err, ErrUnsupportedSchemaVersion) {
		t.Fatalf("Open version=3 err = %v, want ErrUnsupportedSchemaVersion", err)
	}
}

func TestAccountProbesNullVsZeroAndReopenPersistence(t *testing.T) {
	ctx := context.Background()
	store, dbPath, clk := openTestStore(t, Options{})

	emptyList, err := store.ListAccountProbes(ctx, "")
	if err != nil || emptyList == nil || len(emptyList) != 0 {
		t.Fatalf("empty ListAccountProbes = (%#v, %v), want non-nil empty slice", emptyList, err)
	}
	if _, found, err := store.GetAccountProbe(ctx, "acct-1", ProbeScopeAccount, ""); err != nil || found {
		t.Fatalf("missing GetAccountProbe = (found=%v, err=%v), want (false, nil)", found, err)
	}

	acct, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-null",
		Provider:      "claude",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(filepath.Dir(dbPath), "acct-null"),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("RegisterAccountTx: %v", err)
	}

	// Case 1: Unknown remaining_bp (nil), nil BalanceJSON, nil PlanType/OrgType/RateLimitTier/CooldownUntil.
	unknownRec := AccountProbeRecord{
		AccountID:      acct.AccountID,
		Scope:          ProbeScopeAccount,
		ScopeKey:       "",
		Generation:     acct.Generation,
		Source:         ProbeSourceCLIJSON,
		Availability:   ProbeAvailObserved,
		ObservedAt:     0,
		TTLNS:          300_000_000_000,
		HasSnapshot:    false,
		Stale:          false,
		WindowStatus:   WindowUnknown,
		RemainingBP:    nil,
		CooldownUntil:  nil,
		CooldownKind:   CooldownNone,
		AuthState:      AuthLoggedIn,
		IdentityDigest: "sha256deadbeef",
		PlanType:       nil,
		OrgType:        nil,
		RateLimitTier:  nil,
		JWTUnverified:  false,
		WindowsJSON:    nil,
		BalanceJSON:    nil,
	}
	var commitCalled bool
	saved, committed, err := store.UpsertAccountProbe(ctx, unknownRec, []ActivityRecord{
		{
			Provider: "claude",
			Level:    LevelL1,
			Kind:     "account.status",
			Payload:  json.RawMessage(`{"auth_state":1}`),
		},
	}, func(p AccountProbeRecord, acts []ActivityRecord) {
		commitCalled = true
		if p.RemainingBP != nil || len(acts) != 1 || acts[0].AccountID != acct.AccountID {
			t.Errorf("unexpected onCommit args: probe=%+v acts=%+v", p, acts)
		}
	})
	if err != nil || !commitCalled || len(committed) != 1 {
		t.Fatalf("UpsertAccountProbe unknown = (%+v, %+v, %v), commitCalled=%v", saved, committed, err, commitCalled)
	}
	gotUnknown, found, err := store.GetAccountProbe(ctx, acct.AccountID, ProbeScopeAccount, "")
	if err != nil || !found {
		t.Fatalf("GetAccountProbe unknown = (found=%v, err=%v)", found, err)
	}
	if gotUnknown.RemainingBP != nil || gotUnknown.CooldownUntil != nil || gotUnknown.PlanType != nil || gotUnknown.OrgType != nil || gotUnknown.RateLimitTier != nil || gotUnknown.BalanceJSON != nil {
		t.Fatalf("expected nil pointers/BalanceJSON to stay nil, got %+v", gotUnknown)
	}
	if string(gotUnknown.WindowsJSON) != "[]" {
		t.Fatalf("WindowsJSON = %q, want []", string(gotUnknown.WindowsJSON))
	}

	// Case 2: Explicit 0 remaining_bp (WindowExhausted), non-nil CooldownUntil, PlanType, BalanceJSON on model scope.
	obsTS := clk.Now().UTC().UnixNano()
	cduTS := obsTS + 60_000_000_000
	exhaustedRec := AccountProbeRecord{
		AccountID:      acct.AccountID,
		Scope:          ProbeScopeModel,
		ScopeKey:       "claude-sonnet-5-5",
		Generation:     acct.Generation,
		Source:         ProbeSourcePassiveSignal,
		Availability:   ProbeAvailObserved,
		ObservedAt:     obsTS,
		FetchedAt:      obsTS,
		TTLNS:          300_000_000_000,
		HasSnapshot:    true,
		Stale:          false,
		WindowStatus:   WindowExhausted,
		RemainingBP:    int64Ptr(0),
		CooldownUntil:  int64Ptr(cduTS),
		CooldownKind:   CooldownQuota429,
		AuthState:      AuthLoggedIn,
		IdentityDigest: "sha256deadbeef",
		PlanType:       stringPtr("max"),
		OrgType:        stringPtr("enterprise"),
		RateLimitTier:  stringPtr("tier_4"),
		JWTUnverified:  true,
		WindowsJSON:    []byte(`[{"id":"5h","remaining_pct":0,"used_pct":100}]`),
		BalanceJSON:    []byte(`{"available":true,"credits":12.5}`),
		LastError:      "",
	}
	if _, _, err := store.UpsertAccountProbe(ctx, exhaustedRec, nil, nil); err != nil {
		t.Fatalf("UpsertAccountProbe exhausted: %v", err)
	}

	// Close and reopen to verify crash/restart persistence.
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := Open(dbPath, Options{Clock: clk})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	gotZero, found, err := reopened.GetAccountProbe(ctx, acct.AccountID, ProbeScopeModel, "claude-sonnet-5-5")
	if err != nil || !found {
		t.Fatalf("GetAccountProbe exhausted after reopen = (found=%v, err=%v)", found, err)
	}
	if gotZero.RemainingBP == nil || *gotZero.RemainingBP != 0 {
		t.Fatalf("RemainingBP = %v, want non-nil 0", gotZero.RemainingBP)
	}
	if gotZero.CooldownUntil == nil || *gotZero.CooldownUntil != cduTS {
		t.Fatalf("CooldownUntil = %v, want %d", gotZero.CooldownUntil, cduTS)
	}
	if gotZero.PlanType == nil || *gotZero.PlanType != "max" || gotZero.OrgType == nil || *gotZero.OrgType != "enterprise" || gotZero.RateLimitTier == nil || *gotZero.RateLimitTier != "tier_4" || !gotZero.JWTUnverified {
		t.Fatalf("metadata mismatch after reopen: %+v", gotZero)
	}
	if string(gotZero.BalanceJSON) != `{"available":true,"credits":12.5}` {
		t.Fatalf("BalanceJSON = %q", string(gotZero.BalanceJSON))
	}

	all, err := reopened.ListAccountProbes(ctx, "")
	if err != nil || len(all) != 2 {
		t.Fatalf("ListAccountProbes('') = (%d rows, %v), want 2", len(all), err)
	}
	if all[0].Scope != ProbeScopeAccount || all[1].Scope != ProbeScopeModel {
		t.Fatalf("unexpected ListAccountProbes order: %+v", all)
	}

	// Verify ON CONFLICT DO UPDATE clears nullable fields back to NULL cleanly.
	updatedToUnknown := exhaustedRec
	updatedToUnknown.WindowStatus = WindowUnknown
	updatedToUnknown.RemainingBP = nil
	updatedToUnknown.CooldownKind = CooldownNone
	updatedToUnknown.CooldownUntil = nil
	updatedToUnknown.PlanType = nil
	updatedToUnknown.OrgType = nil
	updatedToUnknown.RateLimitTier = nil
	updatedToUnknown.BalanceJSON = nil
	if _, _, err := reopened.UpsertAccountProbe(ctx, updatedToUnknown, nil, nil); err != nil {
		t.Fatalf("UpsertAccountProbe update to nil: %v", err)
	}
	gotCleared, found, err := reopened.GetAccountProbe(ctx, acct.AccountID, ProbeScopeModel, "claude-sonnet-5-5")
	if err != nil || !found {
		t.Fatalf("GetAccountProbe after clear = (found=%v, err=%v)", found, err)
	}
	if gotCleared.RemainingBP != nil || gotCleared.CooldownUntil != nil || gotCleared.PlanType != nil || gotCleared.OrgType != nil || gotCleared.RateLimitTier != nil || gotCleared.BalanceJSON != nil {
		t.Fatalf("expected cleared nullable fields to be nil, got %+v", gotCleared)
	}
}

func TestAccountProbesGenerationFenceLogoutAndQuarantineDeletion(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})

	a1, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-logout",
		Provider:      "codex",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(filepath.Dir(dbPath), "acct-logout"),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("Register acct-logout: %v", err)
	}
	a2, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-quar",
		Provider:      "grok",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(filepath.Dir(dbPath), "acct-quar"),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("Register acct-quar: %v", err)
	}

	for _, id := range []string{a1.AccountID, a2.AccountID} {
		if _, _, err := store.UpsertAccountProbe(ctx, AccountProbeRecord{
			AccountID:    id,
			Scope:        ProbeScopeAccount,
			Generation:   1,
			Source:       ProbeSourceCLIJSON,
			Availability: ProbeAvailObserved,
			HasSnapshot:  true,
			ObservedAt:   100,
			TTLNS:        1000,
			WindowStatus: WindowAvailable,
			RemainingBP:  int64Ptr(9000),
		}, nil, nil); err != nil {
			t.Fatalf("seed probe %s: %v", id, err)
		}
	}

	// LogoutAccountAtomic with wrong expectedGen must fail and leave probe untouched.
	if _, _, err := store.LogoutAccountAtomic(ctx, a1.AccountID, 99); !errors.Is(err, ErrGenerationMismatch) {
		t.Fatalf("wrong gen logout err = %v, want ErrGenerationMismatch", err)
	}
	if _, found, err := store.GetAccountProbe(ctx, a1.AccountID, ProbeScopeAccount, ""); err != nil || !found {
		t.Fatalf("probe should still exist after failed logout: found=%v err=%v", found, err)
	}

	// Valid LogoutAccountAtomic bumps generation and deletes account_probes in same tx.
	loggedOut, _, err := store.LogoutAccountAtomic(ctx, a1.AccountID, 1)
	if err != nil || loggedOut.Generation != 2 {
		t.Fatalf("LogoutAccountAtomic = (%+v, %v)", loggedOut, err)
	}
	if _, found, err := store.GetAccountProbe(ctx, a1.AccountID, ProbeScopeAccount, ""); err != nil || found {
		t.Fatalf("probe survived LogoutAccountAtomic: found=%v err=%v", found, err)
	}

	// QuarantineAccountAtomic bumps generation and deletes account_probes in same tx.
	quar, _, err := store.QuarantineAccountAtomic(ctx, a2.AccountID, 1, "revoked")
	if err != nil || quar.Generation != 2 {
		t.Fatalf("QuarantineAccountAtomic = (%+v, %v)", quar, err)
	}
	if _, found, err := store.GetAccountProbe(ctx, a2.AccountID, ProbeScopeAccount, ""); err != nil || found {
		t.Fatalf("probe survived QuarantineAccountAtomic: found=%v err=%v", found, err)
	}

	// Stale generation probe upsert is rejected with ErrGenerationMismatch and callback is NOT called.
	cbCalled := false
	if _, _, err := store.UpsertAccountProbe(ctx, AccountProbeRecord{
		AccountID:    a1.AccountID,
		Scope:        ProbeScopeAccount,
		Generation:   1, // stale! account is now at gen 2
		Source:       ProbeSourceCLIJSON,
		Availability: ProbeAvailObserved,
		HasSnapshot:  true,
		ObservedAt:   200,
		TTLNS:        1000,
		WindowStatus: WindowAvailable,
		RemainingBP:  int64Ptr(7500),
	}, []ActivityRecord{{Level: LevelL1, Kind: "quota.observed"}}, func(AccountProbeRecord, []ActivityRecord) {
		cbCalled = true
	}); !errors.Is(err, ErrGenerationMismatch) || cbCalled {
		t.Fatalf("stale probe upsert err=%v cbCalled=%v, want ErrGenerationMismatch and false", err, cbCalled)
	}
	if _, found, err := store.GetAccountProbe(ctx, a1.AccountID, ProbeScopeAccount, ""); err != nil || found {
		t.Fatalf("stale probe inserted despite ErrGenerationMismatch: found=%v err=%v", found, err)
	}
	if lastSeq, err := store.LastSeq(ctx); err != nil || lastSeq != 0 {
		t.Fatalf("stale activity persisted despite ErrGenerationMismatch: lastSeq=%d err=%v", lastSeq, err)
	}

	// Gen 2 upsert succeeds; DeleteAccountProbes removes it cleanly; empty accountID rejected.
	if _, _, err := store.UpsertAccountProbe(ctx, AccountProbeRecord{
		AccountID:    a1.AccountID,
		Scope:        ProbeScopeAccount,
		Generation:   2,
		Source:       ProbeSourceCLIJSON,
		Availability: ProbeAvailObserved,
		HasSnapshot:  true,
		ObservedAt:   300,
		TTLNS:        1000,
		WindowStatus: WindowLow,
		RemainingBP:  int64Ptr(1500),
	}, nil, nil); err != nil {
		t.Fatalf("gen 2 probe upsert: %v", err)
	}
	if err := store.DeleteAccountProbes(ctx, ""); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("DeleteAccountProbes('') err = %v, want ErrInvalidInput", err)
	}
	if err := store.DeleteAccountProbes(ctx, a1.AccountID); err != nil {
		t.Fatalf("DeleteAccountProbes: %v", err)
	}
	list, err := store.ListAccountProbes(ctx, a1.AccountID)
	if err != nil || list == nil || len(list) != 0 {
		t.Fatalf("ListAccountProbes after delete = (%#v, %v)", list, err)
	}
}

func TestAccountProbesSecretRedactionCanary(t *testing.T) {
	ctx := context.Background()
	customToken := "CANARY_PROBE_CUSTOM_TOKEN_12345" //nolint:gosec // Synthetic test canary.
	canaries := []string{
		customToken,
		"sk-PROBE9876543210abcdef123456",
		"CANARY_PROBE_BEARER_XYZ",
		"CANARY_PROBE_JSON_TOKEN",
		"CANARY_PROBE_BALANCE_APIKEY",
		"CANARY_PROBE_ERR_SECRET",
		"CANARY_PROBE_ACTIVITY_SECRET",
	}
	redactFn := func(s string) string {
		return strings.ReplaceAll(s, customToken, "[REDACTED]")
	}
	store, dbPath, _ := openTestStore(t, Options{Redact: redactFn})

	acct, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     "acct-redact",
		Provider:      "grok",
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(filepath.Dir(dbPath), "acct-redact"),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("RegisterAccountTx: %v", err)
	}

	_, _, err = store.UpsertAccountProbe(ctx, AccountProbeRecord{
		AccountID:    acct.AccountID,
		Scope:        ProbeScopeAccount,
		Generation:   1,
		Source:       ProbeSourcePluginHTTP,
		Availability: ProbeAvailError,
		HasSnapshot:  false,
		TTLNS:        1000,
		WindowStatus: WindowUnknown,
		WindowsJSON:  []byte(`[{"id":"5h","label":"Bearer CANARY_PROBE_BEARER_XYZ","token":"CANARY_PROBE_JSON_TOKEN"}]`),
		BalanceJSON:  []byte(`{"api_key":"CANARY_PROBE_BALANCE_APIKEY","note":"` + customToken + `"}`),
		LastError:    "upstream failed sk-PROBE9876543210abcdef123456 secret=" + "CANARY_PROBE_ERR_SECRET " + customToken,
	}, []ActivityRecord{
		{
			Provider: "grok",
			Level:    LevelL1,
			Kind:     "quota.observed",
			Payload:  json.RawMessage(`{"error":"Bearer CANARY_PROBE_ACTIVITY_SECRET ` + customToken + `"}`),
		},
	}, nil)
	if err != nil {
		t.Fatalf("UpsertAccountProbe redaction: %v", err)
	}

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	defer func() { _ = rawDB.Close() }()

	var (
		winBytes, balBytes []byte
		lastErr            string
	)
	if err := rawDB.QueryRowContext(ctx, `SELECT windows_json, balance_json, last_error FROM account_probes WHERE account_id='acct-redact'`).
		Scan(&winBytes, &balBytes, &lastErr); err != nil {
		t.Fatalf("select account_probes: %v", err)
	}
	var payloadBytes []byte
	if err := rawDB.QueryRowContext(ctx, `SELECT payload_json FROM activities LIMIT 1`).Scan(&payloadBytes); err != nil {
		t.Fatalf("select activity: %v", err)
	}

	combined := string(winBytes) + string(balBytes) + lastErr + string(payloadBytes)
	for _, c := range canaries {
		if strings.Contains(combined, c) {
			t.Fatalf("SQLite SELECT leaked canary %q in %s", c, combined)
		}
	}

	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		data, err := os.ReadFile(p) //nolint:gosec // Test temp DB path.
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		for _, c := range canaries {
			if bytes.Contains(data, []byte(c)) {
				t.Fatalf("raw file %s leaked canary %q", p, c)
			}
		}
	}
}
