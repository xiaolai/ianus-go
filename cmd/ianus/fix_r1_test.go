package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	_ "modernc.org/sqlite"
)

const realSchemaV1DDL = `
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    INTEGER PRIMARY KEY,
    applied_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS accounts (
    account_id      TEXT PRIMARY KEY,
    provider        TEXT NOT NULL,
    isolation_mode  INTEGER NOT NULL CHECK (isolation_mode IN (0, 1)),
    profile_dir     TEXT NOT NULL,
    generation      INTEGER NOT NULL DEFAULT 1,
    auth_state      INTEGER NOT NULL CHECK (auth_state BETWEEN 0 AND 4),
    identity_digest TEXT NOT NULL DEFAULT '',
    quarantined     INTEGER NOT NULL DEFAULT 0 CHECK (quarantined IN (0, 1)),
    quarantine_note TEXT NOT NULL DEFAULT '',
    backend_env_ref TEXT NOT NULL DEFAULT '',
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_single_slot_native
    ON accounts(provider)
    WHERE isolation_mode = 1 AND auth_state != 4;

CREATE TABLE IF NOT EXISTS servers (
    server_id        TEXT PRIMARY KEY,
    dialect          TEXT NOT NULL,
    provider         TEXT NOT NULL,
    account_id       TEXT NOT NULL REFERENCES accounts(account_id),
    isolation_scope  TEXT NOT NULL,
    state            INTEGER NOT NULL CHECK (state BETWEEN 0 AND 4),
    restart_attempts INTEGER NOT NULL DEFAULT 0,
    last_error       TEXT NOT NULL DEFAULT '',
    pid              INTEGER NOT NULL DEFAULT 0,
    pgid             INTEGER NOT NULL DEFAULT 0,
    os_start_time    INTEGER NOT NULL DEFAULT 0,
    started_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
    session_id         TEXT PRIMARY KEY,
    server_id          TEXT NOT NULL REFERENCES servers(server_id),
    account_id         TEXT NOT NULL REFERENCES accounts(account_id),
    provider           TEXT NOT NULL,
    dialect            TEXT NOT NULL,
    account_generation INTEGER NOT NULL,
    native_id          TEXT,
    isolation_mode     INTEGER NOT NULL CHECK (isolation_mode IN (0, 1)),
    cwd                TEXT NOT NULL,
    state              INTEGER NOT NULL CHECK (state BETWEEN 0 AND 3),
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_sessions_native_binding
    ON sessions(provider, account_id, account_generation, native_id)
    WHERE native_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_sessions_server_state
    ON sessions(server_id, state);

CREATE TABLE IF NOT EXISTS turns (
    turn_id            TEXT PRIMARY KEY,
    session_id         TEXT NOT NULL REFERENCES sessions(session_id),
    server_id          TEXT NOT NULL REFERENCES servers(server_id),
    account_id         TEXT NOT NULL REFERENCES accounts(account_id),
    account_generation INTEGER NOT NULL,
    principal          TEXT NOT NULL,
    request_id         TEXT NOT NULL,
    request_digest     BLOB NOT NULL CHECK (length(request_digest) = 32),
    state              INTEGER NOT NULL CHECK (state BETWEEN 0 AND 6),
    committed_output   INTEGER NOT NULL DEFAULT 0 CHECK (committed_output IN (0, 1)),
    error_code         TEXT NOT NULL DEFAULT '',
    error_message      TEXT NOT NULL DEFAULT '',
    started_at         INTEGER NOT NULL,
    completed_at       INTEGER,
    updated_at         INTEGER NOT NULL,
    UNIQUE(principal, session_id, request_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_turns_active_session
    ON turns(session_id)
    WHERE state IN (0, 1, 2);
CREATE INDEX IF NOT EXISTS idx_turns_server_state
    ON turns(server_id, state);

CREATE TABLE IF NOT EXISTS leases (
    lease_id      TEXT PRIMARY KEY,
    server_id     TEXT NOT NULL REFERENCES servers(server_id),
    turn_id       TEXT REFERENCES turns(turn_id),
    pid           INTEGER NOT NULL,
    pgid          INTEGER NOT NULL,
    os_start_time INTEGER NOT NULL,
    lock_key      TEXT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('active', 'released', 'lost')),
    acquired_at   INTEGER NOT NULL,
    released_at   INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_leases_active_lock
    ON leases(lock_key)
    WHERE status = 'active';

CREATE TABLE IF NOT EXISTS activities (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts           INTEGER NOT NULL,
    server_id    TEXT NOT NULL DEFAULT '',
    session_id   TEXT NOT NULL DEFAULT '',
    turn_id      TEXT NOT NULL DEFAULT '',
    account_id   TEXT NOT NULL DEFAULT '',
    provider     TEXT NOT NULL DEFAULT '',
    dialect      TEXT NOT NULL DEFAULT '',
    level        INTEGER NOT NULL CHECK (level BETWEEN 0 AND 2),
    kind         TEXT NOT NULL,
    payload_json BLOB,
    raw_json     BLOB,
    redacted     INTEGER NOT NULL CHECK (redacted = 1)
);
CREATE INDEX IF NOT EXISTS idx_activities_session_seq ON activities(session_id, seq);
CREATE INDEX IF NOT EXISTS idx_activities_turn_seq    ON activities(turn_id, seq);
CREATE INDEX IF NOT EXISTS idx_activities_account_seq ON activities(account_id, seq);
CREATE INDEX IF NOT EXISTS idx_activities_server_seq  ON activities(server_id, seq);

CREATE TABLE IF NOT EXISTS import_checkpoints (
    checkpoint_id    TEXT PRIMARY KEY,
    provider         TEXT NOT NULL,
    account_id       TEXT NOT NULL REFERENCES accounts(account_id),
    source_path_hash TEXT NOT NULL,
    cursor_token     TEXT NOT NULL DEFAULT '',
    items_imported   INTEGER NOT NULL DEFAULT 0,
    last_digest      TEXT NOT NULL DEFAULT '',
    updated_at       INTEGER NOT NULL
);
`

func fileSHA256(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path) //nolint:gosec // G304: test temp DB path
	if err != nil {
		t.Fatalf("read %s for sha256: %v", path, err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func seedV1DB(t *testing.T, home string) string {
	t.Helper()
	dbPath := filepath.Join(home, "runtime.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open v1: %v", err)
	}
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, realSchemaV1DDL); err != nil {
		t.Fatalf("exec realSchemaV1DDL: %v", err)
	}
	stmts := []string{
		`INSERT INTO schema_migrations(version, applied_at) VALUES (1, 100)`,
		`INSERT INTO accounts(account_id, provider, isolation_mode, profile_dir, generation, auth_state, created_at, updated_at) VALUES ('v1-acct', 'claude', 0, '/tmp/v1-claude', 1, 1, 100, 100)`,
		`INSERT INTO servers(server_id, dialect, provider, account_id, isolation_scope, state, started_at, updated_at) VALUES ('v1-srv', 'claudestream-v1', 'claude', 'v1-acct', 'isolated:v1-acct', 4, 100, 100)`,
		`INSERT INTO sessions(session_id, server_id, account_id, provider, dialect, account_generation, isolation_mode, cwd, state, created_at, updated_at) VALUES ('v1-sess', 'v1-srv', 'v1-acct', 'claude', 'claudestream-v1', 1, 0, '/tmp', 3, 100, 100)`,
		`INSERT INTO turns(turn_id, session_id, server_id, account_id, account_generation, principal, request_id, request_digest, state, started_at, updated_at) VALUES ('v1-turn', 'v1-sess', 'v1-srv', 'v1-acct', 1, 'local', 'r1', zeroblob(32), 3, 100, 100)`,
		`INSERT INTO leases(lease_id, server_id, turn_id, pid, pgid, os_start_time, lock_key, status, acquired_at, released_at) VALUES ('v1-lease', 'v1-srv', 'v1-turn', 1, 1, 1, 'server:v1', 'released', 100, 101)`,
		`INSERT INTO activities(ts, server_id, session_id, turn_id, account_id, provider, dialect, level, kind, payload_json, redacted) VALUES (100, 'v1-srv', 'v1-sess', 'v1-turn', 'v1-acct', 'claude', 'claudestream-v1', 0, 'turn.completed', '{"state":"completed"}', 1)`,
		`PRAGMA user_version = 1`,
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("exec %q: %v", stmt, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close v1 db: %v", err)
	}
	return dbPath
}

func assertDBUserVersion(t *testing.T, dbPath string, want int) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?mode=ro")
	if err != nil {
		t.Fatalf("open ro: %v", err)
	}
	defer func() { _ = db.Close() }()
	var got int
	if err := db.QueryRowContext(context.Background(), `PRAGMA user_version`).Scan(&got); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	if got != want {
		t.Fatalf("user_version = %d, want %d", got, want)
	}
	var cnt int
	if err := db.QueryRowContext(context.Background(), `SELECT count(*) FROM sqlite_master WHERE type='table' AND name='account_probes'`).Scan(&cnt); err != nil {
		t.Fatalf("check account_probes: %v", err)
	}
	if want < 2 && cnt != 0 {
		t.Fatalf("v%d DB unexpectedly contains account_probes table", want)
	}
}

func TestR1EmptyHomeNeverCreatesDB(t *testing.T) {
	ctx := context.Background()
	emptyHome := t.TempDir()
	dbPath := filepath.Join(emptyHome, "runtime.db")
	noCallRunner := cliFakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{}, errors.New("runner must not be called")
	}}

	// probe --cached --account X -> error, no runtime.db created.
	var out, errBuf bytes.Buffer
	err := cmdProbeWithRunner(ctx, []string{"--home", emptyHome, "--cached", "--account", "missing-acct"}, noCallRunner, &out, &errBuf)
	if err == nil || !strings.Contains(err.Error(), `account "missing-acct" not found`) {
		t.Fatalf("cached missing account err = %v", err)
	}
	if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("probe --cached --account created runtime.db: %v", statErr)
	}

	// probe --no-persist --account X -> error, no runtime.db created.
	out.Reset()
	errBuf.Reset()
	err = cmdProbeWithRunner(ctx, []string{"--home", emptyHome, "--no-persist", "--account", "missing-acct"}, noCallRunner, &out, &errBuf)
	if err == nil || !strings.Contains(err.Error(), `account "missing-acct" not found`) {
		t.Fatalf("no-persist missing account err = %v", err)
	}
	if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("probe --no-persist --account created runtime.db: %v", statErr)
	}

	// probe --cached -> [] exit 0, no runtime.db created.
	out.Reset()
	errBuf.Reset()
	if err := cmdProbeWithRunner(ctx, []string{"--home", emptyHome, "--cached", "--json"}, noCallRunner, &out, &errBuf); err != nil {
		t.Fatalf("probe --cached empty err = %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("probe --cached empty stdout = %q, want []", out.String())
	}
	if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("probe --cached created runtime.db: %v", statErr)
	}

	// doctor --home <empty> --json -> last_seq=0, accounts=[], active_leases=[], no runtime.db created.
	out.Reset()
	errBuf.Reset()
	if err := runCLI([]string{"doctor", "--home", emptyHome, "--json"}, &out, &errBuf); err != nil {
		t.Fatalf("doctor empty err = %v", err)
	}
	var doc runtime.DoctorReport
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatalf("decode doctor JSON: %v (%s)", err, out.String())
	}
	if doc.LastSeq != 0 || doc.Accounts == nil || len(doc.Accounts) != 0 || doc.ActiveLeases == nil || len(doc.ActiveLeases) != 0 {
		t.Fatalf("unexpected empty doctor report: %+v", doc)
	}
	if _, ok := doc.Binaries["codex"]; !ok {
		t.Fatalf("doctor binaries missing codex key: %+v", doc.Binaries)
	}
	if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("doctor created runtime.db: %v", statErr)
	}
}

func TestR1V1DBStaysUnmigratedAcrossDoctorCachedAndNoPersist(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	dbPath := seedV1DB(t, home)
	beforeSHA := fileSHA256(t, dbPath)

	var out, errBuf bytes.Buffer
	if err := runCLI([]string{"doctor", "--home", home, "--json"}, &out, &errBuf); err != nil {
		t.Fatalf("doctor v1 err = %v", err)
	}
	var doc runtime.DoctorReport
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatalf("decode doctor v1 JSON: %v", err)
	}
	if len(doc.Accounts) != 1 || doc.Accounts[0].AccountID != "v1-acct" {
		t.Fatalf("doctor v1 accounts = %+v", doc.Accounts)
	}
	assertDBUserVersion(t, dbPath, 1)
	if after := fileSHA256(t, dbPath); after != beforeSHA {
		t.Fatalf("doctor modified v1 DB bytes: before=%s after=%s", beforeSHA, after)
	}

	out.Reset()
	errBuf.Reset()
	if err := runCLI([]string{"account", "list", "--home", home, "--json"}, &out, &errBuf); err != nil {
		t.Fatalf("account list v1 err = %v", err)
	}
	assertDBUserVersion(t, dbPath, 1)
	if after := fileSHA256(t, dbPath); after != beforeSHA {
		t.Fatalf("account list modified v1 DB bytes: before=%s after=%s", beforeSHA, after)
	}

	runner := cliFakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		return quota.RunResult{ExitCode: 1, Stdout: []byte(`{"loggedIn":false,"authMethod":"none"}`)}, nil
	}}

	out.Reset()
	errBuf.Reset()
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--cached", "--json"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("probe --cached v1 err = %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("probe --cached v1 stdout = %q, want []", out.String())
	}
	assertDBUserVersion(t, dbPath, 1)
	if after := fileSHA256(t, dbPath); after != beforeSHA {
		t.Fatalf("probe --cached modified v1 DB bytes: before=%s after=%s", beforeSHA, after)
	}

	out.Reset()
	errBuf.Reset()
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--cached", "--account", "v1-acct", "--json"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("probe --cached --account v1 err = %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("probe --cached --account v1 stdout = %q, want []", out.String())
	}
	assertDBUserVersion(t, dbPath, 1)
	if after := fileSHA256(t, dbPath); after != beforeSHA {
		t.Fatalf("probe --cached --account modified v1 DB bytes: before=%s after=%s", beforeSHA, after)
	}

	out.Reset()
	errBuf.Reset()
	if err := cmdProbeWithRunner(ctx, []string{"--home", home, "--no-persist", "--account", "v1-acct", "--json"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("probe --no-persist --account v1 err = %v", err)
	}
	var obs []quota.Observation
	if err := json.Unmarshal(out.Bytes(), &obs); err != nil {
		t.Fatalf("decode no-persist v1 obs: %v (%s)", err, out.String())
	}
	if len(obs) != 1 || obs[0].AccountID != "v1-acct" {
		t.Fatalf("unexpected no-persist v1 obs: %+v", obs)
	}
	if !strings.Contains(out.String(), `"mode":"isolated"`) || !strings.Contains(out.String(), `"ttl_seconds":300`) {
		t.Fatalf("expected string mode and ttl_seconds in probe JSON: %s", out.String())
	}
	assertDBUserVersion(t, dbPath, 1)
	if after := fileSHA256(t, dbPath); after != beforeSHA {
		t.Fatalf("probe --no-persist modified v1 DB bytes: before=%s after=%s", beforeSHA, after)
	}
}

func TestR1EphemeralNativeUsesCanonicalAgyLockPath(t *testing.T) {
	home := t.TempDir()
	wantLock := filepath.Join(home, "locks", "agy-auth.lock")
	var sawLock bool
	runner := cliFakeRunner{fn: func(_ context.Context, _ quota.RunSpec) (quota.RunResult, error) {
		if _, err := os.Stat(wantLock); err == nil {
			sawLock = true
		}
		return quota.RunResult{ExitCode: 1, Stderr: []byte("Error: not signed in")}, nil
	}}

	var out, errBuf bytes.Buffer
	if err := cmdProbeWithRunner(context.Background(), []string{"--home", home, "--mode", "native", "--provider", "agy", "--no-persist", "--json"}, runner, &out, &errBuf); err != nil {
		t.Fatalf("ephemeral native agy probe err = %v", err)
	}
	if !sawLock {
		t.Fatalf("expected canonical lock file %s during ephemeral native agy probe", wantLock)
	}
	if _, err := os.Stat(filepath.Join(home, "runtime.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ephemeral native probe unexpectedly created runtime.db: %v", err)
	}
}
