package journal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const schemaV1DDL = `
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

func verifyPragmas(ctx context.Context, db *sql.DB, isMemory bool) error {
	var journalMode string
	if err := db.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&journalMode); err != nil {
		return fmt.Errorf("journal: query journal_mode: %w", err)
	}
	wantMode := "wal"
	if isMemory {
		wantMode = "memory"
	}
	if !strings.EqualFold(journalMode, wantMode) {
		return fmt.Errorf("journal: expected journal_mode=%s, got %q", wantMode, journalMode)
	}

	var foreignKeys int
	if err := db.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil {
		return fmt.Errorf("journal: query foreign_keys: %w", err)
	}
	if foreignKeys != 1 {
		return fmt.Errorf("journal: expected foreign_keys=1, got %d", foreignKeys)
	}

	var syncMode int
	if err := db.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&syncMode); err != nil {
		return fmt.Errorf("journal: query synchronous: %w", err)
	}
	if syncMode != 2 {
		return fmt.Errorf("journal: expected synchronous=FULL(2), got %d", syncMode)
	}
	return nil
}

func migrate(ctx context.Context, db *sql.DB, nowNanos int64) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("journal: begin migration tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	var version int
	if err := tx.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return fmt.Errorf("journal: read user_version: %w", err)
	}
	if version < 0 || version > SchemaVersion {
		return fmt.Errorf("%w: db=%d supported=%d", ErrUnsupportedSchemaVersion, version, SchemaVersion)
	}
	if version == 0 {
		if _, err := tx.ExecContext(ctx, schemaV1DDL); err != nil {
			return fmt.Errorf("journal: apply schema v1: %w", err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT OR IGNORE INTO schema_migrations(version, applied_at) VALUES (1, ?)`,
			nowNanos,
		); err != nil {
			return fmt.Errorf("journal: record migration v1: %w", err)
		}
		version = 1
	} else {
		var applied int
		if err := tx.QueryRowContext(ctx, `SELECT version FROM schema_migrations WHERE version = 1`).Scan(&applied); err != nil {
			return fmt.Errorf("journal: verify schema_migrations v1: %w", err)
		}
	}

	if version == 1 {
		if _, err := tx.ExecContext(ctx, schemaV2DDL); err != nil {
			return fmt.Errorf("journal: apply schema v2: %w", err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT OR IGNORE INTO schema_migrations(version, applied_at) VALUES (2, ?)`,
			nowNanos,
		); err != nil {
			return fmt.Errorf("journal: record migration v2: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `PRAGMA user_version = 2`); err != nil {
			return fmt.Errorf("journal: set user_version=2: %w", err)
		}
	} else {
		var applied int
		if err := tx.QueryRowContext(ctx, `SELECT version FROM schema_migrations WHERE version = 2`).Scan(&applied); err != nil {
			return fmt.Errorf("journal: verify schema_migrations v2: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("journal: commit migration: %w", err)
	}
	return nil
}

func mapSQLiteErr(err error) error {
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) {
		return err
	}
	if sqliteErr.Code() == sqlite3.SQLITE_CONSTRAINT_UNIQUE {
		msg := sqliteErr.Error()
		switch {
		case strings.Contains(msg, "accounts.provider"):
			return fmt.Errorf("%w: %w", ErrSingleSlotNativeConflict, err)
		case strings.Contains(msg, "turns.session_id") && !strings.Contains(msg, "request_id"):
			return fmt.Errorf("%w: %w", ErrActiveTurnExists, err)
		case strings.Contains(msg, "leases.lock_key"):
			return fmt.Errorf("%w: %w", ErrActiveLeaseConflict, err)
		default:
			return fmt.Errorf("%w: %w", ErrConflict, err)
		}
	}
	if sqliteErr.Code() == sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY {
		return fmt.Errorf("%w: %w", ErrConflict, err)
	}
	return err
}
