package journal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// RegisterAccountTx validates existing profile directories inside a single
// BEGIN IMMEDIATE transaction (eliminating TOCTOU nesting races) and inserts
// the account record.
func (s *Store) RegisterAccountTx(
	ctx context.Context,
	rec AccountRecord,
	checkOverlap func(existingDirs []string) error,
) (AccountRecord, error) {
	var saved AccountRecord
	err := s.WithTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = tx.RegisterAccount(ctx, rec, checkOverlap)
		return err
	})
	return saved, err
}

// RegisterAccount inserts an account inside an existing Tx after running
// checkOverlap against every currently stored profile_dir.
func (tx *Tx) RegisterAccount(
	ctx context.Context,
	rec AccountRecord,
	checkOverlap func(existingDirs []string) error,
) (AccountRecord, error) {
	if rec.AccountID == "" || rec.Provider == "" || rec.ProfileDir == "" {
		return AccountRecord{}, fmt.Errorf("%w: account_id, provider, and profile_dir are required", ErrInvalidInput)
	}
	if rec.IsolationMode > IsolationNative || rec.AuthState > AuthLoggedOut {
		return AccountRecord{}, fmt.Errorf("%w: invalid isolation_mode or auth_state", ErrInvalidInput)
	}
	if checkOverlap != nil {
		dirs, err := tx.listProfileDirs(ctx)
		if err != nil {
			return AccountRecord{}, err
		}
		if err := checkOverlap(dirs); err != nil {
			return AccountRecord{}, err
		}
	}
	if rec.Generation <= 0 {
		rec.Generation = 1
	}
	rec.QuarantineNote = redactText(rec.QuarantineNote, tx.store.redact)
	rec.BackendEnvRef = redactText(rec.BackendEnvRef, tx.store.redact)
	if rec.CreatedAt == 0 {
		rec.CreatedAt = tx.now
	}
	rec.UpdatedAt = tx.now

	_, err := tx.tx.ExecContext(ctx, `
INSERT INTO accounts(
    account_id, provider, isolation_mode, profile_dir, generation,
    auth_state, identity_digest, quarantined, quarantine_note,
    backend_env_ref, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.AccountID, rec.Provider, rec.IsolationMode, rec.ProfileDir, rec.Generation,
		rec.AuthState, rec.IdentityDigest, boolToInt(rec.Quarantined), rec.QuarantineNote,
		rec.BackendEnvRef, rec.CreatedAt, rec.UpdatedAt,
	)
	if err != nil {
		return AccountRecord{}, mapSQLiteErr(err)
	}
	return rec, nil
}

func (tx *Tx) listProfileDirs(ctx context.Context) ([]string, error) {
	rows, err := tx.tx.QueryContext(ctx, `SELECT profile_dir FROM accounts`)
	if err != nil {
		return nil, fmt.Errorf("journal: list profile_dirs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var dirs []string
	for rows.Next() {
		var d string
		if err := rows.Scan(&d); err != nil {
			return nil, fmt.Errorf("journal: scan profile_dir: %w", err)
		}
		dirs = append(dirs, d)
	}
	return dirs, rows.Err()
}

// GetAccount fetches one account by ID.
func (s *Store) GetAccount(ctx context.Context, accountID string) (AccountRecord, error) {
	if err := s.checkOpen(); err != nil {
		return AccountRecord{}, err
	}
	return scanAccount(s.db.QueryRowContext(ctx, selectAccountSQL+` WHERE account_id = ?`, accountID))
}

func (tx *Tx) getAccount(ctx context.Context, accountID string) (AccountRecord, error) {
	return scanAccount(tx.tx.QueryRowContext(ctx, selectAccountSQL+` WHERE account_id = ?`, accountID))
}

// ListAccounts returns accounts ordered by account_id. Empty provider returns all.
func (s *Store) ListAccounts(ctx context.Context, provider string) ([]AccountRecord, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	query := selectAccountSQL
	var args []any
	if provider != "" {
		query += ` WHERE provider = ?`
		args = append(args, provider)
	}
	query += ` ORDER BY account_id ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("journal: list accounts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]AccountRecord, 0)
	for rows.Next() {
		rec, err := scanAccount(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// HasActiveNativeSlot reports whether provider already has a non-logged-out
// native account other than excludeAccountID.
func (s *Store) HasActiveNativeSlot(ctx context.Context, provider, excludeAccountID string) (bool, error) {
	if err := s.checkOpen(); err != nil {
		return false, err
	}
	var count int
	err := s.db.QueryRowContext(
		ctx,
		`SELECT COUNT(1) FROM accounts WHERE provider = ? AND isolation_mode = 1 AND auth_state != 4 AND account_id != ?`,
		provider, excludeAccountID,
	).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("journal: check native slot: %w", err)
	}
	return count > 0, nil
}

// UpdateAuthState updates auth_state and identity_digest, enforcing expectedGen
// when expectedGen > 0.
func (s *Store) UpdateAuthState(
	ctx context.Context,
	accountID string,
	expectedGen int64,
	authState uint8,
	identityDigest string,
) (AccountRecord, error) {
	if authState > AuthLoggedOut {
		return AccountRecord{}, fmt.Errorf("%w: invalid auth_state", ErrInvalidInput)
	}
	var saved AccountRecord
	err := s.WithTx(ctx, func(tx *Tx) error {
		cur, err := tx.getAccount(ctx, accountID)
		if err != nil {
			return err
		}
		if expectedGen > 0 && cur.Generation != expectedGen {
			return fmt.Errorf("%w: account=%s expected=%d actual=%d", ErrGenerationMismatch, accountID, expectedGen, cur.Generation)
		}
		_, err = tx.tx.ExecContext(
			ctx,
			`UPDATE accounts SET auth_state = ?, identity_digest = ?, updated_at = ? WHERE account_id = ?`,
			authState, identityDigest, tx.now, accountID,
		)
		if err != nil {
			return mapSQLiteErr(err)
		}
		cur.AuthState = authState
		cur.IdentityDigest = identityDigest
		cur.UpdatedAt = tx.now
		saved = cur
		return nil
	})
	return saved, err
}

// LogoutAccountAtomic bumps generation, sets auth_state=AuthLoggedOut, and
// fences all non-closed sessions belonging to accountID.
func (s *Store) LogoutAccountAtomic(ctx context.Context, accountID string, expectedGen int64) (AccountRecord, int, error) {
	var (
		saved  AccountRecord
		fenced int
	)
	err := s.WithTx(ctx, func(tx *Tx) error {
		cur, err := tx.getAccount(ctx, accountID)
		if err != nil {
			return err
		}
		if expectedGen > 0 && cur.Generation != expectedGen {
			return fmt.Errorf("%w: account=%s expected=%d actual=%d", ErrGenerationMismatch, accountID, expectedGen, cur.Generation)
		}
		nextGen := cur.Generation + 1
		if _, err := tx.tx.ExecContext(
			ctx,
			`UPDATE accounts SET generation = ?, auth_state = ?, updated_at = ? WHERE account_id = ?`,
			nextGen, AuthLoggedOut, tx.now, accountID,
		); err != nil {
			return mapSQLiteErr(err)
		}
		res, err := tx.tx.ExecContext(
			ctx,
			`UPDATE sessions SET state = ?, updated_at = ? WHERE account_id = ? AND state != ?`,
			SessionClosed, tx.now, accountID, SessionClosed,
		)
		if err != nil {
			return fmt.Errorf("journal: fence sessions on logout: %w", err)
		}
		if _, err := tx.tx.ExecContext(
			ctx,
			`DELETE FROM account_probes WHERE account_id = ?`,
			accountID,
		); err != nil {
			return fmt.Errorf("journal: delete account_probes on logout: %w", err)
		}
		n, _ := res.RowsAffected()
		fenced = int(n)
		cur.Generation = nextGen
		cur.AuthState = AuthLoggedOut
		cur.UpdatedAt = tx.now
		saved = cur
		return nil
	})
	return saved, fenced, err
}

// QuarantineAccountAtomic marks an account quarantined (sticky), bumps its
// generation, and fences all non-closed sessions belonging to it.
func (s *Store) QuarantineAccountAtomic(ctx context.Context, accountID string, expectedGen int64, note string) (AccountRecord, int, error) {
	var (
		saved  AccountRecord
		fenced int
	)
	err := s.WithTx(ctx, func(tx *Tx) error {
		cur, err := tx.getAccount(ctx, accountID)
		if err != nil {
			return err
		}
		if expectedGen > 0 && cur.Generation != expectedGen {
			return fmt.Errorf("%w: account=%s expected=%d actual=%d", ErrGenerationMismatch, accountID, expectedGen, cur.Generation)
		}
		nextGen := cur.Generation + 1
		safeNote := redactText(note, tx.store.redact)
		if _, err := tx.tx.ExecContext(
			ctx,
			`UPDATE accounts SET generation = ?, quarantined = 1, quarantine_note = ?, updated_at = ? WHERE account_id = ?`,
			nextGen, safeNote, tx.now, accountID,
		); err != nil {
			return mapSQLiteErr(err)
		}
		res, err := tx.tx.ExecContext(
			ctx,
			`UPDATE sessions SET state = ?, updated_at = ? WHERE account_id = ? AND state != ?`,
			SessionClosed, tx.now, accountID, SessionClosed,
		)
		if err != nil {
			return fmt.Errorf("journal: fence sessions on quarantine: %w", err)
		}
		if _, err := tx.tx.ExecContext(
			ctx,
			`DELETE FROM account_probes WHERE account_id = ?`,
			accountID,
		); err != nil {
			return fmt.Errorf("journal: delete account_probes on quarantine: %w", err)
		}
		n, _ := res.RowsAffected()
		fenced = int(n)
		cur.Generation = nextGen
		cur.Quarantined = true
		cur.QuarantineNote = safeNote
		cur.UpdatedAt = tx.now
		saved = cur
		return nil
	})
	return saved, fenced, err
}

// UpsertImportCheckpoint inserts or updates a one-way import checkpoint.
func (s *Store) UpsertImportCheckpoint(ctx context.Context, rec ImportCheckpointRecord) (ImportCheckpointRecord, error) {
	if rec.CheckpointID == "" || rec.Provider == "" || rec.AccountID == "" || rec.SourcePathHash == "" {
		return ImportCheckpointRecord{}, fmt.Errorf("%w: checkpoint_id, provider, account_id, and source_path_hash are required", ErrInvalidInput)
	}
	var saved ImportCheckpointRecord
	err := s.WithTx(ctx, func(tx *Tx) error {
		rec.UpdatedAt = tx.now
		_, err := tx.tx.ExecContext(ctx, `
INSERT INTO import_checkpoints(
    checkpoint_id, provider, account_id, source_path_hash,
    cursor_token, items_imported, last_digest, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(checkpoint_id) DO UPDATE SET
    cursor_token   = excluded.cursor_token,
    items_imported = excluded.items_imported,
    last_digest    = excluded.last_digest,
    updated_at     = excluded.updated_at`,
			rec.CheckpointID, rec.Provider, rec.AccountID, rec.SourcePathHash,
			rec.CursorToken, rec.ItemsImported, rec.LastDigest, rec.UpdatedAt,
		)
		if err != nil {
			return mapSQLiteErr(err)
		}
		saved = rec
		return nil
	})
	return saved, err
}

// GetImportCheckpoint retrieves an import checkpoint by ID.
func (s *Store) GetImportCheckpoint(ctx context.Context, checkpointID string) (ImportCheckpointRecord, error) {
	if err := s.checkOpen(); err != nil {
		return ImportCheckpointRecord{}, err
	}
	var rec ImportCheckpointRecord
	err := s.db.QueryRowContext(ctx, `
SELECT checkpoint_id, provider, account_id, source_path_hash,
       cursor_token, items_imported, last_digest, updated_at
FROM import_checkpoints WHERE checkpoint_id = ?`, checkpointID).Scan(
		&rec.CheckpointID, &rec.Provider, &rec.AccountID, &rec.SourcePathHash,
		&rec.CursorToken, &rec.ItemsImported, &rec.LastDigest, &rec.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return ImportCheckpointRecord{}, ErrNotFound
	}
	if err != nil {
		return ImportCheckpointRecord{}, fmt.Errorf("journal: get import_checkpoint: %w", err)
	}
	return rec, nil
}

const selectAccountSQL = `
SELECT account_id, provider, isolation_mode, profile_dir, generation,
       auth_state, identity_digest, quarantined, quarantine_note,
       backend_env_ref, created_at, updated_at
FROM accounts`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanAccount(row rowScanner) (AccountRecord, error) {
	var (
		rec         AccountRecord
		quarantined int
	)
	err := row.Scan(
		&rec.AccountID, &rec.Provider, &rec.IsolationMode, &rec.ProfileDir, &rec.Generation,
		&rec.AuthState, &rec.IdentityDigest, &quarantined, &rec.QuarantineNote,
		&rec.BackendEnvRef, &rec.CreatedAt, &rec.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return AccountRecord{}, ErrNotFound
	}
	if err != nil {
		return AccountRecord{}, fmt.Errorf("journal: scan account: %w", err)
	}
	rec.Quarantined = quarantined != 0
	return rec, nil
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
