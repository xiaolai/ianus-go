package journal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// ImportCheckpointFilter filters ListImportCheckpoints and
// DeleteImportCheckpointsByScope queries. Empty fields match all rows.
type ImportCheckpointFilter struct {
	Provider       string
	AccountID      string
	SourcePathHash string
}

const selectImportCheckpointSQL = `
SELECT checkpoint_id, provider, account_id, source_path_hash,
       cursor_token, items_imported, last_digest, updated_at
FROM import_checkpoints`

// UpsertImportCheckpoint atomically inserts or updates a one-way import
// checkpoint. If checkpoint_id already exists under a different
// (provider, account_id, source_path_hash) scope, it fails closed with ErrConflict.
func (s *Store) UpsertImportCheckpoint(ctx context.Context, rec ImportCheckpointRecord) (ImportCheckpointRecord, error) {
	var saved ImportCheckpointRecord
	err := s.WithTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = tx.UpsertImportCheckpoint(ctx, rec)
		return err
	})
	return saved, err
}

// UpsertImportCheckpoint inserts or updates an import checkpoint inside an
// active BEGIN IMMEDIATE transaction while enforcing immutable scoping on
// (provider, account_id, source_path_hash).
func (tx *Tx) UpsertImportCheckpoint(ctx context.Context, rec ImportCheckpointRecord) (ImportCheckpointRecord, error) {
	if rec.CheckpointID == "" || rec.Provider == "" || rec.AccountID == "" || rec.SourcePathHash == "" {
		return ImportCheckpointRecord{}, fmt.Errorf("%w: checkpoint_id, provider, account_id, and source_path_hash are required", ErrInvalidInput)
	}
	if rec.ItemsImported < 0 {
		return ImportCheckpointRecord{}, fmt.Errorf("%w: items_imported must be non-negative", ErrInvalidInput)
	}
	existing, err := tx.getImportCheckpoint(ctx, rec.CheckpointID)
	if err == nil {
		if existing.Provider != rec.Provider ||
			existing.AccountID != rec.AccountID ||
			existing.SourcePathHash != rec.SourcePathHash {
			return ImportCheckpointRecord{}, fmt.Errorf("%w: checkpoint_id=%s scope mismatch", ErrConflict, rec.CheckpointID)
		}
	} else if !errors.Is(err, ErrNotFound) {
		return ImportCheckpointRecord{}, err
	}

	rec.UpdatedAt = tx.now
	_, err = tx.tx.ExecContext(ctx, `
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
		return ImportCheckpointRecord{}, mapSQLiteErr(err)
	}
	return rec, nil
}

// GetImportCheckpoint retrieves an import checkpoint by ID.
func (s *Store) GetImportCheckpoint(ctx context.Context, checkpointID string) (ImportCheckpointRecord, error) {
	if err := s.checkOpen(); err != nil {
		return ImportCheckpointRecord{}, err
	}
	return scanImportCheckpoint(s.db.QueryRowContext(ctx, selectImportCheckpointSQL+` WHERE checkpoint_id = ?`, checkpointID))
}

func (tx *Tx) getImportCheckpoint(ctx context.Context, checkpointID string) (ImportCheckpointRecord, error) {
	return scanImportCheckpoint(tx.tx.QueryRowContext(ctx, selectImportCheckpointSQL+` WHERE checkpoint_id = ?`, checkpointID))
}

// GetImportCheckpointByScope fetches the unique checkpoint matching
// (provider, accountID, sourcePathHash). Returns ErrNotFound if none exist and
// ErrConflict if multiple rows share the scope.
func (s *Store) GetImportCheckpointByScope(ctx context.Context, provider, accountID, sourcePathHash string) (ImportCheckpointRecord, error) {
	if err := s.checkOpen(); err != nil {
		return ImportCheckpointRecord{}, err
	}
	if provider == "" || accountID == "" || sourcePathHash == "" {
		return ImportCheckpointRecord{}, fmt.Errorf("%w: provider, account_id, and source_path_hash are required", ErrInvalidInput)
	}
	rows, err := s.db.QueryContext(
		ctx,
		selectImportCheckpointSQL+` WHERE provider = ? AND account_id = ? AND source_path_hash = ? ORDER BY updated_at DESC, checkpoint_id ASC LIMIT 2`,
		provider, accountID, sourcePathHash,
	)
	if err != nil {
		return ImportCheckpointRecord{}, fmt.Errorf("journal: get import_checkpoint by scope: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var found []ImportCheckpointRecord
	for rows.Next() {
		rec, err := scanImportCheckpoint(rows)
		if err != nil {
			return ImportCheckpointRecord{}, err
		}
		found = append(found, rec)
	}
	if err := rows.Err(); err != nil {
		return ImportCheckpointRecord{}, fmt.Errorf("journal: iterate import_checkpoint scope: %w", err)
	}
	switch len(found) {
	case 0:
		return ImportCheckpointRecord{}, ErrNotFound
	case 1:
		return found[0], nil
	default:
		return ImportCheckpointRecord{}, fmt.Errorf("%w: multiple checkpoints match scope", ErrConflict)
	}
}

const importCheckpointFilterWhere = ` WHERE (? = '' OR provider = ?) AND (? = '' OR account_id = ?) AND (? = '' OR source_path_hash = ?)`

// ListImportCheckpoints returns import checkpoints matching filter ordered by
// checkpoint_id ascending.
func (s *Store) ListImportCheckpoints(ctx context.Context, filter ImportCheckpointFilter) ([]ImportCheckpointRecord, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(
		ctx,
		selectImportCheckpointSQL+importCheckpointFilterWhere+` ORDER BY checkpoint_id ASC`,
		filter.Provider, filter.Provider,
		filter.AccountID, filter.AccountID,
		filter.SourcePathHash, filter.SourcePathHash,
	)
	if err != nil {
		return nil, fmt.Errorf("journal: list import_checkpoints: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]ImportCheckpointRecord, 0)
	for rows.Next() {
		rec, err := scanImportCheckpoint(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("journal: iterate import_checkpoints: %w", err)
	}
	return out, nil
}

// DeleteImportCheckpoint deletes one checkpoint by ID. Returns ErrNotFound if
// no row matched.
func (s *Store) DeleteImportCheckpoint(ctx context.Context, checkpointID string) error {
	if checkpointID == "" {
		return fmt.Errorf("%w: checkpoint_id is required", ErrInvalidInput)
	}
	return s.WithTx(ctx, func(tx *Tx) error {
		res, err := tx.tx.ExecContext(ctx, `DELETE FROM import_checkpoints WHERE checkpoint_id = ?`, checkpointID)
		if err != nil {
			return fmt.Errorf("journal: delete import_checkpoint: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("journal: delete import_checkpoint rows affected: %w", err)
		}
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// DeleteImportCheckpointsByScope deletes checkpoints matching filter. At least
// one filter field must be non-empty to prevent accidental full-table wipes.
func (s *Store) DeleteImportCheckpointsByScope(ctx context.Context, filter ImportCheckpointFilter) (int64, error) {
	if filter.Provider == "" && filter.AccountID == "" && filter.SourcePathHash == "" {
		return 0, fmt.Errorf("%w: at least one scope filter field is required", ErrInvalidInput)
	}
	var deleted int64
	err := s.WithTx(ctx, func(tx *Tx) error {
		res, err := tx.tx.ExecContext(
			ctx,
			`DELETE FROM import_checkpoints`+importCheckpointFilterWhere,
			filter.Provider, filter.Provider,
			filter.AccountID, filter.AccountID,
			filter.SourcePathHash, filter.SourcePathHash,
		)
		if err != nil {
			return fmt.Errorf("journal: delete import_checkpoints by scope: %w", err)
		}
		deleted, err = res.RowsAffected()
		if err != nil {
			return fmt.Errorf("journal: delete import_checkpoints rows affected: %w", err)
		}
		return nil
	})
	return deleted, err
}

func scanImportCheckpoint(row rowScanner) (ImportCheckpointRecord, error) {
	var rec ImportCheckpointRecord
	err := row.Scan(
		&rec.CheckpointID, &rec.Provider, &rec.AccountID, &rec.SourcePathHash,
		&rec.CursorToken, &rec.ItemsImported, &rec.LastDigest, &rec.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return ImportCheckpointRecord{}, ErrNotFound
	}
	if err != nil {
		return ImportCheckpointRecord{}, fmt.Errorf("journal: scan import_checkpoint: %w", err)
	}
	return rec, nil
}
