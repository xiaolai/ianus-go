package journal

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
)

// AcquireLease inserts an active lease row. Duplicate active lock_keys fail
// with ErrActiveLeaseConflict.
func (s *Store) AcquireLease(ctx context.Context, rec LeaseRecord) (LeaseRecord, error) {
	if rec.LeaseID == "" || rec.ServerID == "" || rec.LockKey == "" {
		return LeaseRecord{}, fmt.Errorf("%w: lease_id, server_id, and lock_key are required", ErrInvalidInput)
	}
	var saved LeaseRecord
	err := s.WithTx(ctx, func(tx *Tx) error {
		var turnID any
		if rec.TurnID != "" {
			turnID = rec.TurnID
		}
		if rec.Status == "" {
			rec.Status = LeaseStatusActive
		}
		if rec.AcquiredAt == 0 {
			rec.AcquiredAt = tx.now
		}
		var released any
		if rec.ReleasedAt != nil {
			released = *rec.ReleasedAt
		}
		_, err := tx.tx.ExecContext(ctx, `
INSERT INTO leases(
    lease_id, server_id, turn_id, pid, pgid, os_start_time,
    lock_key, status, acquired_at, released_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			rec.LeaseID, rec.ServerID, turnID, rec.PID, rec.PGID, rec.OSStartTime,
			rec.LockKey, rec.Status, rec.AcquiredAt, released,
		)
		if err != nil {
			return mapSQLiteErr(err)
		}
		saved = rec
		return nil
	})
	return saved, err
}

// ReleaseLease transitions an active lease to released or lost.
func (s *Store) ReleaseLease(ctx context.Context, leaseID, status string) error {
	if status != LeaseStatusReleased && status != LeaseStatusLost {
		return fmt.Errorf("%w: invalid release status %q", ErrInvalidInput, status)
	}
	return s.WithTx(ctx, func(tx *Tx) error {
		res, err := tx.tx.ExecContext(ctx, `UPDATE leases SET status = ?, released_at = ? WHERE lease_id = ? AND status = 'active'`, status, tx.now, leaseID)
		if err != nil {
			return mapSQLiteErr(err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// DeleteLease removes a lease row by ID.
func (s *Store) DeleteLease(ctx context.Context, leaseID string) error {
	return s.WithTx(ctx, func(tx *Tx) error {
		res, err := tx.tx.ExecContext(ctx, `DELETE FROM leases WHERE lease_id = ?`, leaseID)
		if err != nil {
			return mapSQLiteErr(err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// ListActiveLeases returns all leases currently marked active.
func (s *Store) ListActiveLeases(ctx context.Context) ([]LeaseRecord, error) {
	return s.listLeases(ctx, true)
}

// ListLeases returns all leases ordered by acquired_at, lease_id.
func (s *Store) ListLeases(ctx context.Context) ([]LeaseRecord, error) {
	return s.listLeases(ctx, false)
}

func (s *Store) listLeases(ctx context.Context, activeOnly bool) ([]LeaseRecord, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	query := `SELECT lease_id, server_id, turn_id, pid, pgid, os_start_time, lock_key, status, acquired_at, released_at FROM leases`
	if activeOnly {
		query += ` WHERE status = 'active'`
	}
	query += ` ORDER BY acquired_at ASC, lease_id ASC`
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("journal: list leases: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]LeaseRecord, 0)
	for rows.Next() {
		var (
			rec      LeaseRecord
			turnID   sql.NullString
			released sql.NullInt64
		)
		if err := rows.Scan(
			&rec.LeaseID, &rec.ServerID, &turnID, &rec.PID, &rec.PGID, &rec.OSStartTime,
			&rec.LockKey, &rec.Status, &rec.AcquiredAt, &released,
		); err != nil {
			return nil, fmt.Errorf("journal: scan lease: %w", err)
		}
		rec.TurnID = turnID.String
		if released.Valid {
			v := released.Int64
			rec.ReleasedAt = &v
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// InsertActivity redacts rec and inserts it into activities inside tx.
func (tx *Tx) InsertActivity(ctx context.Context, rec ActivityRecord) (ActivityRecord, error) {
	if rec.Level > LevelL2 {
		return ActivityRecord{}, fmt.Errorf("%w: invalid activity level %d", ErrInvalidInput, rec.Level)
	}
	if rec.Kind == "" {
		return ActivityRecord{}, fmt.Errorf("%w: activity kind required", ErrInvalidInput)
	}
	rec = redactActivity(rec, tx.store.redact)
	if rec.TS == 0 {
		rec.TS = tx.now
	}
	var payload, raw any
	if len(rec.Payload) > 0 {
		payload = []byte(rec.Payload)
	}
	if len(rec.Raw) > 0 {
		raw = []byte(rec.Raw)
	}
	res, err := tx.tx.ExecContext(ctx, `
INSERT INTO activities(
    ts, server_id, session_id, turn_id, account_id,
    provider, dialect, level, kind, payload_json, raw_json, redacted
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)`,
		rec.TS, rec.ServerID, rec.SessionID, rec.TurnID, rec.AccountID,
		rec.Provider, rec.Dialect, rec.Level, rec.Kind, payload, raw,
	)
	if err != nil {
		return ActivityRecord{}, mapSQLiteErr(err)
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return ActivityRecord{}, fmt.Errorf("journal: read activity seq: %w", err)
	}
	rec.Seq = seq
	return rec, nil
}

// ReadFrom returns redacted activities with seq > afterSeq ordered ascending.
func (s *Store) ReadFrom(ctx context.Context, afterSeq int64, filter ActivityFilter, limit int) ([]ActivityRecord, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	if afterSeq < 0 || filter.MaxSeq < 0 || limit < 0 {
		return nil, fmt.Errorf("%w: afterSeq, maxSeq, and limit must be non-negative", ErrInvalidInput)
	}
	if limit == 0 {
		limit = DefaultReadLimit
	}
	conds := []string{"seq > ?"}
	args := []any{afterSeq}
	if filter.MaxSeq > 0 {
		conds = append(conds, "seq <= ?")
		args = append(args, filter.MaxSeq)
	}
	if filter.ServerID != "" {
		conds = append(conds, "server_id = ?")
		args = append(args, filter.ServerID)
	}
	if filter.SessionID != "" {
		conds = append(conds, "session_id = ?")
		args = append(args, filter.SessionID)
	}
	if filter.TurnID != "" {
		conds = append(conds, "turn_id = ?")
		args = append(args, filter.TurnID)
	}
	if filter.AccountID != "" {
		conds = append(conds, "account_id = ?")
		args = append(args, filter.AccountID)
	}
	if filter.MaxLevel != nil {
		conds = append(conds, "level <= ?")
		args = append(args, *filter.MaxLevel)
	}
	if len(filter.Kinds) > 0 {
		ph := make([]string, len(filter.Kinds))
		for i, k := range filter.Kinds {
			ph[i] = "?"
			args = append(args, k)
		}
		conds = append(conds, "kind IN ("+strings.Join(ph, ",")+")")
	}
	args = append(args, limit)
	//nolint:gosec // conds holds constant SQL predicates with ? placeholders only.
	query := `
SELECT seq, ts, server_id, session_id, turn_id, account_id,
       provider, dialect, level, kind, payload_json, raw_json, redacted
FROM activities
WHERE ` + strings.Join(conds, " AND ") + `
ORDER BY seq ASC
LIMIT ?`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("journal: read activities: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]ActivityRecord, 0)
	for rows.Next() {
		var (
			rec          ActivityRecord
			payload, raw []byte
			redacted     int
		)
		if err := rows.Scan(
			&rec.Seq, &rec.TS, &rec.ServerID, &rec.SessionID, &rec.TurnID, &rec.AccountID,
			&rec.Provider, &rec.Dialect, &rec.Level, &rec.Kind, &payload, &raw, &redacted,
		); err != nil {
			return nil, fmt.Errorf("journal: scan activity: %w", err)
		}
		if len(payload) > 0 {
			rec.Payload = json.RawMessage(payload)
		}
		if len(raw) > 0 {
			rec.Raw = json.RawMessage(raw)
		}
		rec.Redacted = redacted != 0
		out = append(out, rec)
	}
	return out, rows.Err()
}

// LastSeq returns the highest committed activity seq, or 0 if empty.
func (s *Store) LastSeq(ctx context.Context) (int64, error) {
	return s.LatestSeq(ctx)
}

// LatestSeq returns the highest committed activity seq, or 0 if empty.
func (s *Store) LatestSeq(ctx context.Context) (int64, error) {
	if err := s.checkOpen(); err != nil {
		return 0, err
	}
	var seq int64
	if err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM activities`).Scan(&seq); err != nil {
		return 0, fmt.Errorf("journal: latest seq: %w", err)
	}
	return seq, nil
}
