package journal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// UpsertServer inserts or updates a server row.
func (s *Store) UpsertServer(ctx context.Context, rec ServerRecord) (ServerRecord, error) {
	var saved ServerRecord
	err := s.WithTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = tx.UpsertServer(ctx, rec)
		return err
	})
	return saved, err
}

// UpsertServer inserts or updates a server row inside tx.
func (tx *Tx) UpsertServer(ctx context.Context, rec ServerRecord) (ServerRecord, error) {
	if rec.ServerID == "" || rec.Dialect == "" || rec.Provider == "" || rec.AccountID == "" || rec.IsolationScope == "" {
		return ServerRecord{}, fmt.Errorf("%w: server_id, dialect, provider, account_id, and isolation_scope are required", ErrInvalidInput)
	}
	if rec.State > ServerStopped {
		return ServerRecord{}, fmt.Errorf("%w: invalid server state", ErrInvalidInput)
	}
	rec.LastError = redactText(rec.LastError, tx.store.redact)
	if rec.StartedAt == 0 {
		rec.StartedAt = tx.now
	}
	rec.UpdatedAt = tx.now
	_, err := tx.tx.ExecContext(ctx, `
INSERT INTO servers(
    server_id, dialect, provider, account_id, isolation_scope,
    state, restart_attempts, last_error, pid, pgid, os_start_time,
    started_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(server_id) DO UPDATE SET
    state            = excluded.state,
    restart_attempts = excluded.restart_attempts,
    last_error       = excluded.last_error,
    pid              = excluded.pid,
    pgid             = excluded.pgid,
    os_start_time    = excluded.os_start_time,
    updated_at       = excluded.updated_at`,
		rec.ServerID, rec.Dialect, rec.Provider, rec.AccountID, rec.IsolationScope,
		rec.State, rec.RestartAttempts, rec.LastError, rec.PID, rec.PGID, rec.OSStartTime,
		rec.StartedAt, rec.UpdatedAt,
	)
	if err != nil {
		return ServerRecord{}, mapSQLiteErr(err)
	}
	return rec, nil
}

// GetServer fetches a server record by ID.
func (s *Store) GetServer(ctx context.Context, serverID string) (ServerRecord, error) {
	if err := s.checkOpen(); err != nil {
		return ServerRecord{}, err
	}
	var rec ServerRecord
	err := s.db.QueryRowContext(ctx, `
SELECT server_id, dialect, provider, account_id, isolation_scope,
       state, restart_attempts, last_error, pid, pgid, os_start_time,
       started_at, updated_at
FROM servers WHERE server_id = ?`, serverID).Scan(
		&rec.ServerID, &rec.Dialect, &rec.Provider, &rec.AccountID, &rec.IsolationScope,
		&rec.State, &rec.RestartAttempts, &rec.LastError, &rec.PID, &rec.PGID, &rec.OSStartTime,
		&rec.StartedAt, &rec.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return ServerRecord{}, ErrNotFound
	}
	if err != nil {
		return ServerRecord{}, fmt.Errorf("journal: get server: %w", err)
	}
	return rec, nil
}

// UpdateServerPID updates live process identity, state, attempts, and error.
func (s *Store) UpdateServerPID(
	ctx context.Context,
	serverID string,
	pid, pgid int,
	osStartTime uint64,
	st uint8,
	attempts uint64,
	lastErr string,
) error {
	if st > ServerStopped {
		return fmt.Errorf("%w: invalid server state", ErrInvalidInput)
	}
	return s.WithTx(ctx, func(tx *Tx) error {
		res, err := tx.tx.ExecContext(ctx, `
UPDATE servers
SET pid = ?, pgid = ?, os_start_time = ?, state = ?, restart_attempts = ?, last_error = ?, updated_at = ?
WHERE server_id = ?`,
			pid, pgid, osStartTime, st, attempts, redactText(lastErr, tx.store.redact), tx.now, serverID,
		)
		if err != nil {
			return mapSQLiteErr(err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// CreateSession inserts a session after verifying account_generation matches
// the account's current generation.
func (s *Store) CreateSession(ctx context.Context, rec SessionRecord) (SessionRecord, error) {
	var saved SessionRecord
	err := s.WithTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = tx.CreateSession(ctx, rec)
		return err
	})
	return saved, err
}

// CreateSession inserts a session inside tx with generation fencing.
func (tx *Tx) CreateSession(ctx context.Context, rec SessionRecord) (SessionRecord, error) {
	if rec.SessionID == "" || rec.ServerID == "" || rec.AccountID == "" || rec.Provider == "" || rec.Dialect == "" {
		return SessionRecord{}, fmt.Errorf("%w: session required fields missing", ErrInvalidInput)
	}
	if rec.IsolationMode > IsolationNative || rec.State > SessionClosed {
		return SessionRecord{}, fmt.Errorf("%w: invalid session mode or state", ErrInvalidInput)
	}
	acct, err := tx.getAccount(ctx, rec.AccountID)
	if err != nil {
		return SessionRecord{}, err
	}
	if rec.AccountGeneration != acct.Generation {
		return SessionRecord{}, fmt.Errorf("%w: session=%s expected=%d actual=%d", ErrGenerationMismatch, rec.SessionID, rec.AccountGeneration, acct.Generation)
	}
	var nativeID any
	if rec.NativeID != "" {
		nativeID = rec.NativeID
	}
	if rec.CreatedAt == 0 {
		rec.CreatedAt = tx.now
	}
	rec.UpdatedAt = tx.now
	_, err = tx.tx.ExecContext(ctx, `
INSERT INTO sessions(
    session_id, server_id, account_id, provider, dialect, account_generation,
    native_id, isolation_mode, cwd, state, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.SessionID, rec.ServerID, rec.AccountID, rec.Provider, rec.Dialect, rec.AccountGeneration,
		nativeID, rec.IsolationMode, rec.CWD, rec.State, rec.CreatedAt, rec.UpdatedAt,
	)
	if err != nil {
		return SessionRecord{}, mapSQLiteErr(err)
	}
	return rec, nil
}

// GetSession fetches one session by ID.
func (s *Store) GetSession(ctx context.Context, sessionID string) (SessionRecord, error) {
	if err := s.checkOpen(); err != nil {
		return SessionRecord{}, err
	}
	var (
		rec      SessionRecord
		nativeID sql.NullString
	)
	err := s.db.QueryRowContext(ctx, `
SELECT session_id, server_id, account_id, provider, dialect, account_generation,
       native_id, isolation_mode, cwd, state, created_at, updated_at
FROM sessions WHERE session_id = ?`, sessionID).Scan(
		&rec.SessionID, &rec.ServerID, &rec.AccountID, &rec.Provider, &rec.Dialect, &rec.AccountGeneration,
		&nativeID, &rec.IsolationMode, &rec.CWD, &rec.State, &rec.CreatedAt, &rec.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return SessionRecord{}, ErrNotFound
	}
	if err != nil {
		return SessionRecord{}, fmt.Errorf("journal: get session: %w", err)
	}
	rec.NativeID = nativeID.String
	return rec, nil
}

// UpdateSessionState updates session state (and optional nativeID), enforcing
// expectedGen against both the session row and the parent account row.
func (s *Store) UpdateSessionState(ctx context.Context, sessionID string, expectedGen int64, st uint8, nativeID string) error {
	if st > SessionClosed {
		return fmt.Errorf("%w: invalid session state", ErrInvalidInput)
	}
	return s.WithTx(ctx, func(tx *Tx) error {
		var (
			accountID  string
			sessionGen int64
		)
		if err := tx.tx.QueryRowContext(ctx, `SELECT account_id, account_generation FROM sessions WHERE session_id = ?`, sessionID).Scan(&accountID, &sessionGen); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return fmt.Errorf("journal: lookup session: %w", err)
		}
		acct, err := tx.getAccount(ctx, accountID)
		if err != nil {
			return err
		}
		if expectedGen > 0 && (sessionGen != expectedGen || acct.Generation != expectedGen) {
			return fmt.Errorf("%w: session=%s expected=%d session_gen=%d account_gen=%d", ErrGenerationMismatch, sessionID, expectedGen, sessionGen, acct.Generation)
		}
		if (st == SessionActive || st == SessionResuming) && sessionGen != acct.Generation {
			return fmt.Errorf("%w: session=%s session_gen=%d account_gen=%d", ErrGenerationMismatch, sessionID, sessionGen, acct.Generation)
		}
		var nID any
		if nativeID != "" {
			nID = nativeID
		}
		_, err = tx.tx.ExecContext(ctx, `
UPDATE sessions
SET state = ?, native_id = COALESCE(?, native_id), updated_at = ?
WHERE session_id = ?`, st, nID, tx.now, sessionID)
		return mapSQLiteErr(err)
	})
}

// CreateTurn inserts a turn after enforcing account_generation fencing and
// SQLite uniqueness constraints (one active turn per session and request key).
func (s *Store) CreateTurn(ctx context.Context, rec TurnRecord) (TurnRecord, error) {
	var saved TurnRecord
	err := s.WithTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = tx.CreateTurn(ctx, rec)
		return err
	})
	return saved, err
}

// CreateTurn inserts a turn inside tx.
func (tx *Tx) CreateTurn(ctx context.Context, rec TurnRecord) (TurnRecord, error) {
	if rec.TurnID == "" || rec.SessionID == "" || rec.ServerID == "" || rec.AccountID == "" || rec.Principal == "" || rec.RequestID == "" {
		return TurnRecord{}, fmt.Errorf("%w: turn required fields missing", ErrInvalidInput)
	}
	if rec.State > TurnLost {
		return TurnRecord{}, fmt.Errorf("%w: invalid turn state", ErrInvalidInput)
	}
	var sessionGen int64
	if err := tx.tx.QueryRowContext(ctx, `SELECT account_generation FROM sessions WHERE session_id = ?`, rec.SessionID).Scan(&sessionGen); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return TurnRecord{}, ErrNotFound
		}
		return TurnRecord{}, fmt.Errorf("journal: lookup session for turn: %w", err)
	}
	acct, err := tx.getAccount(ctx, rec.AccountID)
	if err != nil {
		return TurnRecord{}, err
	}
	if rec.AccountGeneration != acct.Generation || rec.AccountGeneration != sessionGen {
		return TurnRecord{}, fmt.Errorf("%w: turn=%s got=%d session=%d account=%d", ErrGenerationMismatch, rec.TurnID, rec.AccountGeneration, sessionGen, acct.Generation)
	}
	rec.ErrorMessage = redactText(rec.ErrorMessage, tx.store.redact)
	if rec.StartedAt == 0 {
		rec.StartedAt = tx.now
	}
	rec.UpdatedAt = tx.now
	var completed any
	if rec.CompletedAt != nil {
		completed = *rec.CompletedAt
	}
	_, err = tx.tx.ExecContext(ctx, `
INSERT INTO turns(
    turn_id, session_id, server_id, account_id, account_generation,
    principal, request_id, request_digest, state, committed_output,
    error_code, error_message, started_at, completed_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.TurnID, rec.SessionID, rec.ServerID, rec.AccountID, rec.AccountGeneration,
		rec.Principal, rec.RequestID, rec.RequestDigest[:], rec.State, boolToInt(rec.CommittedOutput),
		rec.ErrorCode, rec.ErrorMessage, rec.StartedAt, completed, rec.UpdatedAt,
	)
	if err != nil {
		return TurnRecord{}, mapSQLiteErr(err)
	}
	return rec, nil
}

// GetTurn fetches a turn by ID.
func (s *Store) GetTurn(ctx context.Context, turnID string) (TurnRecord, error) {
	if err := s.checkOpen(); err != nil {
		return TurnRecord{}, err
	}
	return scanTurn(s.db.QueryRowContext(ctx, selectTurnSQL+` WHERE turn_id = ?`, turnID))
}

// GetTurnByRequestKey fetches a turn by (principal, session_id, request_id).
func (s *Store) GetTurnByRequestKey(ctx context.Context, principal, sessionID, requestID string) (TurnRecord, error) {
	if err := s.checkOpen(); err != nil {
		return TurnRecord{}, err
	}
	return scanTurn(s.db.QueryRowContext(ctx, selectTurnSQL+` WHERE principal = ? AND session_id = ? AND request_id = ?`, principal, sessionID, requestID))
}

// UpdateTurnState atomically updates turn state with optional generation and
// expectedState fencing. committed_output is monotonic (1 never reverts to 0).
func (tx *Tx) UpdateTurnState(
	ctx context.Context,
	turnID string,
	expectedGen int64,
	expectedState *uint8,
	nextState uint8,
	committed bool,
	errCode, errMsg string,
	completedAt *int64,
) (TurnRecord, error) {
	if nextState > TurnLost {
		return TurnRecord{}, fmt.Errorf("%w: invalid turn state", ErrInvalidInput)
	}
	cur, err := scanTurn(tx.tx.QueryRowContext(ctx, selectTurnSQL+` WHERE turn_id = ?`, turnID))
	if err != nil {
		return TurnRecord{}, err
	}
	acct, err := tx.getAccount(ctx, cur.AccountID)
	if err != nil {
		return TurnRecord{}, err
	}
	if expectedGen > 0 && (cur.AccountGeneration != expectedGen || acct.Generation != expectedGen) {
		return TurnRecord{}, fmt.Errorf("%w: turn=%s expected=%d turn_gen=%d account_gen=%d", ErrGenerationMismatch, turnID, expectedGen, cur.AccountGeneration, acct.Generation)
	}
	if expectedState != nil && cur.State != *expectedState {
		return TurnRecord{}, fmt.Errorf("%w: turn=%s expected_state=%d actual=%d", ErrConflict, turnID, *expectedState, cur.State)
	}
	safeMsg := redactText(errMsg, tx.store.redact)
	var completed any
	if completedAt != nil {
		completed = *completedAt
	} else if isTurnTerminal(nextState) && cur.CompletedAt == nil {
		now := tx.now
		completedAt = &now
		completed = now
	} else if cur.CompletedAt != nil {
		completedAt = cur.CompletedAt
		completed = *cur.CompletedAt
	}
	_, err = tx.tx.ExecContext(ctx, `
UPDATE turns
SET state = ?,
    committed_output = CASE WHEN committed_output = 1 OR ? = 1 THEN 1 ELSE 0 END,
    error_code = ?,
    error_message = ?,
    completed_at = ?,
    updated_at = ?
WHERE turn_id = ?`,
		nextState, boolToInt(committed), errCode, safeMsg, completed, tx.now, turnID,
	)
	if err != nil {
		return TurnRecord{}, mapSQLiteErr(err)
	}
	cur.State = nextState
	cur.CommittedOutput = cur.CommittedOutput || committed
	cur.ErrorCode = errCode
	cur.ErrorMessage = safeMsg
	cur.CompletedAt = completedAt
	cur.UpdatedAt = tx.now
	return cur, nil
}

const selectTurnSQL = `
SELECT turn_id, session_id, server_id, account_id, account_generation,
       principal, request_id, request_digest, state, committed_output,
       error_code, error_message, started_at, completed_at, updated_at
FROM turns`

func scanTurn(row rowScanner) (TurnRecord, error) {
	var (
		rec       TurnRecord
		digest    []byte
		committed int
		completed sql.NullInt64
	)
	err := row.Scan(
		&rec.TurnID, &rec.SessionID, &rec.ServerID, &rec.AccountID, &rec.AccountGeneration,
		&rec.Principal, &rec.RequestID, &digest, &rec.State, &committed,
		&rec.ErrorCode, &rec.ErrorMessage, &rec.StartedAt, &completed, &rec.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return TurnRecord{}, ErrNotFound
	}
	if err != nil {
		return TurnRecord{}, fmt.Errorf("journal: scan turn: %w", err)
	}
	if len(digest) != len(rec.RequestDigest) {
		return TurnRecord{}, ErrInvalidDigest
	}
	copy(rec.RequestDigest[:], digest)
	rec.CommittedOutput = committed != 0
	if completed.Valid {
		v := completed.Int64
		rec.CompletedAt = &v
	}
	return rec, nil
}
