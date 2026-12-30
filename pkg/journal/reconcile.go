package journal

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
)

type activeLeaseRow struct {
	leaseID, serverID, turnID string
	pid                       int
	startTime                 uint64
}

type activeServerRow struct {
	serverID, provider, dialect, accountID string
	pid                                    int
	startTime                              uint64
}

type detachedSessionRow struct {
	sessionID, serverID, accountID, provider, dialect string
}

// ReconcileCrash checks active leases and non-stopped servers on startup using
// alive(pid, osStartTime). Dead leases are sealed as 'lost', dead servers are
// marked ServerStopped, active/resuming sessions on dead servers are detached,
// and active turns on dead leases/servers are sealed as TurnLost (never
// replayed). All state changes and L0 audit activities commit atomically
// before onCommit runs.
func (s *Store) ReconcileCrash(
	ctx context.Context,
	alive func(pid int, startTime uint64) bool,
	onCommit func([]ActivityRecord),
) (ReconcileReport, error) {
	var report ReconcileReport
	_, err := s.CommitAndPublish(ctx, func(tx *Tx) ([]ActivityRecord, error) {
		var events []ActivityRecord
		deadServers := map[string]struct{}{}
		deadTurns := map[string]struct{}{}

		leases, err := listActiveLeasesTx(ctx, tx.tx)
		if err != nil {
			return nil, err
		}
		for _, l := range leases {
			report.CheckedLeases++
			if alive != nil && alive(l.pid, l.startTime) {
				continue
			}
			if _, err := tx.tx.ExecContext(ctx, `UPDATE leases SET status = 'lost', released_at = ? WHERE lease_id = ?`, tx.now, l.leaseID); err != nil {
				return nil, fmt.Errorf("journal: mark lease lost: %w", err)
			}
			report.LostLeases++
			report.StaleLocksReleased++
			deadServers[l.serverID] = struct{}{}
			if l.turnID != "" {
				deadTurns[l.turnID] = struct{}{}
			}
		}

		servers, err := listNonStoppedServersTx(ctx, tx.tx)
		if err != nil {
			return nil, err
		}
		for _, si := range servers {
			_, markedDead := deadServers[si.serverID]
			if !markedDead && (si.pid <= 0 || alive == nil || !alive(si.pid, si.startTime)) {
				markedDead = true
				deadServers[si.serverID] = struct{}{}
			}
			if !markedDead {
				continue
			}
			if _, err := tx.tx.ExecContext(ctx, `
UPDATE servers
SET state = ?, last_error = 'process lost before startup reconciliation', updated_at = ?
WHERE server_id = ?`, ServerStopped, tx.now, si.serverID); err != nil {
				return nil, fmt.Errorf("journal: mark server stopped: %w", err)
			}
			report.DetachedServers++
			payload, _ := json.Marshal(map[string]any{"state": ServerStopped, "reason": "crash_reconcile"})
			events = append(events, ActivityRecord{
				ServerID:  si.serverID,
				AccountID: si.accountID,
				Provider:  si.provider,
				Dialect:   si.dialect,
				Level:     LevelL0,
				Kind:      "server.state",
				Payload:   payload,
			})
		}

		serverIDs := sortedKeys(deadServers)
		for _, serverID := range serverIDs {
			detached, err := detachSessionsForServerTx(ctx, tx.tx, serverID, tx.now)
			if err != nil {
				return nil, err
			}
			for _, ds := range detached {
				report.DetachedSessions++
				payload, _ := json.Marshal(map[string]any{"state": SessionDetached, "reason": "crash_reconcile"})
				events = append(events, ActivityRecord{
					ServerID:  ds.serverID,
					SessionID: ds.sessionID,
					AccountID: ds.accountID,
					Provider:  ds.provider,
					Dialect:   ds.dialect,
					Level:     LevelL0,
					Kind:      "session.state",
					Payload:   payload,
				})
			}

			turnIDs, err := listActiveTurnsForServerTx(ctx, tx.tx, serverID)
			if err != nil {
				return nil, err
			}
			for _, tid := range turnIDs {
				deadTurns[tid] = struct{}{}
			}
		}

		for _, turnID := range sortedKeys(deadTurns) {
			var (
				sessionID, serverID, accountID string
				state                          uint8
			)
			err := tx.tx.QueryRowContext(ctx, `SELECT session_id, server_id, account_id, state FROM turns WHERE turn_id = ?`, turnID).
				Scan(&sessionID, &serverID, &accountID, &state)
			if err != nil {
				return nil, fmt.Errorf("journal: lookup dead turn %s: %w", turnID, err)
			}
			if !isTurnActive(state) {
				continue
			}
			if _, err := tx.tx.ExecContext(ctx, `
UPDATE turns
SET state = ?, error_code = 'server_lost', error_message = 'server process lost before restart',
    completed_at = ?, updated_at = ?
WHERE turn_id = ?`, TurnLost, tx.now, tx.now, turnID); err != nil {
				return nil, fmt.Errorf("journal: seal turn lost: %w", err)
			}
			report.LostTurns++
			payload, _ := json.Marshal(map[string]any{"state": TurnLost, "replay_allowed": false, "reason": "crash_reconcile"})
			events = append(events, ActivityRecord{
				ServerID:  serverID,
				SessionID: sessionID,
				TurnID:    turnID,
				AccountID: accountID,
				Level:     LevelL0,
				Kind:      "turn.lost",
				Payload:   payload,
			})
		}

		return events, nil
	}, onCommit)
	return report, err
}

func listActiveLeasesTx(ctx context.Context, tx *sql.Tx) ([]activeLeaseRow, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT lease_id, server_id, turn_id, pid, os_start_time
FROM leases WHERE status = 'active'
ORDER BY lease_id ASC`)
	if err != nil {
		return nil, fmt.Errorf("journal: query active leases: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []activeLeaseRow
	for rows.Next() {
		var (
			l      activeLeaseRow
			turnID sql.NullString
		)
		if err := rows.Scan(&l.leaseID, &l.serverID, &turnID, &l.pid, &l.startTime); err != nil {
			return nil, fmt.Errorf("journal: scan active lease: %w", err)
		}
		l.turnID = turnID.String
		out = append(out, l)
	}
	return out, rows.Err()
}

func listNonStoppedServersTx(ctx context.Context, tx *sql.Tx) ([]activeServerRow, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT server_id, provider, dialect, account_id, pid, os_start_time
FROM servers WHERE state != ?
ORDER BY server_id ASC`, ServerStopped)
	if err != nil {
		return nil, fmt.Errorf("journal: query non-stopped servers: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []activeServerRow
	for rows.Next() {
		var si activeServerRow
		if err := rows.Scan(&si.serverID, &si.provider, &si.dialect, &si.accountID, &si.pid, &si.startTime); err != nil {
			return nil, fmt.Errorf("journal: scan server: %w", err)
		}
		out = append(out, si)
	}
	return out, rows.Err()
}

func detachSessionsForServerTx(ctx context.Context, tx *sql.Tx, serverID string, now int64) ([]detachedSessionRow, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT session_id, server_id, account_id, provider, dialect
FROM sessions WHERE server_id = ? AND state IN (?, ?)
ORDER BY session_id ASC`, serverID, SessionActive, SessionResuming)
	if err != nil {
		return nil, fmt.Errorf("journal: query sessions for dead server: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []detachedSessionRow
	for rows.Next() {
		var ds detachedSessionRow
		if err := rows.Scan(&ds.sessionID, &ds.serverID, &ds.accountID, &ds.provider, &ds.dialect); err != nil {
			return nil, fmt.Errorf("journal: scan session for dead server: %w", err)
		}
		out = append(out, ds)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, nil
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE sessions SET state = ?, updated_at = ?
WHERE server_id = ? AND state IN (?, ?)`,
		SessionDetached, now, serverID, SessionActive, SessionResuming,
	); err != nil {
		return nil, fmt.Errorf("journal: detach sessions: %w", err)
	}
	return out, nil
}

func listActiveTurnsForServerTx(ctx context.Context, tx *sql.Tx, serverID string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT turn_id FROM turns WHERE server_id = ? AND state IN (0, 1, 2)
ORDER BY turn_id ASC`, serverID)
	if err != nil {
		return nil, fmt.Errorf("journal: query active turns for dead server: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []string
	for rows.Next() {
		var tid string
		if err := rows.Scan(&tid); err != nil {
			return nil, err
		}
		out = append(out, tid)
	}
	return out, rows.Err()
}

func sortedKeys(m map[string]struct{}) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
