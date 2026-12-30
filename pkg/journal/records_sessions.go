package journal

import (
	"context"
	"fmt"
)

// CountActiveSessionsForServer returns the number of non-closed sessions
// currently bound to serverID.
func (s *Store) CountActiveSessionsForServer(ctx context.Context, serverID string) (int, error) {
	if err := s.checkOpen(); err != nil {
		return 0, err
	}
	if serverID == "" {
		return 0, fmt.Errorf("%w: server_id required", ErrInvalidInput)
	}
	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions WHERE server_id = ? AND state != ?`, serverID, SessionClosed).Scan(&count); err != nil {
		return 0, fmt.Errorf("journal: count active sessions: %w", err)
	}
	return count, nil
}

// CountActiveSessionsForServer returns the number of non-closed sessions
// currently bound to serverID inside tx.
func (tx *Tx) CountActiveSessionsForServer(ctx context.Context, serverID string) (int, error) {
	if serverID == "" {
		return 0, fmt.Errorf("%w: server_id required", ErrInvalidInput)
	}
	var count int
	if err := tx.tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions WHERE server_id = ? AND state != ?`, serverID, SessionClosed).Scan(&count); err != nil {
		return 0, fmt.Errorf("journal: count active sessions: %w", err)
	}
	return count, nil
}
