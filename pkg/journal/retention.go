package journal

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"time"
)

// PruneOptions configures Store.PruneActivities.
type PruneOptions struct {
	BeforeSeq   uint64
	OlderThan   time.Duration
	KeepMinRows int
	DryRun      bool
}

// PruneResult summarizes the outcome (or dry-run projection) of PruneActivities.
type PruneResult struct {
	ActivitiesDeleted int64
	ProtectedRows     int64
	FirstRemainingSeq uint64
}

// PruneActivities deletes terminal, out-of-retention activity rows matching
// opts while strictly preserving any row referenced by a non-terminal server,
// session, turn, or live lease, as well as the newest KeepMinRows rows.
func (s *Store) PruneActivities(ctx context.Context, opts PruneOptions) (PruneResult, error) {
	if opts.OlderThan < 0 {
		return PruneResult{}, fmt.Errorf("%w: older_than must be non-negative", ErrInvalidInput)
	}
	if opts.KeepMinRows < 0 {
		return PruneResult{}, fmt.Errorf("%w: keep_min_rows must be non-negative", ErrInvalidInput)
	}

	var res PruneResult
	fn := func(tx *Tx) error {
		candSQL, candArgs := buildPruneCandidateClause(opts, tx.now)
		protSQL, protArgs := buildPruneProtectedClause(opts.KeepMinRows)

		deletableWhere := candSQL + " AND NOT (" + protSQL + ")"
		deletableArgs := append(append([]any{}, candArgs...), protArgs...)

		protectedWhere := candSQL + " AND (" + protSQL + ")"
		protectedArgs := append(append([]any{}, candArgs...), protArgs...)

		//nolint:gosec // Clauses use constant SQL predicates with ? placeholders only.
		if err := tx.tx.QueryRowContext(
			ctx,
			`SELECT COUNT(*) FROM activities a WHERE `+deletableWhere,
			deletableArgs...,
		).Scan(&res.ActivitiesDeleted); err != nil {
			return fmt.Errorf("journal: count deletable activities: %w", err)
		}

		//nolint:gosec // Clauses use constant SQL predicates with ? placeholders only.
		if err := tx.tx.QueryRowContext(
			ctx,
			`SELECT COUNT(*) FROM activities a WHERE `+protectedWhere,
			protectedArgs...,
		).Scan(&res.ProtectedRows); err != nil {
			return fmt.Errorf("journal: count protected activities: %w", err)
		}

		if !opts.DryRun && res.ActivitiesDeleted > 0 {
			//nolint:gosec // Clauses use constant SQL predicates with ? placeholders only.
			delRes, err := tx.tx.ExecContext(
				ctx,
				`DELETE FROM activities WHERE seq IN (SELECT a.seq FROM activities a WHERE `+deletableWhere+`)`,
				deletableArgs...,
			)
			if err != nil {
				return fmt.Errorf("journal: delete pruned activities: %w", err)
			}
			if affected, err := delRes.RowsAffected(); err == nil {
				res.ActivitiesDeleted = affected
			}
		}

		var minSeq int64
		if opts.DryRun {
			//nolint:gosec // Clauses use constant SQL predicates with ? placeholders only.
			if err := tx.tx.QueryRowContext(
				ctx,
				`SELECT COALESCE(MIN(a.seq), 0) FROM activities a WHERE NOT (`+deletableWhere+`)`,
				deletableArgs...,
			).Scan(&minSeq); err != nil {
				return fmt.Errorf("journal: project first remaining seq: %w", err)
			}
		} else {
			if err := tx.tx.QueryRowContext(
				ctx,
				`SELECT COALESCE(MIN(seq), 0) FROM activities`,
			).Scan(&minSeq); err != nil {
				return fmt.Errorf("journal: query first remaining seq: %w", err)
			}
		}
		if minSeq > 0 {
			res.FirstRemainingSeq = uint64(minSeq)
		}
		return nil
	}
	var err error
	if opts.DryRun {
		err = s.withDryRunReadTx(ctx, fn)
	} else {
		err = s.WithTx(ctx, fn)
	}
	if err != nil {
		return PruneResult{}, err
	}
	return res, nil
}

func (s *Store) withDryRunReadTx(ctx context.Context, fn func(tx *Tx) error) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	sqlTx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("journal: begin read-only tx: %w", err)
	}
	defer func() {
		_ = sqlTx.Rollback()
	}()
	return fn(&Tx{
		tx:    sqlTx,
		store: s,
		now:   s.nowNanos(),
	})
}

func buildPruneCandidateClause(opts PruneOptions, nowNanos int64) (string, []any) {
	conds := []string{"1=1"}
	var args []any
	if opts.BeforeSeq > 0 && opts.BeforeSeq <= math.MaxInt64 {
		conds = append(conds, "a.seq < ?")
		args = append(args, int64(opts.BeforeSeq))
	}
	if opts.OlderThan > 0 {
		cutoff := nowNanos - opts.OlderThan.Nanoseconds()
		conds = append(conds, "a.ts <= ?")
		args = append(args, cutoff)
	}
	return strings.Join(conds, " AND "), args
}

func buildPruneProtectedClause(keepMinRows int) (string, []any) {
	clauses := []string{
		`a.server_id != '' AND EXISTS (SELECT 1 FROM servers s WHERE s.server_id = a.server_id AND s.state != ?)`,
		`a.session_id != '' AND EXISTS (SELECT 1 FROM sessions sess WHERE sess.session_id = a.session_id AND sess.state != ?)`,
		`a.turn_id != '' AND EXISTS (SELECT 1 FROM turns t WHERE t.turn_id = a.turn_id AND t.state IN (?, ?, ?))`,
		`a.session_id != '' AND EXISTS (SELECT 1 FROM turns t WHERE t.session_id = a.session_id AND t.state IN (?, ?, ?))`,
		`EXISTS (SELECT 1 FROM leases l WHERE l.status = ? AND ((a.server_id != '' AND l.server_id = a.server_id) OR (a.turn_id != '' AND l.turn_id = a.turn_id)))`,
		`a.server_id != '' AND a.session_id = '' AND a.turn_id = '' AND (EXISTS (SELECT 1 FROM sessions sess WHERE sess.server_id = a.server_id AND sess.state != ?) OR EXISTS (SELECT 1 FROM turns t WHERE t.server_id = a.server_id AND t.state IN (?, ?, ?)))`,
	}
	args := []any{
		ServerStopped,
		SessionClosed,
		TurnRunning, TurnAwaitingApproval, TurnInterrupting,
		TurnRunning, TurnAwaitingApproval, TurnInterrupting,
		LeaseStatusActive,
		SessionClosed,
		TurnRunning, TurnAwaitingApproval, TurnInterrupting,
	}
	if keepMinRows > 0 {
		clauses = append(clauses, `a.seq IN (SELECT seq FROM activities ORDER BY seq DESC LIMIT ?)`)
		args = append(args, keepMinRows)
	}
	return strings.Join(clauses, " OR "), args
}

// Compact checkpoints and truncates the WAL and runs SQLite VACUUM under
// Store's single-writer lock outside an open transaction.
func (s *Store) Compact(ctx context.Context) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if err := s.checkOpen(); err != nil {
		return err
	}
	if s.readOnly {
		return fmt.Errorf("%w: store is read-only", ErrInvalidInput)
	}

	var busy, logFrames, checkpointed int
	if err := s.db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logFrames, &checkpointed); err != nil {
		return fmt.Errorf("journal: compact wal_checkpoint: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, `VACUUM`); err != nil {
		return fmt.Errorf("journal: compact vacuum: %w", err)
	}
	if err := s.db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logFrames, &checkpointed); err != nil {
		return fmt.Errorf("journal: compact post-vacuum wal_checkpoint: %w", err)
	}
	if !s.isMemory {
		tightenDBFileModes(s.path)
	}
	return nil
}
