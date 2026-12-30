package journal

import (
	"context"
	"errors"
	"fmt"
)

var errProbeMutateSkipped = errors.New("journal: account probe mutation skipped")

// MutateAccountProbe performs an atomic read-reduce-upsert inside one
// BEGIN IMMEDIATE transaction. It reads the current accounts.generation and
// account_probes row, calls fn(prev, curGen, found), and when persist is true
// enforces next.Generation == curGen (ErrGenerationMismatch otherwise),
// redacts and upserts account_probes, inserts activities with monotonic seq,
// commits, and invokes onCommit strictly after the SQLite commit succeeds.
func (s *Store) MutateAccountProbe(
	ctx context.Context,
	accountID, scope, scopeKey string,
	fn func(prev AccountProbeRecord, curGen int64, found bool) (next AccountProbeRecord, acts []ActivityRecord, persist bool, err error),
	onCommit func(AccountProbeRecord, []ActivityRecord),
) (AccountProbeRecord, []ActivityRecord, bool, error) {
	if fn == nil {
		return AccountProbeRecord{}, nil, false, fmt.Errorf("%w: mutate callback is required", ErrInvalidInput)
	}
	if accountID == "" || scope == "" {
		return AccountProbeRecord{}, nil, false, fmt.Errorf("%w: account_id and scope are required", ErrInvalidInput)
	}

	var (
		nextOut   AccountProbeRecord
		saved     AccountProbeRecord
		committed []ActivityRecord
	)
	err := s.WithTx(ctx, func(tx *Tx) error {
		acct, err := tx.getAccount(ctx, accountID)
		if err != nil {
			return err
		}
		prev, found, err := tx.getAccountProbe(ctx, accountID, scope, scopeKey)
		if err != nil {
			return err
		}
		next, acts, persist, err := fn(prev, acct.Generation, found)
		nextOut = next
		if err != nil {
			return err
		}
		if !persist {
			return errProbeMutateSkipped
		}
		if next.AccountID == "" {
			next.AccountID = accountID
		}
		if next.Scope == "" {
			next.Scope = scope
		}
		if next.AccountID != accountID || next.Scope != scope || next.ScopeKey != scopeKey {
			return fmt.Errorf("%w: mutated probe key (%s,%s,%s) does not match locked key (%s,%s,%s)",
				ErrInvalidInput, next.AccountID, next.Scope, next.ScopeKey, accountID, scope, scopeKey)
		}
		if next.Generation <= 0 || next.Generation != acct.Generation {
			return fmt.Errorf("%w: probe=%s expected=%d actual=%d",
				ErrGenerationMismatch, accountID, next.Generation, acct.Generation)
		}
		saved, err = tx.UpsertAccountProbe(ctx, next)
		if err != nil {
			return err
		}
		committed = make([]ActivityRecord, 0, len(acts))
		for _, act := range acts {
			if act.AccountID == "" {
				act.AccountID = saved.AccountID
			}
			persisted, err := tx.InsertActivity(ctx, act)
			if err != nil {
				return err
			}
			committed = append(committed, persisted)
		}
		return nil
	})
	if errors.Is(err, errProbeMutateSkipped) {
		return nextOut, nil, false, nil
	}
	if err != nil {
		return AccountProbeRecord{}, nil, false, err
	}
	if onCommit != nil {
		onCommit(saved, committed)
	}
	return saved, committed, true, nil
}

func (tx *Tx) getAccountProbe(ctx context.Context, accountID, scope, scopeKey string) (AccountProbeRecord, bool, error) {
	rec, err := scanAccountProbe(tx.tx.QueryRowContext(
		ctx,
		selectAccountProbeSQL+` WHERE account_id = ? AND scope = ? AND scope_key = ?`,
		accountID, scope, scopeKey,
	))
	if errors.Is(err, ErrNotFound) {
		return AccountProbeRecord{}, false, nil
	}
	if err != nil {
		return AccountProbeRecord{}, false, err
	}
	return rec, true, nil
}
