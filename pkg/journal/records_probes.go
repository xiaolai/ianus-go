package journal

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

const selectAccountProbeSQL = `
SELECT account_id, scope, scope_key, generation, source, availability,
       observed_at, fetched_at, ttl_ns, has_snapshot, stale,
       window_status, remaining_bp, cooldown_until, cooldown_kind,
       auth_state, identity_digest, plan_type, org_type, rate_limit_tier,
       jwt_unverified, windows_json, balance_json, last_error, updated_at
FROM account_probes`

// UpsertAccountProbe persists rec into account_probes (enforcing
// rec.Generation == accounts.generation and redacting text/JSON fields)
// together with any activities in one BEGIN IMMEDIATE transaction, then
// invokes onCommit strictly after the SQLite commit succeeds.
func (s *Store) UpsertAccountProbe(
	ctx context.Context,
	rec AccountProbeRecord,
	activities []ActivityRecord,
	onCommit func(AccountProbeRecord, []ActivityRecord),
) (AccountProbeRecord, []ActivityRecord, error) {
	var (
		saved     AccountProbeRecord
		committed []ActivityRecord
	)
	err := s.WithTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = tx.UpsertAccountProbe(ctx, rec)
		if err != nil {
			return err
		}
		committed = make([]ActivityRecord, 0, len(activities))
		for _, act := range activities {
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
	if err != nil {
		return AccountProbeRecord{}, nil, err
	}
	if onCommit != nil {
		onCommit(saved, committed)
	}
	return saved, committed, nil
}

// UpsertAccountProbe persists rec into account_probes inside tx, enforcing
// rec.Generation == accounts.generation and redacting text/JSON fields.
func (tx *Tx) UpsertAccountProbe(ctx context.Context, rec AccountProbeRecord) (AccountProbeRecord, error) {
	if err := validateAccountProbeInput(rec); err != nil {
		return AccountProbeRecord{}, err
	}
	acct, err := tx.getAccount(ctx, rec.AccountID)
	if err != nil {
		return AccountProbeRecord{}, err
	}
	if rec.Generation <= 0 || rec.Generation != acct.Generation {
		return AccountProbeRecord{}, fmt.Errorf(
			"%w: probe=%s expected=%d actual=%d",
			ErrGenerationMismatch, rec.AccountID, rec.Generation, acct.Generation,
		)
	}

	rec = redactAccountProbe(rec, tx.store.redact)
	if rec.FetchedAt == 0 {
		rec.FetchedAt = tx.now
	}
	rec.UpdatedAt = tx.now

	var remainingBP any
	if rec.RemainingBP != nil {
		remainingBP = *rec.RemainingBP
	}
	var cooldownUntil any
	if rec.CooldownUntil != nil {
		cooldownUntil = *rec.CooldownUntil
	}
	var planType any
	if rec.PlanType != nil {
		planType = *rec.PlanType
	}
	var orgType any
	if rec.OrgType != nil {
		orgType = *rec.OrgType
	}
	var rateLimitTier any
	if rec.RateLimitTier != nil {
		rateLimitTier = *rec.RateLimitTier
	}
	var balanceJSON any
	if rec.BalanceJSON != nil {
		balanceJSON = rec.BalanceJSON
	}

	_, err = tx.tx.ExecContext(ctx, `
INSERT INTO account_probes(
    account_id, scope, scope_key, generation, source, availability,
    observed_at, fetched_at, ttl_ns, has_snapshot, stale,
    window_status, remaining_bp, cooldown_until, cooldown_kind,
    auth_state, identity_digest, plan_type, org_type, rate_limit_tier,
    jwt_unverified, windows_json, balance_json, last_error, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(account_id, scope, scope_key) DO UPDATE SET
    generation      = excluded.generation,
    source          = excluded.source,
    availability    = excluded.availability,
    observed_at     = excluded.observed_at,
    fetched_at      = excluded.fetched_at,
    ttl_ns          = excluded.ttl_ns,
    has_snapshot    = excluded.has_snapshot,
    stale           = excluded.stale,
    window_status   = excluded.window_status,
    remaining_bp    = excluded.remaining_bp,
    cooldown_until  = excluded.cooldown_until,
    cooldown_kind   = excluded.cooldown_kind,
    auth_state      = excluded.auth_state,
    identity_digest = excluded.identity_digest,
    plan_type       = excluded.plan_type,
    org_type        = excluded.org_type,
    rate_limit_tier = excluded.rate_limit_tier,
    jwt_unverified  = excluded.jwt_unverified,
    windows_json    = excluded.windows_json,
    balance_json    = excluded.balance_json,
    last_error      = excluded.last_error,
    updated_at      = excluded.updated_at`,
		rec.AccountID, rec.Scope, rec.ScopeKey, rec.Generation, rec.Source, rec.Availability,
		rec.ObservedAt, rec.FetchedAt, rec.TTLNS, boolToInt(rec.HasSnapshot), boolToInt(rec.Stale),
		rec.WindowStatus, remainingBP, cooldownUntil, rec.CooldownKind,
		rec.AuthState, rec.IdentityDigest, planType, orgType, rateLimitTier,
		boolToInt(rec.JWTUnverified), rec.WindowsJSON, balanceJSON, rec.LastError, rec.UpdatedAt,
	)
	if err != nil {
		return AccountProbeRecord{}, mapSQLiteErr(err)
	}
	return rec, nil
}

// GetAccountProbe fetches one account_probes row by primary key.
func (s *Store) GetAccountProbe(ctx context.Context, accountID, scope, scopeKey string) (AccountProbeRecord, bool, error) {
	if err := s.checkOpen(); err != nil {
		return AccountProbeRecord{}, false, err
	}
	rec, err := scanAccountProbe(s.db.QueryRowContext(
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

// ListAccountProbes returns account_probes rows ordered by account_id, scope,
// scope_key. Empty accountID returns all rows. Always returns a non-nil slice.
func (s *Store) ListAccountProbes(ctx context.Context, accountID string) ([]AccountProbeRecord, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	query := selectAccountProbeSQL
	var args []any
	if accountID != "" {
		query += ` WHERE account_id = ?`
		args = append(args, accountID)
	}
	query += ` ORDER BY account_id ASC, scope ASC, scope_key ASC`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("journal: list account_probes: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]AccountProbeRecord, 0)
	for rows.Next() {
		rec, err := scanAccountProbe(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// DeleteAccountProbes deletes all account_probes rows for accountID.
func (s *Store) DeleteAccountProbes(ctx context.Context, accountID string) error {
	return s.WithTx(ctx, func(tx *Tx) error {
		return tx.DeleteAccountProbes(ctx, accountID)
	})
}

// DeleteAccountProbes deletes all account_probes rows for accountID inside tx.
func (tx *Tx) DeleteAccountProbes(ctx context.Context, accountID string) error {
	if accountID == "" {
		return fmt.Errorf("%w: account_id is required", ErrInvalidInput)
	}
	if _, err := tx.tx.ExecContext(ctx, `DELETE FROM account_probes WHERE account_id = ?`, accountID); err != nil {
		return fmt.Errorf("journal: delete account_probes: %w", err)
	}
	return nil
}

func validateAccountProbeInput(rec AccountProbeRecord) error {
	if rec.AccountID == "" {
		return fmt.Errorf("%w: account_id is required", ErrInvalidInput)
	}
	switch rec.Scope {
	case ProbeScopeAccount, ProbeScopeModel, ProbeScopeWorkspace:
	default:
		return fmt.Errorf("%w: invalid probe scope %q", ErrInvalidInput, rec.Scope)
	}
	switch rec.Source {
	case ProbeSourceWarmRPC, ProbeSourceCLIJSON, ProbeSourcePassiveSignal, ProbeSourcePluginHTTP:
	default:
		return fmt.Errorf("%w: invalid probe source %q", ErrInvalidInput, rec.Source)
	}
	switch rec.Availability {
	case ProbeAvailObserved, ProbeAvailUnconfigured, ProbeAvailUnavailable, ProbeAvailUnsupported, ProbeAvailError:
	default:
		return fmt.Errorf("%w: invalid probe availability %q", ErrInvalidInput, rec.Availability)
	}
	if rec.ObservedAt < 0 || rec.TTLNS < 0 {
		return fmt.Errorf("%w: observed_at and ttl_ns must be non-negative", ErrInvalidInput)
	}
	if rec.WindowStatus > WindowExhausted || rec.CooldownKind > CooldownTimeout || rec.AuthState > AuthLoggedOut {
		return fmt.Errorf("%w: invalid window_status, cooldown_kind, or auth_state", ErrInvalidInput)
	}
	if rec.RemainingBP != nil && (*rec.RemainingBP < 0 || *rec.RemainingBP > 10000) {
		return fmt.Errorf("%w: remaining_bp out of [0, 10000]", ErrInvalidInput)
	}
	if (rec.WindowStatus == WindowUnknown) != (rec.RemainingBP == nil) {
		return fmt.Errorf("%w: window_status=0 requires nil remaining_bp", ErrInvalidInput)
	}
	if rec.WindowStatus == WindowExhausted && (rec.RemainingBP == nil || *rec.RemainingBP != 0) {
		return fmt.Errorf("%w: window_status=3 requires remaining_bp=0", ErrInvalidInput)
	}
	if (rec.CooldownKind == CooldownNone) != (rec.CooldownUntil == nil) {
		return fmt.Errorf("%w: cooldown_kind=0 requires nil cooldown_until", ErrInvalidInput)
	}
	if rec.CooldownUntil != nil && *rec.CooldownUntil <= 0 {
		return fmt.Errorf("%w: cooldown_until must be > 0", ErrInvalidInput)
	}
	return nil
}

func redactAccountProbe(rec AccountProbeRecord, custom RedactFunc) AccountProbeRecord {
	rec.IdentityDigest = redactText(rec.IdentityDigest, custom)
	rec.PlanType = redactOptString(rec.PlanType, custom)
	rec.OrgType = redactOptString(rec.OrgType, custom)
	rec.RateLimitTier = redactOptString(rec.RateLimitTier, custom)
	rec.LastError = redactText(rec.LastError, custom)

	if len(bytes.TrimSpace(rec.WindowsJSON)) == 0 {
		rec.WindowsJSON = []byte("[]")
	} else {
		rec.WindowsJSON = []byte(redactJSON(json.RawMessage(rec.WindowsJSON), custom))
	}
	if rec.BalanceJSON != nil {
		if len(bytes.TrimSpace(rec.BalanceJSON)) == 0 {
			rec.BalanceJSON = []byte("null")
		} else {
			rec.BalanceJSON = []byte(redactJSON(json.RawMessage(rec.BalanceJSON), custom))
		}
	}
	return rec
}

func redactOptString(p *string, custom RedactFunc) *string {
	if p == nil {
		return nil
	}
	v := redactText(*p, custom)
	return &v
}

func scanAccountProbe(row rowScanner) (AccountProbeRecord, error) {
	var (
		rec                              AccountProbeRecord
		hasSnap, stale, jwtUnverified    int
		remainingBP, cooldownUntil       sql.NullInt64
		planType, orgType, rateLimitTier sql.NullString
		windowsJSON, balanceJSON         []byte
	)
	err := row.Scan(
		&rec.AccountID, &rec.Scope, &rec.ScopeKey, &rec.Generation, &rec.Source, &rec.Availability,
		&rec.ObservedAt, &rec.FetchedAt, &rec.TTLNS, &hasSnap, &stale,
		&rec.WindowStatus, &remainingBP, &cooldownUntil, &rec.CooldownKind,
		&rec.AuthState, &rec.IdentityDigest, &planType, &orgType, &rateLimitTier,
		&jwtUnverified, &windowsJSON, &balanceJSON, &rec.LastError, &rec.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return AccountProbeRecord{}, ErrNotFound
	}
	if err != nil {
		return AccountProbeRecord{}, fmt.Errorf("journal: scan account_probe: %w", err)
	}
	rec.HasSnapshot = hasSnap != 0
	rec.Stale = stale != 0
	rec.JWTUnverified = jwtUnverified != 0
	if remainingBP.Valid {
		v := remainingBP.Int64
		rec.RemainingBP = &v
	}
	if cooldownUntil.Valid {
		v := cooldownUntil.Int64
		rec.CooldownUntil = &v
	}
	if planType.Valid {
		v := planType.String
		rec.PlanType = &v
	}
	if orgType.Valid {
		v := orgType.String
		rec.OrgType = &v
	}
	if rateLimitTier.Valid {
		v := rateLimitTier.String
		rec.RateLimitTier = &v
	}
	if len(windowsJSON) > 0 {
		rec.WindowsJSON = append([]byte(nil), windowsJSON...)
	} else {
		rec.WindowsJSON = []byte("[]")
	}
	if balanceJSON != nil {
		rec.BalanceJSON = append([]byte(nil), balanceJSON...)
	}
	return rec, nil
}
