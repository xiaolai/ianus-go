package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/dialect/codexapp"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const (
	defaultQuota429Cooldown = 5 * time.Minute
	defaultTimeoutCooldown  = 5 * time.Minute
	persistTimeoutGrace     = 5 * time.Second
)

var probeEmailRe = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)

type probeCtxKey struct{}

type probeCtxMeta struct {
	includeModels bool
	generation    int64
}

// ProbeOptions configures active quota/account probes on Runtime.
type ProbeOptions struct {
	Timeout        time.Duration
	TTL            time.Duration
	LowThresholdBP int64
	NoPersist      bool
	IncludeModels  bool
}

// RegisterQuotaPlugin registers (or clears when nil) an opt-in Tier 4 quota
// plugin for provider.
func (rt *Runtime) RegisterQuotaPlugin(provider account.Provider, p quota.Plugin) {
	rt.prober.RegisterPlugin(provider, p)
}

// ProbeAccount runs one read-only active probe (Tier 1 warm RPC -> Tier 2 CLI
// JSON -> opt-in Tier 4 plugin, zero PTY scraping) for accountID, applies the
// formally verified reducer, and unless opts.NoPersist commits account_probes
// plus redacted activities atomically before broadcasting on the Activity Bus.
func (rt *Runtime) ProbeAccount(ctx context.Context, accountID string, opts ProbeOptions) (quota.Observation, error) {
	rt.mu.Lock()
	closed := rt.closed
	rt.mu.Unlock()
	if closed {
		return quota.Observation{}, ErrRuntimeClosed
	}
	if rt.cfg.ReadOnly && !opts.NoPersist {
		return quota.Observation{}, fmt.Errorf("runtime: cannot persist probe on read-only store: %w", journal.ErrInvalidInput)
	}

	acctRec, err := rt.store.GetAccount(ctx, accountID)
	if err != nil {
		return quota.Observation{}, err
	}
	acct := accountFromJournal(acctRec)
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = quota.DefaultTTL
	}
	lowBP := opts.LowThresholdBP
	if lowBP == 0 {
		lowBP = quota.DefaultLowThresholdBP
	}
	now := rt.now()
	_, hasPlugin := rt.prober.Plugin(acct.Provider)

	req := quota.ProbeRequest{
		Account:       acct,
		Now:           now,
		TTL:           ttl,
		Timeout:       opts.Timeout,
		LowBP:         lowBP,
		IncludeModels: opts.IncludeModels,
		UsePlugin:     hasPlugin,
	}
	rt.accountEnvMu.RLock()
	rp, rpErr := rt.accounts.ResolveReadOnly(ctx, acct)
	rt.accountEnvMu.RUnlock()
	if rpErr != nil {
		return quota.Observation{}, fmt.Errorf("runtime: resolve profile for probe: %w", rpErr)
	}
	req.Profile = &rp
	if acct.Mode == state.IsolationNative {
		req.Env = account.ScrubNativeEnv(os.Environ())
		if rt.cfg.AgyLockPath != "" && acct.Provider == account.ProviderAgy {
			req.LockPath = rt.cfg.AgyLockPath
		}
	} else {
		req.Env = append([]string(nil), rp.Env...)
	}

	probeCtx := context.WithValue(ctx, probeCtxKey{}, probeCtxMeta{
		includeModels: opts.IncludeModels,
		generation:    acct.Generation,
	})
	obs := rt.prober.Probe(probeCtx, req)
	if hasPlugin && acct.Provider != account.ProviderClaude && obs.Availability != quota.AvailabilityObserved {
		if pl, ok := rt.prober.Plugin(acct.Provider); ok {
			pCtx, cancel := context.WithTimeout(probeCtx, effectiveProbeTimeout(opts.Timeout, acct.Provider))
			plObs, plErr := invokeRegisteredPlugin(pCtx, pl, req)
			cancel()
			if plErr == nil && plObs.Availability == quota.AvailabilityObserved {
				obs = plObs
			} else if obs.Error == "" && plObs.Error != "" {
				obs.Error = plObs.Error
			} else if obs.Error == "" && plErr != nil {
				obs.Error = plErr.Error()
			}
			if errors.Is(plErr, context.DeadlineExceeded) && obs.Cooldown == nil {
				obs.Cooldown = &quota.CooldownInfo{
					Kind:   quota.CooldownTimeout,
					Reason: "probe deadline exceeded",
				}
			}
		}
	} else if !hasPlugin {
		if dsPl, ok := rt.deepSeekPluginForAccount(acct, rp.Env); ok {
			pCtx, cancel := context.WithTimeout(probeCtx, effectiveProbeTimeout(opts.Timeout, acct.Provider))
			plObs, plErr := invokeRegisteredPlugin(pCtx, dsPl, req)
			cancel()
			obs = mergeDeepSeekObservation(obs, plObs, plErr, rt.sanitizeProbeText)
		}
	}

	obs.Mode = acct.Mode
	obs.TTL = ttl
	obs.TTLSeconds = int64(ttl / time.Second)
	obs = rt.sanitizeObservation(obs)

	persistCtx := ctx
	var cancelPersist context.CancelFunc
	if persistCtx.Err() != nil {
		persistCtx, cancelPersist = context.WithTimeout(context.WithoutCancel(ctx), persistTimeoutGrace)
		defer cancelPersist()
	}

	probeStartNS := nonNegUint64(now.UTC().UnixNano())
	if opts.NoPersist {
		var (
			existing    journal.AccountProbeRecord
			hasExisting bool
		)
		if rt.store.UserVersion() >= 2 {
			existing, hasExisting, err = rt.store.GetAccountProbe(persistCtx, acct.AccountID, string(quota.ScopeAccount), "")
			if err != nil {
				return quota.Observation{}, err
			}
		}
		_, mergedObs, _ := rt.reduceActiveProbe(acct, obs, existing, hasExisting, ttl, lowBP, probeStartNS)
		return mergedObs, nil
	}

	var mergedObs quota.Observation
	rt.publishMu.Lock()
	_, _, _, mutateErr := rt.store.MutateAccountProbe(
		persistCtx,
		acct.AccountID,
		string(quota.ScopeAccount),
		"",
		func(prev journal.AccountProbeRecord, curGen int64, found bool) (journal.AccountProbeRecord, []journal.ActivityRecord, bool, error) {
			if curGen != acct.Generation {
				return prev, nil, false, journal.ErrGenerationMismatch
			}
			rec, merged, persist := rt.reduceActiveProbe(acct, obs, prev, found, ttl, lowBP, probeStartNS)
			mergedObs = merged
			if !persist {
				return prev, nil, false, nil
			}
			return rec, rt.buildProbeActivities(acct, merged), true, nil
		},
		func(_ journal.AccountProbeRecord, committed []journal.ActivityRecord) {
			rt.publishCommitted(committed)
		},
	)
	rt.publishMu.Unlock()
	if errors.Is(mutateErr, journal.ErrGenerationMismatch) {
		// Account was logged out or quarantined while probing; drop silently.
		obs.Stale = true
		return obs, nil
	}
	if mutateErr != nil {
		return quota.Observation{}, mutateErr
	}
	return mergedObs, nil
}

func (rt *Runtime) reduceActiveProbe(
	acct account.Account,
	obs quota.Observation,
	existing journal.AccountProbeRecord,
	hasExisting bool,
	ttl time.Duration,
	lowBP int64,
	probeStartNS uint64,
) (journal.AccountProbeRecord, quota.Observation, bool) {
	isTimeout := obs.Cooldown != nil && obs.Cooldown.Kind == quota.CooldownTimeout
	curState := probeStateFromRecord(existing, hasExisting, acct.Generation)
	reqGen := positiveGen(acct.Generation)
	fetchedNS := nonNegUint64(obs.FetchedAt.UTC().UnixNano())
	obsNS := fetchedNS
	if obs.ObservedAt != nil && !obs.ObservedAt.IsZero() {
		obsNS = nonNegUint64(obs.ObservedAt.UTC().UnixNano())
	}

	obsOK := obs.Availability == quota.AvailabilityObserved
	remBP, hasVal := quota.SelectSummaryWindow(obs.Windows, obs.FetchedAt)

	var dec model.Decision
	if isTimeout {
		untilNS := cooldownUntilNS(obs.FetchedAt, nil, defaultTimeoutCooldown)
		if obs.Cooldown != nil && obs.Cooldown.Until != nil && obs.Cooldown.Until.After(obs.FetchedAt) {
			untilNS = max(untilNS, uint64(obs.Cooldown.Until.UTC().UnixNano()))
		}
		tDec := model.ApplyTimeoutCooldown(curState, reqGen, untilNS)
		if tDec.Applied {
			curState = tDec.State
		}
		dec = model.ApplyActiveProbe(curState, reqGen, obsNS, false, false, model.UnknownBP, lowBP)
		if !dec.Applied {
			// Older timeout finished after a newer successful probe: keep the
			// fresher record metadata (availability, fetched_at, ttl, error,
			// windows, observed_at, stale) and persist only the monotonic cooldown.
			if !tDec.Applied || !hasExisting || existing.Generation != acct.Generation {
				if hasExisting && existing.Generation == acct.Generation {
					return existing, rt.observationFromRecord(existing, acct.Provider, acct.Mode, curState.Stale), false
				}
				return journal.AccountProbeRecord{}, obs, false
			}
			rec := existing
			rec.CooldownKind = uint8(tDec.State.CooldownKind)
			if tDec.State.CooldownUntil > 0 {
				v := int64(tDec.State.CooldownUntil) //nolint:gosec // monotonic unix ns
				rec.CooldownUntil = &v
			} else {
				rec.CooldownUntil = nil
			}
			rec.UpdatedAt = obs.FetchedAt.UTC().UnixNano()
			return rec, rt.observationFromRecord(rec, acct.Provider, acct.Mode, tDec.State.Stale), true
		}
	} else {
		dec = model.ApplyActiveProbe(curState, reqGen, obsNS, obsOK, hasVal, remBP, lowBP)
	}

	if !dec.Applied {
		if hasExisting && existing.Generation == acct.Generation {
			return existing, rt.observationFromRecord(existing, acct.Provider, acct.Mode, curState.Stale), false
		}
		return journal.AccountProbeRecord{}, obs, false
	}

	preserveNewerQuota429Cooldown(existing, hasExisting, acct.Generation, obsNS, probeStartNS, &dec.State)
	rec, mergedObs := rt.buildProbeRecordAndObs(acct, obs, existing, hasExisting, dec.State, obsOK, ttl)
	return rec, mergedObs, true
}

// ProbeAll lists all persisted accounts and probes them concurrently using
// independent per-provider timeout budgets so a slow provider never stalls siblings.
func (rt *Runtime) ProbeAll(ctx context.Context, opts ProbeOptions) ([]quota.Observation, error) {
	accts, err := rt.ListAccounts(ctx, "")
	if err != nil {
		return nil, err
	}
	out := make([]quota.Observation, len(accts))
	errs := make([]error, len(accts))
	type result struct{}
	done := make(chan result, len(accts))
	for i := range accts {
		idx := i
		acctID := accts[i].AccountID
		go func() {
			obs, pErr := rt.ProbeAccount(ctx, acctID, opts)
			out[idx] = obs
			errs[idx] = pErr
			done <- result{}
		}()
	}
	for range accts {
		<-done
	}
	return out, errors.Join(errs...)
}

// GetQuotaSnapshot reads persisted account_probes rows for accountID and
// evaluates freshness against rt.cfg.Clock without mutating SQLite.
func (rt *Runtime) GetQuotaSnapshot(ctx context.Context, accountID string) ([]quota.Observation, error) {
	acctRec, err := rt.store.GetAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if rt.store.UserVersion() < 2 {
		return []quota.Observation{}, nil
	}
	rows, err := rt.store.ListAccountProbes(ctx, accountID)
	if err != nil {
		return nil, err
	}
	nowNS := nonNegUint64(rt.now().UTC().UnixNano())
	provider := account.Provider(acctRec.Provider)
	mode := state.IsolationMode(acctRec.IsolationMode)

	out := make([]quota.Observation, 0, len(rows))
	for _, rec := range rows {
		qs := probeStateFromRecord(rec, true, rec.Generation)
		fDec := model.EvaluateFreshness(qs, nowNS, nonNegUint64(rec.TTLNS))
		stale := qs.Stale
		if fDec.Applied {
			stale = fDec.State.Stale
		}
		out = append(out, rt.observationFromRecord(rec, provider, mode, stale))
	}
	return out, nil
}

func (rt *Runtime) warmCodexProbe(ctx context.Context, accountID string) (quota.CodexWarmPayload, bool, error) {
	meta, _ := ctx.Value(probeCtxKey{}).(probeCtxMeta)
	rt.mu.Lock()
	var cli *codexapp.Client
	for _, att := range rt.servers {
		if att.profile.Account.AccountID != accountID || att.profile.Account.Provider != account.ProviderCodex {
			continue
		}
		if meta.generation > 0 && att.profile.Account.Generation != meta.generation {
			continue
		}
		if st := att.srv.State(); st != state.ServerReady && st != state.ServerDegraded {
			continue
		}
		if c, ok := att.client.(*codexapp.Client); ok {
			cli = c
			break
		}
	}
	rt.mu.Unlock()
	if cli == nil {
		return quota.CodexWarmPayload{}, false, nil
	}
	res, err := cli.Probe(ctx, meta.includeModels)
	if err != nil {
		return quota.CodexWarmPayload{}, true, err
	}
	return quota.CodexWarmPayload{
		AccountReadJSON: res.AccountRaw,
		RateLimitsJSON:  res.RateLimitsRaw,
		ModelsJSON:      res.ModelsRaw,
	}, true, nil
}
