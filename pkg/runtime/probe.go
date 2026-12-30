package runtime

import (
	"context"
	"errors"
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
	if acct.Mode == state.IsolationNative {
		req.Env = account.ScrubNativeEnv(os.Environ())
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
	}

	obs = rt.sanitizeObservation(obs)
	isTimeout := obs.Cooldown != nil && obs.Cooldown.Kind == quota.CooldownTimeout

	persistCtx := ctx
	var cancelPersist context.CancelFunc
	if persistCtx.Err() != nil {
		persistCtx, cancelPersist = context.WithTimeout(context.WithoutCancel(ctx), persistTimeoutGrace)
		defer cancelPersist()
	}

	existing, hasExisting, err := rt.store.GetAccountProbe(persistCtx, acct.AccountID, string(quota.ScopeAccount), "")
	if err != nil {
		return quota.Observation{}, err
	}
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
		pObs := max(obsNS, curState.ObservedAt)
		dec = model.ApplyActiveProbe(curState, reqGen, pObs, false, false, model.UnknownBP, lowBP)
		if !dec.Applied {
			dec = tDec
		}
	} else {
		pObs := obsNS
		if !obsOK && curState.HasSnapshot {
			pObs = max(obsNS, curState.ObservedAt)
		}
		dec = model.ApplyActiveProbe(curState, reqGen, pObs, obsOK, hasVal, remBP, lowBP)
	}

	if !dec.Applied && !isTimeout {
		if hasExisting && existing.Generation == acct.Generation {
			return rt.observationFromRecord(existing, acct.Provider, curState.Stale), nil
		}
		return obs, nil
	}

	nextState := curState
	if dec.Applied {
		nextState = dec.State
	}
	rec, mergedObs := rt.buildProbeRecordAndObs(acct, obs, existing, hasExisting, nextState, obsOK, ttl)

	if opts.NoPersist {
		return mergedObs, nil
	}

	acts := rt.buildProbeActivities(acct, mergedObs)
	rt.publishMu.Lock()
	_, _, upsertErr := rt.store.UpsertAccountProbe(persistCtx, rec, acts, func(_ journal.AccountProbeRecord, committed []journal.ActivityRecord) {
		rt.publishCommitted(committed)
	})
	rt.publishMu.Unlock()
	if errors.Is(upsertErr, journal.ErrGenerationMismatch) {
		// Account was logged out or quarantined while probing; drop silently.
		mergedObs.Stale = true
		return mergedObs, nil
	}
	if upsertErr != nil {
		return quota.Observation{}, upsertErr
	}
	return mergedObs, nil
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
	rows, err := rt.store.ListAccountProbes(ctx, accountID)
	if err != nil {
		return nil, err
	}
	nowNS := nonNegUint64(rt.now().UTC().UnixNano())
	provider := account.Provider(acctRec.Provider)

	out := make([]quota.Observation, 0, len(rows))
	for _, rec := range rows {
		qs := probeStateFromRecord(rec, true, rec.Generation)
		fDec := model.EvaluateFreshness(qs, nowNS, nonNegUint64(rec.TTLNS))
		stale := qs.Stale
		if fDec.Applied {
			stale = fDec.State.Stale
		}
		out = append(out, rt.observationFromRecord(rec, provider, stale))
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
