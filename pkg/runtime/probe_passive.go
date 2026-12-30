package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
	"github.com/xiaolai/ianus-go/pkg/state"
)

const passiveQueueSize = 64

type passiveQuotaSignal struct {
	serverID   string
	accountID  string
	provider   account.Provider
	generation int64
	method     string
	raw        json.RawMessage
	receivedAt time.Time
}

func (rt *Runtime) enqueuePassiveQuotaSignal(serverID, accountID string, provider account.Provider, gen int64, method string, raw json.RawMessage) {
	rt.passiveMu.Lock()
	if rt.passiveClosed {
		rt.passiveMu.Unlock()
		return
	}
	if rt.passiveCh == nil {
		rt.passiveCh = make(chan passiveQuotaSignal, passiveQueueSize)
		rt.passiveWG.Add(1)
		go rt.runPassiveQuotaWorker(rt.passiveCh)
	}
	select {
	case rt.passiveCh <- passiveQuotaSignal{
		serverID:   serverID,
		accountID:  accountID,
		provider:   provider,
		generation: gen,
		method:     method,
		raw:        dialect.CloneRaw(raw),
		receivedAt: rt.now(),
	}:
	default:
		// Never block the wire reader loop on telemetry backpressure.
	}
	rt.passiveMu.Unlock()
}

func (rt *Runtime) runPassiveQuotaWorker(ch <-chan passiveQuotaSignal) {
	defer rt.passiveWG.Done()
	for sig := range ch {
		ctx, cancel := context.WithTimeout(context.Background(), persistTimeoutGrace)
		rt.processPassiveQuotaSignal(ctx, sig)
		cancel()
	}
}

func (rt *Runtime) stopPassiveQuotaWorker() {
	rt.passiveMu.Lock()
	if !rt.passiveClosed {
		rt.passiveClosed = true
		if rt.passiveCh != nil {
			close(rt.passiveCh)
		}
	}
	rt.passiveMu.Unlock()
	rt.passiveWG.Wait()
}

func (rt *Runtime) processPassiveQuotaSignal(ctx context.Context, sig passiveQuotaSignal) {
	if sig.provider != account.ProviderCodex {
		return
	}
	switch sig.method {
	case "account/rateLimits/updated":
		rt.applyCodexRateLimitsSignal(ctx, sig)
	case "account/updated":
		rt.applyCodexAccountUpdatedSignal(ctx, sig)
	default:
		// Ignore account/login/completed and unknown notices for quota metrics.
	}
}

func (rt *Runtime) applyCodexRateLimitsSignal(ctx context.Context, sig passiveQuotaSignal) {
	rl, err := quota.ParseCodexRateLimits(sig.raw, quota.DefaultLowThresholdBP)
	if err != nil {
		return
	}
	acctRec, err := rt.store.GetAccount(ctx, sig.accountID)
	if err != nil || acctRec.Generation != sig.generation {
		return
	}
	acct := accountFromJournal(acctRec)
	eventNS := nonNegUint64(sig.receivedAt.UTC().UnixNano())
	remBP, hasVal := quota.SelectSummaryWindow(rl.Windows, sig.receivedAt)
	var pCdu uint64
	var cd *quota.CooldownInfo
	if rl.Exhausted {
		pCdu = cooldownUntilNS(sig.receivedAt, earliestReset(rl.Windows, sig.receivedAt), defaultQuota429Cooldown)
		cd = &quota.CooldownInfo{Kind: quota.CooldownQuota429}
	}
	obs := rt.sanitizeObservation(quota.Observation{
		AccountID:    acct.AccountID,
		Provider:     acct.Provider,
		Generation:   acct.Generation,
		Mode:         acct.Mode,
		Source:       quota.SourcePassiveSignal,
		Scope:        quota.ScopeAccount,
		Availability: quota.AvailabilityObserved,
		ObservedAt:   &sig.receivedAt,
		FetchedAt:    sig.receivedAt,
		TTL:          quota.DefaultTTL,
		TTLSeconds:   int64(quota.DefaultTTL / time.Second),
		Windows:      rl.Windows,
		Balance:      rl.Balance,
		Cooldown:     cd,
	})

	rt.publishMu.Lock()
	_, _, _, mutateErr := rt.store.MutateAccountProbe(
		ctx,
		sig.accountID,
		string(quota.ScopeAccount),
		"",
		func(prev journal.AccountProbeRecord, curGen int64, found bool) (journal.AccountProbeRecord, []journal.ActivityRecord, bool, error) {
			if curGen != sig.generation {
				return prev, nil, false, nil
			}
			curState := probeStateFromRecord(prev, found, acct.Generation)
			dec := model.ApplyPassiveSignal(
				curState,
				positiveGen(sig.generation),
				eventNS,
				true,
				hasVal,
				remBP,
				quota.DefaultLowThresholdBP,
				rl.Exhausted,
				pCdu,
			)
			if !dec.Applied {
				return prev, nil, false, nil
			}
			preserveNewerQuota429Cooldown(prev, found, acct.Generation, eventNS, 0, &dec.State)
			rec, mergedObs := rt.buildProbeRecordAndObs(acct, obs, prev, found, dec.State, true, quota.DefaultTTL)
			return rec, rt.buildProbeActivities(acct, mergedObs), true, nil
		},
		func(_ journal.AccountProbeRecord, committed []journal.ActivityRecord) {
			rt.publishCommitted(committed)
		},
	)
	rt.publishMu.Unlock()
	if errors.Is(mutateErr, journal.ErrGenerationMismatch) {
		return
	}
}

func (rt *Runtime) applyCodexAccountUpdatedSignal(ctx context.Context, sig passiveQuotaSignal) {
	status := parseCodexAccountUpdated(sig.raw)
	if status == nil {
		return
	}
	acctRec, err := rt.store.GetAccount(ctx, sig.accountID)
	if err != nil || acctRec.Generation != sig.generation {
		return
	}
	acct := accountFromJournal(acctRec)
	obs := rt.sanitizeObservation(quota.Observation{
		AccountID:     acct.AccountID,
		Provider:      acct.Provider,
		Generation:    acct.Generation,
		Mode:          acct.Mode,
		Source:        quota.SourcePassiveSignal,
		Scope:         quota.ScopeAccount,
		Availability:  quota.AvailabilityObserved,
		FetchedAt:     sig.receivedAt,
		TTL:           quota.DefaultTTL,
		TTLSeconds:    int64(quota.DefaultTTL / time.Second),
		Windows:       []quota.QuotaWindow{},
		AccountStatus: status,
	})

	rt.publishMu.Lock()
	_, _, _, mutateErr := rt.store.MutateAccountProbe(
		ctx,
		sig.accountID,
		string(quota.ScopeAccount),
		"",
		func(prev journal.AccountProbeRecord, curGen int64, found bool) (journal.AccountProbeRecord, []journal.ActivityRecord, bool, error) {
			if curGen != sig.generation {
				return prev, nil, false, nil
			}
			curState := probeStateFromRecord(prev, found, acct.Generation)
			// Preserve existing snapshot windows/remaining% on account metadata updates.
			rec, mergedObs := rt.buildProbeRecordAndObs(acct, obs, prev, found, curState, false, quota.DefaultTTL)
			return rec, rt.buildProbeActivities(acct, mergedObs), true, nil
		},
		func(_ journal.AccountProbeRecord, committed []journal.ActivityRecord) {
			rt.publishCommitted(committed)
		},
	)
	rt.publishMu.Unlock()
	if errors.Is(mutateErr, journal.ErrGenerationMismatch) {
		return
	}
}

func (rt *Runtime) recordTurnQuota429(ctx context.Context, at *activeTurn, reason string) {
	acctRec, err := rt.store.GetAccount(ctx, at.owner.AccountID)
	if err != nil || acctRec.Generation != at.owner.Generation {
		return
	}
	acct := accountFromJournal(acctRec)
	now := rt.now()
	nowNS := nonNegUint64(now.UTC().UnixNano())
	pCdu := cooldownUntilNS(now, nil, defaultQuota429Cooldown)
	obs := rt.sanitizeObservation(quota.Observation{
		AccountID:    acct.AccountID,
		Provider:     acct.Provider,
		Generation:   acct.Generation,
		Mode:         acct.Mode,
		Source:       quota.SourcePassiveSignal,
		Scope:        quota.ScopeAccount,
		Availability: quota.AvailabilityObserved,
		FetchedAt:    now,
		TTL:          quota.DefaultTTL,
		TTLSeconds:   int64(quota.DefaultTTL / time.Second),
		Windows:      []quota.QuotaWindow{},
		Cooldown: &quota.CooldownInfo{
			Kind:   quota.CooldownQuota429,
			Reason: quota.SanitizeError(rt.sanitizeProbeText(reason)),
		},
	})

	rt.publishMu.Lock()
	_, _, _, mutateErr := rt.store.MutateAccountProbe(
		ctx,
		acct.AccountID,
		string(quota.ScopeAccount),
		"",
		func(prev journal.AccountProbeRecord, curGen int64, found bool) (journal.AccountProbeRecord, []journal.ActivityRecord, bool, error) {
			if curGen != at.owner.Generation {
				return prev, nil, false, nil
			}
			curState := probeStateFromRecord(prev, found, acct.Generation)
			// Headerless 429 (!hasSig && hit429) advances pObs to preserve cooldown against current snapshot.
			pObs := max(nowNS, curState.ObservedAt)
			dec := model.ApplyPassiveSignal(
				curState,
				positiveGen(at.owner.Generation),
				pObs,
				false,
				false,
				model.UnknownBP,
				quota.DefaultLowThresholdBP,
				true,
				pCdu,
			)
			if !dec.Applied {
				return prev, nil, false, nil
			}
			rec, mergedObs := rt.buildProbeRecordAndObs(acct, obs, prev, found, dec.State, false, quota.DefaultTTL)
			return rec, rt.buildProbeActivities(acct, mergedObs), true, nil
		},
		func(_ journal.AccountProbeRecord, committed []journal.ActivityRecord) {
			rt.publishCommitted(committed)
		},
	)
	rt.publishMu.Unlock()
	if errors.Is(mutateErr, journal.ErrGenerationMismatch) {
		return
	}
}

func isQuota429TurnOutcome(res dialect.TurnResult, err error) (bool, string) {
	if err == nil && res.Status != "failed" {
		return false, ""
	}
	var parts []string
	if err != nil {
		parts = append(parts, err.Error())
	}
	if res.Error != "" {
		parts = append(parts, res.Error)
	}
	combined := strings.Join(parts, " ")
	low := strings.ToLower(combined)
	for _, needle := range []string{
		"http 429", "status 429", "code 429", "error 429",
		"too many requests", "rate limit", "rate_limit",
		"quota exceeded", "quota_exceeded", "insufficient_quota",
		"resource_exhausted", "usage limit",
	} {
		if strings.Contains(low, needle) {
			return true, combined
		}
	}
	return false, ""
}

func parseCodexAccountUpdated(raw json.RawMessage) *quota.AccountStatusSnapshot {
	if res, err := quota.ParseCodexAccountRead(raw); err == nil && res.AccountPresent {
		return res.Status
	}
	var direct struct {
		AuthMode *string `json:"authMode"`
		PlanType *string `json:"planType"`
		Email    *string `json:"email"`
	}
	if err := json.Unmarshal(raw, &direct); err != nil {
		return nil
	}
	if direct.AuthMode == nil && direct.PlanType == nil && direct.Email == nil {
		return nil
	}
	st := &quota.AccountStatusSnapshot{
		AuthState:  state.AuthLoggedIn,
		AuthMethod: direct.AuthMode,
	}
	if direct.PlanType != nil && strings.TrimSpace(*direct.PlanType) != "" && !strings.EqualFold(*direct.PlanType, "unknown") {
		p := strings.TrimSpace(*direct.PlanType)
		st.PlanType = &p
	}
	if direct.Email != nil && strings.TrimSpace(*direct.Email) != "" {
		st.IdentityDigest = account.IdentityDigest(account.ProviderCodex, *direct.Email)
	}
	return st
}
