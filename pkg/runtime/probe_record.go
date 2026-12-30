package runtime

import (
	"encoding/json"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func (rt *Runtime) buildProbeRecordAndObs(
	acct account.Account,
	obs quota.Observation,
	existing journal.AccountProbeRecord,
	hasExisting bool,
	next model.QuotaState,
	obsOK bool,
	ttl time.Duration,
) (journal.AccountProbeRecord, quota.Observation) {
	sameGenPrev := hasExisting && existing.Generation == acct.Generation
	merged := obs
	merged.AccountID = acct.AccountID
	merged.Provider = acct.Provider
	merged.Generation = acct.Generation
	merged.Mode = acct.Mode
	merged.Scope = nonEmptyScope(obs.Scope)
	merged.TTL = ttl
	merged.TTLSeconds = int64(ttl / time.Second)
	stale := next.Stale || (obsOK && obs.Stale && next.HasSnapshot)
	merged.Stale = stale
	if merged.Windows == nil {
		merged.Windows = []quota.QuotaWindow{}
	}

	var remBP *int64
	if next.WindowStatus != model.WindowUnknown {
		v := next.RemainingBP
		remBP = &v
	}
	var cdu *int64
	if next.CooldownKind != model.CooldownNone && next.CooldownUntil > 0 {
		v := clampUint64ToInt64(next.CooldownUntil)
		cdu = &v
		ts := time.Unix(0, v).UTC()
		reason := ""
		if obs.Cooldown != nil {
			reason = rt.sanitizeProbeText(obs.Cooldown.Reason)
		}
		if reason == "" {
			if next.CooldownKind == model.CooldownTimeout {
				reason = "probe deadline exceeded"
			} else {
				reason = "rate limited (429)"
			}
		}
		merged.Cooldown = &quota.CooldownInfo{Kind: next.CooldownKind, Until: &ts, Reason: reason}
	} else {
		merged.Cooldown = nil
	}

	var obsAtNS int64
	if next.HasSnapshot {
		obsAtNS = clampUint64ToInt64(next.ObservedAt)
		ts := time.Unix(0, obsAtNS).UTC()
		merged.ObservedAt = &ts
	} else {
		merged.ObservedAt = nil
	}

	windowsJSON := mustJSON(merged.Windows)
	if len(windowsJSON) == 0 {
		windowsJSON = []byte("[]")
	}
	var balanceJSON []byte
	if merged.Balance != nil {
		balanceJSON = mustJSON(merged.Balance)
	}
	if !obsOK && sameGenPrev && next.HasSnapshot {
		if len(existing.WindowsJSON) > 0 {
			windowsJSON = append([]byte(nil), existing.WindowsJSON...)
			merged.Windows = decodeWindowsJSON(windowsJSON)
		}
		if existing.BalanceJSON != nil && merged.Balance == nil {
			balanceJSON = append([]byte(nil), existing.BalanceJSON...)
			var prevBal quota.BalanceSnapshot
			if json.Unmarshal(balanceJSON, &prevBal) == nil {
				merged.Balance = &prevBal
			}
		}
	}

	rec := journal.AccountProbeRecord{
		AccountID:     acct.AccountID,
		Scope:         string(merged.Scope),
		ScopeKey:      merged.ScopeKey,
		Generation:    acct.Generation,
		Source:        string(nonEmptySource(merged.Source)),
		Availability:  string(merged.Availability),
		ObservedAt:    obsAtNS,
		FetchedAt:     nonNegInt64(merged.FetchedAt.UTC().UnixNano()),
		TTLNS:         int64(ttl),
		HasSnapshot:   next.HasSnapshot,
		Stale:         stale,
		WindowStatus:  uint8(next.WindowStatus),
		RemainingBP:   remBP,
		CooldownUntil: cdu,
		CooldownKind:  uint8(next.CooldownKind),
		WindowsJSON:   windowsJSON,
		BalanceJSON:   balanceJSON,
		LastError:     rt.sanitizeProbeText(merged.Error),
	}

	applyAccountStatusToRecord(&rec, &merged, acct.Provider, existing, sameGenPrev, obsOK)
	return rec, merged
}

func (rt *Runtime) buildProbeActivities(acct account.Account, obs quota.Observation) []journal.ActivityRecord {
	nowNS := nonNegInt64(obs.FetchedAt.UTC().UnixNano())
	acts := []journal.ActivityRecord{{
		TS:        nowNS,
		AccountID: acct.AccountID,
		Provider:  string(acct.Provider),
		Level:     uint8(activity.LevelL1),
		Kind:      string(activity.KindQuotaObserved),
		Payload:   mustJSON(rt.sanitizeObservation(obs)),
	}}
	if obs.AccountStatus != nil {
		st := rt.sanitizeAccountStatus(acct.Provider, obs.AccountStatus)
		statusPayload := map[string]any{
			"account_id":      acct.AccountID,
			"provider":        string(acct.Provider),
			"generation":      acct.Generation,
			"source":          string(obs.Source),
			"auth_state":      st.AuthState,
			"identity_digest": st.IdentityDigest,
			"plan_type":       st.PlanType,
			"jwt_unverified":  st.JWTUnverified,
			"org_type":        st.OrgType,
			"rate_limit_tier": st.RateLimitTier,
		}
		acts = append(acts, journal.ActivityRecord{
			TS:        nowNS,
			AccountID: acct.AccountID,
			Provider:  string(acct.Provider),
			Level:     uint8(activity.LevelL1),
			Kind:      string(activity.KindAccountStatus),
			Payload:   mustJSON(statusPayload),
		})
	}
	return acts
}

func decodeWindowsJSON(raw []byte) []quota.QuotaWindow {
	if len(raw) == 0 {
		return []quota.QuotaWindow{}
	}
	var rawWins []struct {
		ID            string          `json:"id"`
		Label         string          `json:"label"`
		WindowSeconds *int64          `json:"window_seconds,omitempty"`
		RemainingPct  *float64        `json:"remaining_pct"`
		UsedPct       *float64        `json:"used_pct"`
		Status        json.RawMessage `json:"status"`
		ResetsAt      *time.Time      `json:"resets_at,omitempty"`
		ResetText     *string         `json:"reset_text,omitempty"`
	}
	if err := json.Unmarshal(raw, &rawWins); err != nil {
		return []quota.QuotaWindow{}
	}
	wins := make([]quota.QuotaWindow, len(rawWins))
	for i, rw := range rawWins {
		var st model.WindowStatus
		if len(rw.Status) > 0 {
			if err := json.Unmarshal(rw.Status, &st); err != nil {
				var legacy uint8
				if iErr := json.Unmarshal(rw.Status, &legacy); iErr == nil && legacy <= uint8(model.WindowExhausted) {
					st = model.WindowStatus(legacy)
				}
			}
		}
		wins[i] = quota.QuotaWindow{
			ID:            rw.ID,
			Label:         rw.Label,
			WindowSeconds: rw.WindowSeconds,
			RemainingPct:  rw.RemainingPct,
			UsedPct:       rw.UsedPct,
			Status:        st,
			ResetsAt:      rw.ResetsAt,
			ResetText:     rw.ResetText,
		}
	}
	return wins
}

func (rt *Runtime) observationFromRecord(rec journal.AccountProbeRecord, provider account.Provider, mode state.IsolationMode, stale bool) quota.Observation {
	wins := decodeWindowsJSON(rec.WindowsJSON)
	var bal *quota.BalanceSnapshot
	if len(rec.BalanceJSON) > 0 {
		var b quota.BalanceSnapshot
		if json.Unmarshal(rec.BalanceJSON, &b) == nil {
			bal = &b
		}
	}
	var obsAt *time.Time
	if rec.HasSnapshot {
		t := time.Unix(0, rec.ObservedAt).UTC()
		obsAt = &t
	}
	var cd *quota.CooldownInfo
	if kind := model.CooldownKind(rec.CooldownKind); kind != model.CooldownNone {
		cd = &quota.CooldownInfo{Kind: kind}
		if rec.CooldownUntil != nil {
			t := time.Unix(0, *rec.CooldownUntil).UTC()
			cd.Until = &t
		}
	}
	jwtUnv := rec.JWTUnverified
	status := &quota.AccountStatusSnapshot{
		AuthState:      state.AuthState(rec.AuthState),
		IdentityDigest: ensureIdentityDigest(provider, rec.IdentityDigest),
		PlanType:       rec.PlanType,
		OrgType:        rec.OrgType,
		RateLimitTier:  rec.RateLimitTier,
		JWTUnverified:  &jwtUnv,
	}
	return quota.Observation{
		AccountID:     rec.AccountID,
		Provider:      provider,
		Generation:    rec.Generation,
		Mode:          mode,
		Source:        quota.Source(rec.Source),
		Scope:         quota.Scope(rec.Scope),
		ScopeKey:      rec.ScopeKey,
		Availability:  quota.Availability(rec.Availability),
		ObservedAt:    obsAt,
		FetchedAt:     time.Unix(0, rec.FetchedAt).UTC(),
		TTL:           time.Duration(rec.TTLNS),
		TTLSeconds:    int64(time.Duration(rec.TTLNS) / time.Second),
		Stale:         stale,
		Windows:       wins,
		Balance:       bal,
		Cooldown:      cd,
		AccountStatus: status,
		Error:         rec.LastError,
	}
}

func applyAccountStatusToRecord(
	rec *journal.AccountProbeRecord,
	merged *quota.Observation,
	provider account.Provider,
	existing journal.AccountProbeRecord,
	sameGenPrev bool,
	obsOK bool,
) {
	if merged.AccountStatus != nil {
		st := merged.AccountStatus
		rec.AuthState = uint8(st.AuthState)
		rec.IdentityDigest = ensureIdentityDigest(provider, st.IdentityDigest)
		rec.PlanType = st.PlanType
		rec.OrgType = st.OrgType
		rec.RateLimitTier = st.RateLimitTier
		if st.JWTUnverified != nil {
			rec.JWTUnverified = *st.JWTUnverified
		}
		if sameGenPrev && st.OrgType != nil && existing.OrgType != nil && *existing.OrgType != *st.OrgType && st.RateLimitTier == nil {
			rec.RateLimitTier = nil
		}
		if !obsOK && sameGenPrev {
			if rec.IdentityDigest == "" {
				rec.IdentityDigest = ensureIdentityDigest(provider, existing.IdentityDigest)
			}
			if rec.PlanType == nil {
				rec.PlanType = existing.PlanType
			}
			if rec.OrgType == nil {
				rec.OrgType = existing.OrgType
				if rec.RateLimitTier == nil {
					rec.RateLimitTier = existing.RateLimitTier
				}
			}
			if st.AuthState == state.AuthUnknown {
				rec.AuthState = existing.AuthState
			}
		}
		return
	}
	if sameGenPrev {
		rec.AuthState = existing.AuthState
		rec.IdentityDigest = ensureIdentityDigest(provider, existing.IdentityDigest)
		rec.PlanType = existing.PlanType
		rec.OrgType = existing.OrgType
		rec.RateLimitTier = existing.RateLimitTier
		rec.JWTUnverified = existing.JWTUnverified
	}
}

func probeStateFromRecord(rec journal.AccountProbeRecord, exists bool, acctGen int64) model.QuotaState {
	if !exists {
		return model.QuotaState{
			Generation:   positiveGen(acctGen),
			WindowStatus: model.WindowUnknown,
			RemainingBP:  model.UnknownBP,
		}
	}
	qs := model.QuotaState{
		HasSnapshot:  rec.HasSnapshot,
		Generation:   positiveGen(rec.Generation),
		ObservedAt:   nonNegUint64(rec.ObservedAt),
		Stale:        rec.Stale,
		WindowStatus: model.WindowStatus(rec.WindowStatus),
		RemainingBP:  model.UnknownBP,
		CooldownKind: model.CooldownKind(rec.CooldownKind),
	}
	if rec.RemainingBP != nil {
		qs.RemainingBP = *rec.RemainingBP
	}
	if rec.CooldownUntil != nil && *rec.CooldownUntil > 0 {
		qs.CooldownUntil = uint64(*rec.CooldownUntil)
	}
	return qs
}
