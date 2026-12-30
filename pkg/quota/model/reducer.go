package model

// ValidState reports whether s satisfies all canonical reducer invariants.
func ValidState(s QuotaState) bool {
	if s.Generation == 0 || s.WindowStatus > WindowExhausted || s.CooldownKind > CooldownTimeout {
		return false
	}
	if s.RemainingBP < UnknownBP || s.RemainingBP > MaxBP {
		return false
	}
	if !s.HasSnapshot && (s.ObservedAt != 0 || s.Stale || s.WindowStatus != WindowUnknown || s.RemainingBP != UnknownBP) {
		return false
	}
	if s.WindowStatus == WindowUnknown && s.RemainingBP != UnknownBP {
		return false
	}
	if s.WindowStatus == WindowExhausted && s.RemainingBP != MinBP {
		return false
	}
	if s.WindowStatus != WindowUnknown && s.RemainingBP < MinBP {
		return false
	}
	if s.WindowStatus != WindowUnknown && s.WindowStatus != WindowExhausted && s.RemainingBP == MinBP {
		return false
	}
	if (s.CooldownKind == CooldownNone) != (s.CooldownUntil == 0) {
		return false
	}
	return true
}

func safeReset(curGen uint64) Decision {
	safeGen := curGen
	if safeGen == 0 {
		safeGen = 1
	}
	return Decision{
		Applied: false,
		State:   emptyState(safeGen),
	}
}

func emptyState(gen uint64) QuotaState {
	return QuotaState{
		HasSnapshot:   false,
		Generation:    gen,
		ObservedAt:    0,
		Stale:         false,
		WindowStatus:  WindowUnknown,
		RemainingBP:   UnknownBP,
		CooldownUntil: 0,
		CooldownKind:  CooldownNone,
	}
}

func keep(s QuotaState) Decision {
	return Decision{Applied: false, State: s}
}

func classifyBP(remBP, lowBP int64) WindowStatus {
	if remBP == MinBP {
		return WindowExhausted
	}
	if remBP <= lowBP {
		return WindowLow
	}
	return WindowAvailable
}

// ApplyActiveProbe applies one active probe outcome against s with generation
// and timestamp fencing.
func ApplyActiveProbe(s QuotaState, reqGen, pObs uint64, ok, hasVal bool, pRem, lowBP int64) Decision {
	if !ValidState(s) {
		return safeReset(s.Generation)
	}
	if lowBP < MinBP || lowBP > MaxBP {
		return keep(s)
	}
	if reqGen < s.Generation {
		return keep(s)
	}
	if reqGen == s.Generation && s.HasSnapshot && pObs < s.ObservedAt {
		return keep(s)
	}

	base := s
	if reqGen > s.Generation {
		base = emptyState(reqGen)
	}

	if !ok {
		if base.HasSnapshot {
			base.Stale = true
			return Decision{Applied: true, State: base}
		}
		return Decision{
			Applied: true,
			State: QuotaState{
				Generation:    base.Generation,
				WindowStatus:  WindowUnknown,
				RemainingBP:   UnknownBP,
				CooldownUntil: base.CooldownUntil,
				CooldownKind:  base.CooldownKind,
			},
		}
	}

	if !hasVal {
		return Decision{
			Applied: true,
			State: QuotaState{
				HasSnapshot:   true,
				Generation:    base.Generation,
				ObservedAt:    pObs,
				Stale:         false,
				WindowStatus:  WindowUnknown,
				RemainingBP:   UnknownBP,
				CooldownUntil: base.CooldownUntil,
				CooldownKind:  base.CooldownKind,
			},
		}
	}

	// Validate rather than clamp so -1 never silently turns into 0% exhausted.
	if pRem < MinBP || pRem > MaxBP {
		return keep(s)
	}

	nCdu := base.CooldownUntil
	nCdk := base.CooldownKind
	if base.CooldownKind == CooldownQuota429 && pRem > MinBP {
		nCdu = 0
		nCdk = CooldownNone
	}
	return Decision{
		Applied: true,
		State: QuotaState{
			HasSnapshot:   true,
			Generation:    base.Generation,
			ObservedAt:    pObs,
			Stale:         false,
			WindowStatus:  classifyBP(pRem, lowBP),
			RemainingBP:   pRem,
			CooldownUntil: nCdu,
			CooldownKind:  nCdk,
		},
	}
}

// ApplyPassiveSignal applies an in-band server notification and/or HTTP 429
// signal against s. Callers handling headerless 429 responses should pass
// pObs = max(eventTS, curState.ObservedAt).
func ApplyPassiveSignal(s QuotaState, reqGen, pObs uint64, hasSig, hasVal bool, pRem, lowBP int64, hit429 bool, pCdu uint64) Decision {
	if !ValidState(s) {
		return safeReset(s.Generation)
	}
	if lowBP < MinBP || lowBP > MaxBP {
		return keep(s)
	}
	if hit429 && pCdu == 0 {
		return keep(s)
	}
	if hasSig && hasVal && (pRem < MinBP || pRem > MaxBP) {
		return keep(s)
	}
	if reqGen < s.Generation {
		return keep(s)
	}
	if reqGen == s.Generation && s.HasSnapshot && pObs < s.ObservedAt {
		return keep(s)
	}

	newGen := reqGen > s.Generation
	base := s
	if newGen {
		base = emptyState(reqGen)
	}

	if !hasSig && !hit429 {
		return Decision{Applied: newGen, State: base}
	}

	if hasSig && hasVal {
		nWS := classifyBP(pRem, lowBP)
		if hit429 {
			return Decision{
				Applied: true,
				State: QuotaState{
					HasSnapshot:   true,
					Generation:    base.Generation,
					ObservedAt:    pObs,
					Stale:         false,
					WindowStatus:  nWS,
					RemainingBP:   pRem,
					CooldownUntil: max(base.CooldownUntil, pCdu),
					CooldownKind:  CooldownQuota429,
				},
			}
		}
		nCdu := base.CooldownUntil
		nCdk := base.CooldownKind
		if base.CooldownKind == CooldownQuota429 && pRem > MinBP {
			nCdu = 0
			nCdk = CooldownNone
		}
		return Decision{
			Applied: true,
			State: QuotaState{
				HasSnapshot:   true,
				Generation:    base.Generation,
				ObservedAt:    pObs,
				Stale:         false,
				WindowStatus:  nWS,
				RemainingBP:   pRem,
				CooldownUntil: nCdu,
				CooldownKind:  nCdk,
			},
		}
	}

	if hit429 {
		base.CooldownUntil = max(base.CooldownUntil, pCdu)
		base.CooldownKind = CooldownQuota429
		return Decision{Applied: true, State: base}
	}

	return Decision{
		Applied: true,
		State: QuotaState{
			HasSnapshot:   true,
			Generation:    base.Generation,
			ObservedAt:    pObs,
			Stale:         false,
			WindowStatus:  WindowUnknown,
			RemainingBP:   UnknownBP,
			CooldownUntil: base.CooldownUntil,
			CooldownKind:  base.CooldownKind,
		},
	}
}

// ApplyTimeoutCooldown applies a timeout cooldown monotonically without
// mutating snapshot fields in the same generation. Promoting QUOTA_429 to
// TIMEOUT preserves max(s.CooldownUntil, pCdu).
func ApplyTimeoutCooldown(s QuotaState, reqGen, pCdu uint64) Decision {
	if !ValidState(s) {
		return safeReset(s.Generation)
	}
	if pCdu == 0 || reqGen < s.Generation {
		return keep(s)
	}
	if reqGen > s.Generation {
		next := emptyState(reqGen)
		next.CooldownUntil = pCdu
		next.CooldownKind = CooldownTimeout
		return Decision{Applied: true, State: next}
	}
	s.CooldownUntil = max(s.CooldownUntil, pCdu)
	s.CooldownKind = CooldownTimeout
	return Decision{Applied: true, State: s}
}

// ApplyGenerationBump resets snapshot and cooldown strictly when newGen > s.Generation.
func ApplyGenerationBump(s QuotaState, newGen uint64) Decision {
	if !ValidState(s) {
		return safeReset(s.Generation)
	}
	if newGen <= s.Generation {
		return keep(s)
	}
	return Decision{Applied: true, State: emptyState(newGen)}
}

// EvaluateFreshness marks an existing fresh snapshot stale strictly when
// nowTS - s.ObservedAt > ttlSec. Equal (== ttlSec) stays fresh.
func EvaluateFreshness(s QuotaState, nowTS, ttlSec uint64) Decision {
	if !ValidState(s) {
		return safeReset(s.Generation)
	}
	if s.HasSnapshot && nowTS >= s.ObservedAt && (nowTS-s.ObservedAt) > ttlSec && !s.Stale {
		s.Stale = true
		return Decision{Applied: true, State: s}
	}
	return keep(s)
}

// IsCooldownActive reports whether s carries a valid cooldown expiring strictly
// after nowTS.
func IsCooldownActive(s QuotaState, nowTS uint64) bool {
	if !ValidState(s) {
		return false
	}
	return s.CooldownKind != CooldownNone && s.CooldownUntil > nowTS
}
