package model_test

import (
	"encoding/json"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/quota/model"
)

func emptyState(gen uint64) model.QuotaState {
	return model.QuotaState{
		Generation:   gen,
		WindowStatus: model.WindowUnknown,
		RemainingBP:  model.UnknownBP,
		CooldownKind: model.CooldownNone,
	}
}

func TestValidStateAndStrings(t *testing.T) {
	if !model.ValidState(emptyState(1)) {
		t.Fatal("empty gen=1 state should be valid")
	}
	if model.WindowUnknown.String() != "unknown" ||
		model.WindowAvailable.String() != "available" ||
		model.WindowLow.String() != "low" ||
		model.WindowExhausted.String() != "exhausted" {
		t.Fatalf("unexpected WindowStatus strings")
	}
	if model.CooldownNone.String() != "none" ||
		model.CooldownQuota429.String() != "quota_429" ||
		model.CooldownTimeout.String() != "timeout" {
		t.Fatalf("unexpected CooldownKind strings")
	}
	if model.WindowStatus(99).String() == "" || model.CooldownKind(99).String() == "" {
		t.Fatalf("default String() must be non-empty")
	}

	invalid := []model.QuotaState{
		{Generation: 0, WindowStatus: model.WindowUnknown, RemainingBP: -1},
		{HasSnapshot: false, Generation: 1, ObservedAt: 10, WindowStatus: model.WindowUnknown, RemainingBP: -1},
		{HasSnapshot: false, Generation: 1, Stale: true, WindowStatus: model.WindowUnknown, RemainingBP: -1},
		{HasSnapshot: true, Generation: 1, ObservedAt: 10, WindowStatus: model.WindowUnknown, RemainingBP: 0},
		{HasSnapshot: true, Generation: 1, ObservedAt: 10, WindowStatus: model.WindowAvailable, RemainingBP: -1},
		{HasSnapshot: true, Generation: 1, ObservedAt: 10, WindowStatus: model.WindowAvailable, RemainingBP: 0},
		{HasSnapshot: true, Generation: 1, ObservedAt: 10, WindowStatus: model.WindowLow, RemainingBP: 0},
		{HasSnapshot: true, Generation: 1, ObservedAt: 10, WindowStatus: model.WindowExhausted, RemainingBP: 1},
		{HasSnapshot: true, Generation: 1, ObservedAt: 10, WindowStatus: model.WindowAvailable, RemainingBP: 10001},
		{HasSnapshot: true, Generation: 1, ObservedAt: 10, WindowStatus: model.WindowStatus(4), RemainingBP: 5000},
		{Generation: 1, WindowStatus: model.WindowUnknown, RemainingBP: -1, CooldownKind: model.CooldownNone, CooldownUntil: 50},
		{Generation: 1, WindowStatus: model.WindowUnknown, RemainingBP: -1, CooldownKind: model.CooldownQuota429, CooldownUntil: 0},
		{Generation: 1, WindowStatus: model.WindowUnknown, RemainingBP: -1, CooldownKind: model.CooldownKind(3), CooldownUntil: 50},
	}
	for i, s := range invalid {
		if model.ValidState(s) {
			t.Fatalf("invalid[%d] %+v unexpectedly valid", i, s)
		}
		d := model.ApplyActiveProbe(s, 2, 100, true, true, 5000, 2000)
		if d.Applied || !model.ValidState(d.State) {
			t.Fatalf("invalid[%d]: expected fail-closed reset, got %+v", i, d)
		}
	}
}

func TestActiveProbeLockedEdges(t *testing.T) {
	avail := model.QuotaState{
		HasSnapshot:  true,
		Generation:   2,
		ObservedAt:   100,
		WindowStatus: model.WindowAvailable,
		RemainingBP:  7500,
	}

	// Out-of-range pRem fails closed (never clamps -1 to 0).
	for _, bad := range []int64{-1, -100, 10001} {
		d := model.ApplyActiveProbe(avail, 2, 120, true, true, bad, 2000)
		if d.Applied || d.State != avail {
			t.Fatalf("pRem=%d must fail closed leaving state unchanged, got %+v", bad, d)
		}
		dNewGen := model.ApplyActiveProbe(avail, 3, 120, true, true, bad, 2000)
		if dNewGen.Applied || dNewGen.State != avail {
			t.Fatalf("new gen + pRem=%d must fail closed leaving state unchanged, got %+v", bad, dNewGen)
		}
	}

	// Error retains last-good snapshot and marks Stale=true.
	dErr := model.ApplyActiveProbe(avail, 2, 150, false, false, -1, 2000)
	if !dErr.Applied || !dErr.State.Stale || dErr.State.RemainingBP != 7500 || dErr.State.ObservedAt != 100 {
		t.Fatalf("error retention failed: %+v", dErr)
	}

	// ok=true, hasVal=false records UNKNOWN / -1 (never 0).
	dUnk := model.ApplyActiveProbe(avail, 2, 150, true, false, 0, 2000)
	if !dUnk.Applied || dUnk.State.WindowStatus != model.WindowUnknown || dUnk.State.RemainingBP != model.UnknownBP || dUnk.State.Stale {
		t.Fatalf("unknown must not become zero: %+v", dUnk)
	}

	// lowBP boundary: pRem == lowBP is LOW, pRem == lowBP+1 is AVAILABLE.
	dLow := model.ApplyActiveProbe(emptyState(2), 2, 100, true, true, 2000, 2000)
	if dLow.State.WindowStatus != model.WindowLow {
		t.Fatalf("pRem==lowBP must be LOW, got %+v", dLow)
	}
	dHi := model.ApplyActiveProbe(emptyState(2), 2, 100, true, true, 2001, 2000)
	if dHi.State.WindowStatus != model.WindowAvailable {
		t.Fatalf("pRem==lowBP+1 must be AVAILABLE, got %+v", dHi)
	}

	// 429 clears only when pRem > 0; TIMEOUT never clears.
	s429 := model.QuotaState{
		HasSnapshot:   true,
		Generation:    2,
		ObservedAt:    100,
		WindowStatus:  model.WindowExhausted,
		RemainingBP:   0,
		CooldownKind:  model.CooldownQuota429,
		CooldownUntil: 500,
	}
	if d := model.ApplyActiveProbe(s429, 2, 120, true, true, 0, 2000); d.State.CooldownKind != model.CooldownQuota429 || d.State.CooldownUntil != 500 {
		t.Fatalf("429 must not clear at 0bp: %+v", d)
	}
	if d := model.ApplyActiveProbe(s429, 2, 120, true, true, 1, 2000); d.State.CooldownKind != model.CooldownNone || d.State.CooldownUntil != 0 {
		t.Fatalf("429 must clear at >0bp: %+v", d)
	}
	sTO := avail
	sTO.CooldownKind = model.CooldownTimeout
	sTO.CooldownUntil = 500
	if d := model.ApplyActiveProbe(sTO, 2, 120, true, true, 9000, 2000); d.State.CooldownKind != model.CooldownTimeout || d.State.CooldownUntil != 500 {
		t.Fatalf("TIMEOUT must never be cleared by active probe: %+v", d)
	}

	// Stale generation and stale timestamp rejected.
	if d := model.ApplyActiveProbe(s429, 1, 200, true, true, 9000, 2000); d.Applied || d.State != s429 {
		t.Fatalf("stale gen must be rejected: %+v", d)
	}
	if d := model.ApplyActiveProbe(avail, 2, 99, true, true, 100, 2000); d.Applied || d.State != avail {
		t.Fatalf("stale ts must be rejected: %+v", d)
	}

	// New generation resets snapshot and cooldown even on error.
	if d := model.ApplyActiveProbe(s429, 3, 200, false, false, -1, 2000); !d.Applied || d.State != emptyState(3) {
		t.Fatalf("new gen error must yield clean state at gen 3: %+v", d)
	}
}

func TestPassiveTimeoutGenBumpFreshnessCooldown(t *testing.T) {
	s := model.QuotaState{
		HasSnapshot:   true,
		Generation:    2,
		ObservedAt:    100,
		WindowStatus:  model.WindowAvailable,
		RemainingBP:   6000,
		CooldownKind:  model.CooldownQuota429,
		CooldownUntil: 500,
	}

	// Passive 429 without value preserves snapshot and keeps max(cdu, pCdu).
	d := model.ApplyPassiveSignal(s, 2, 120, false, false, -1, 2000, true, 300)
	if !d.Applied || d.State.RemainingBP != 6000 || d.State.ObservedAt != 100 || d.State.CooldownUntil != 500 || d.State.CooldownKind != model.CooldownQuota429 {
		t.Fatalf("passive 429 must preserve snapshot and be monotonic: %+v", d)
	}
	d = model.ApplyPassiveSignal(s, 2, 120, true, false, -1, 2000, true, 700)
	if !d.Applied || d.State.RemainingBP != 6000 || d.State.CooldownUntil != 700 || d.State.CooldownKind != model.CooldownQuota429 {
		t.Fatalf("passive 429 with higher until must advance monotonically: %+v", d)
	}

	// Passive signal-free, non-429: same gen no-op; new gen clean reset with Applied=true.
	if dNoop := model.ApplyPassiveSignal(s, 2, 120, false, false, -1, 2000, false, 0); dNoop.Applied || dNoop.State != s {
		t.Fatalf("signal-free same gen must be exact no-op: %+v", dNoop)
	}
	if dGen := model.ApplyPassiveSignal(s, 3, 120, false, false, -1, 2000, false, 0); !dGen.Applied || dGen.State != emptyState(3) {
		t.Fatalf("signal-free new gen must reset cleanly: %+v", dGen)
	}

	// Promote QUOTA_429 -> TIMEOUT preserving max(cdu, pCdu).
	if dTO := model.ApplyTimeoutCooldown(s, 2, 400); !dTO.Applied || dTO.State.CooldownKind != model.CooldownTimeout || dTO.State.CooldownUntil != 500 {
		t.Fatalf("TIMEOUT promotion must keep max until: %+v", dTO)
	}
	if dTO := model.ApplyTimeoutCooldown(s, 2, 800); !dTO.Applied || dTO.State.CooldownKind != model.CooldownTimeout || dTO.State.CooldownUntil != 800 {
		t.Fatalf("TIMEOUT promotion must accept larger until: %+v", dTO)
	}

	// Generation bump strictly monotonic.
	if dGB := model.ApplyGenerationBump(s, 2); dGB.Applied || dGB.State != s {
		t.Fatalf("equal gen bump must be no-op: %+v", dGB)
	}
	if dGB := model.ApplyGenerationBump(s, 4); !dGB.Applied || dGB.State != emptyState(4) {
		t.Fatalf("higher gen bump must reset cleanly: %+v", dGB)
	}

	// Freshness boundary: == ttlSec stays fresh; > ttlSec marks stale.
	if dF := model.EvaluateFreshness(s, 400, 300); dF.Applied || dF.State.Stale {
		t.Fatalf("now-obs == ttl must stay fresh: %+v", dF)
	}
	if dF := model.EvaluateFreshness(s, 401, 300); !dF.Applied || !dF.State.Stale || dF.State.RemainingBP != 6000 {
		t.Fatalf("now-obs > ttl must mark stale preserving remaining_bp: %+v", dF)
	}
	// Already stale returns Applied=false.
	if dF := model.EvaluateFreshness(model.QuotaState{
		HasSnapshot: true, Generation: 2, ObservedAt: 100, Stale: true, WindowStatus: model.WindowAvailable, RemainingBP: 6000,
	}, 500, 300); dF.Applied || !dF.State.Stale {
		t.Fatalf("already stale must return Applied=false: %+v", dF)
	}

	// Cooldown active boundary.
	if !model.IsCooldownActive(s, 499) {
		t.Fatal("cooldown should be active at 499 < 500")
	}
	if model.IsCooldownActive(s, 500) {
		t.Fatal("cooldown should be inactive at 500 == 500")
	}
}

func TestEnumTextAndJSONRoundTrip(t *testing.T) {
	wsCases := []struct {
		val  model.WindowStatus
		text string
	}{
		{model.WindowUnknown, "unknown"},
		{model.WindowAvailable, "available"},
		{model.WindowLow, "low"},
		{model.WindowExhausted, "exhausted"},
	}
	for _, tc := range wsCases {
		b, err := tc.val.MarshalText()
		if err != nil || string(b) != tc.text {
			t.Fatalf("WindowStatus(%d).MarshalText = (%q, %v), want %q", tc.val, b, err, tc.text)
		}
		var got model.WindowStatus
		if err := got.UnmarshalText(b); err != nil || got != tc.val {
			t.Fatalf("WindowStatus.UnmarshalText(%q) = (%d, %v), want %d", b, got, err, tc.val)
		}
		jb, err := json.Marshal(tc.val)
		if err != nil || string(jb) != `"`+tc.text+`"` {
			t.Fatalf("WindowStatus(%d) json.Marshal = (%s, %v)", tc.val, jb, err)
		}
		var jGot model.WindowStatus
		if err := json.Unmarshal(jb, &jGot); err != nil || jGot != tc.val {
			t.Fatalf("WindowStatus json.Unmarshal(%s) = (%d, %v)", jb, jGot, err)
		}
	}
	if _, err := model.WindowStatus(99).MarshalText(); err == nil {
		t.Fatal("expected error marshaling invalid WindowStatus")
	}
	var badWS model.WindowStatus
	if err := badWS.UnmarshalText([]byte("invalid")); err == nil {
		t.Fatal("expected error unmarshaling invalid WindowStatus")
	}

	cdCases := []struct {
		val  model.CooldownKind
		text string
	}{
		{model.CooldownNone, "none"},
		{model.CooldownQuota429, "quota_429"},
		{model.CooldownTimeout, "timeout"},
	}
	for _, tc := range cdCases {
		b, err := tc.val.MarshalText()
		if err != nil || string(b) != tc.text {
			t.Fatalf("CooldownKind(%d).MarshalText = (%q, %v), want %q", tc.val, b, err, tc.text)
		}
		var got model.CooldownKind
		if err := got.UnmarshalText(b); err != nil || got != tc.val {
			t.Fatalf("CooldownKind.UnmarshalText(%q) = (%d, %v), want %d", b, got, err, tc.val)
		}
		jb, err := json.Marshal(tc.val)
		if err != nil || string(jb) != `"`+tc.text+`"` {
			t.Fatalf("CooldownKind(%d) json.Marshal = (%s, %v)", tc.val, jb, err)
		}
		var jGot model.CooldownKind
		if err := json.Unmarshal(jb, &jGot); err != nil || jGot != tc.val {
			t.Fatalf("CooldownKind json.Unmarshal(%s) = (%d, %v)", jb, jGot, err)
		}
	}
	if _, err := model.CooldownKind(99).MarshalText(); err == nil {
		t.Fatal("expected error marshaling invalid CooldownKind")
	}
	var badCD model.CooldownKind
	if err := badCD.UnmarshalText([]byte("invalid")); err == nil {
		t.Fatal("expected error unmarshaling invalid CooldownKind")
	}
}
