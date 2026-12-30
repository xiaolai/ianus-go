package model_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/quota/model"
)

type vectorFile struct {
	SchemaVersion int            `json:"schema_version"`
	Machines      []string       `json:"machines"`
	Counts        map[string]int `json:"counts"`
	Cases         []vectorCase   `json:"cases"`
}

type vectorCase struct {
	Machine string  `json:"machine"`
	In      []int64 `json:"in"`
	Out     []int64 `json:"out"`
}

func TestVectorsReplay(t *testing.T) {
	raw, err := os.ReadFile("../../../verification/quota/vectors.json")
	if err != nil {
		t.Fatalf("read vectors.json: %v", err)
	}
	wantSHARaw, err := os.ReadFile("../../../verification/quota/vectors.json.sha256")
	if err != nil {
		t.Fatalf("read vectors.json.sha256: %v", err)
	}
	wantFields := strings.Fields(string(wantSHARaw))
	if len(wantFields) == 0 {
		t.Fatalf("empty vectors.json.sha256")
	}
	sum := sha256.Sum256(raw)
	gotSHA := hex.EncodeToString(sum[:])
	if gotSHA != wantFields[0] {
		t.Fatalf("vectors.json sha256 = %s, want %s", gotSHA, wantFields[0])
	}

	var vf vectorFile
	if err := json.Unmarshal(raw, &vf); err != nil {
		t.Fatalf("unmarshal vectors.json: %v", err)
	}
	if vf.SchemaVersion != 1 {
		t.Fatalf("schema_version = %d, want 1", vf.SchemaVersion)
	}
	if len(vf.Cases) != 1996 {
		t.Fatalf("case count = %d, want 1996", len(vf.Cases))
	}

	machines := []string{"active", "passive", "timeout", "genbump", "freshness", "cooldown"}
	seen := make(map[string]int, len(machines))
	direct := 0
	boolDomainExcluded := 0

	for i, c := range vf.Cases {
		seen[c.Machine]++
		var ok bool
		switch c.Machine {
		case "active":
			ok = replayActive(t, i, c)
		case "passive":
			ok = replayPassive(t, i, c)
		case "timeout":
			ok = replayTimeout(t, i, c)
		case "genbump":
			ok = replayGenBump(t, i, c)
		case "freshness":
			ok = replayFreshness(t, i, c)
		case "cooldown":
			ok = replayCooldown(t, i, c)
		default:
			t.Fatalf("case %d: unknown machine %q", i, c.Machine)
		}
		if ok {
			direct++
		} else {
			boolDomainExcluded++
		}
	}

	for _, m := range machines {
		if seen[m] != vf.Counts[m] {
			t.Fatalf("machine %s count = %d, want %d", m, seen[m], vf.Counts[m])
		}
	}
	if direct+boolDomainExcluded != 1996 {
		t.Fatalf("accounted vectors = %d, want 1996", direct+boolDomainExcluded)
	}
	t.Logf("replayed %d/%d vectors (%d direct Go calls + %d bool-domain>1 sentinels type-excluded and fail-closed verified)",
		direct+boolDomainExcluded, len(vf.Cases), direct, boolDomainExcluded)
}

func b2i(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func strictBool(v int64) (bool, bool) {
	switch v {
	case 0:
		return false, true
	case 1:
		return true, true
	default:
		return false, false
	}
}

func parseState(t *testing.T, machine string, idx int, in []int64) (model.QuotaState, bool) {
	t.Helper()
	hs, ok1 := strictBool(in[0])
	st, ok2 := strictBool(in[3])
	if !ok1 || !ok2 {
		return model.QuotaState{}, false
	}
	if in[1] < 0 || in[2] < 0 || in[4] < 0 || in[6] < 0 || in[7] < 0 {
		t.Fatalf("%s case %d: unexpected negative unsigned field in=%v", machine, idx, in)
	}
	return model.QuotaState{
		HasSnapshot:   hs,
		Generation:    uint64(in[1]), //nolint:gosec // checked >= 0
		ObservedAt:    uint64(in[2]), //nolint:gosec // checked >= 0
		Stale:         st,
		WindowStatus:  model.WindowStatus(in[4]), //nolint:gosec // intentional replay including out-of-range uint8 sentinels
		RemainingBP:   in[5],
		CooldownUntil: uint64(in[6]),             //nolint:gosec // checked >= 0
		CooldownKind:  model.CooldownKind(in[7]), //nolint:gosec // intentional replay including out-of-range uint8 sentinels
	}, true
}

func encodeDecision(d model.Decision) []int64 {
	s := d.State
	return []int64{
		b2i(d.Applied),
		b2i(s.HasSnapshot),
		int64(s.Generation), //nolint:gosec // test vector values are small
		int64(s.ObservedAt), //nolint:gosec // test vector values are small
		b2i(s.Stale),
		int64(s.WindowStatus),
		s.RemainingBP,
		int64(s.CooldownUntil), //nolint:gosec // test vector values are small
		int64(s.CooldownKind),
	}
}

func safeResetRow(curGen int64) []int64 {
	g := curGen
	if g <= 0 {
		g = 1
	}
	return []int64{0, 0, g, 0, 0, int64(model.WindowUnknown), model.UnknownBP, 0, int64(model.CooldownNone)}
}

func keepRow(in []int64) []int64 {
	return []int64{0, in[0], in[1], in[2], in[3], in[4], in[5], in[6], in[7]}
}

func replayActive(t *testing.T, idx int, c vectorCase) bool {
	t.Helper()
	if len(c.In) != 14 || len(c.Out) != 9 {
		t.Fatalf("active case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	s, okState := parseState(t, "active", idx, c.In)
	if !okState {
		if !slices.Equal(c.Out, safeResetRow(c.In[1])) {
			t.Fatalf("active bool-OOR state case %d in=%v: unexpected out=%v", idx, c.In, c.Out)
		}
		return false
	}
	okFlag, ok1 := strictBool(c.In[10])
	hasVal, ok2 := strictBool(c.In[11])
	if !ok1 || !ok2 {
		if !slices.Equal(c.Out, keepRow(c.In)) {
			t.Fatalf("active bool-OOR flag case %d in=%v: unexpected out=%v", idx, c.In, c.Out)
		}
		return false
	}
	d := model.ApplyActiveProbe(s, uint64(c.In[8]), uint64(c.In[9]), okFlag, hasVal, c.In[12], c.In[13]) //nolint:gosec // test vector values are >= 0
	got := encodeDecision(d)
	if !slices.Equal(got, c.Out) {
		t.Fatalf("active case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
	return true
}

func replayPassive(t *testing.T, idx int, c vectorCase) bool {
	t.Helper()
	if len(c.In) != 16 || len(c.Out) != 9 {
		t.Fatalf("passive case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	s, okState := parseState(t, "passive", idx, c.In)
	if !okState {
		if !slices.Equal(c.Out, safeResetRow(c.In[1])) {
			t.Fatalf("passive bool-OOR state case %d in=%v: unexpected out=%v", idx, c.In, c.Out)
		}
		return false
	}
	hasSig, ok1 := strictBool(c.In[10])
	hasVal, ok2 := strictBool(c.In[11])
	hit429, ok3 := strictBool(c.In[14])
	if !ok1 || !ok2 || !ok3 {
		if !slices.Equal(c.Out, keepRow(c.In)) {
			t.Fatalf("passive bool-OOR flag case %d in=%v: unexpected out=%v", idx, c.In, c.Out)
		}
		return false
	}
	d := model.ApplyPassiveSignal(
		s,
		uint64(c.In[8]), //nolint:gosec // test vector values are >= 0
		uint64(c.In[9]), //nolint:gosec // test vector values are >= 0
		hasSig, hasVal, c.In[12], c.In[13], hit429,
		uint64(c.In[15]), //nolint:gosec // test vector values are >= 0
	)
	got := encodeDecision(d)
	if !slices.Equal(got, c.Out) {
		t.Fatalf("passive case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
	return true
}

func replayTimeout(t *testing.T, idx int, c vectorCase) bool {
	t.Helper()
	if len(c.In) != 10 || len(c.Out) != 9 {
		t.Fatalf("timeout case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	s, okState := parseState(t, "timeout", idx, c.In)
	if !okState {
		if !slices.Equal(c.Out, safeResetRow(c.In[1])) {
			t.Fatalf("timeout bool-OOR state case %d in=%v: unexpected out=%v", idx, c.In, c.Out)
		}
		return false
	}
	d := model.ApplyTimeoutCooldown(s, uint64(c.In[8]), uint64(c.In[9])) //nolint:gosec // test vector values are >= 0
	got := encodeDecision(d)
	if !slices.Equal(got, c.Out) {
		t.Fatalf("timeout case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
	return true
}

func replayGenBump(t *testing.T, idx int, c vectorCase) bool {
	t.Helper()
	if len(c.In) != 9 || len(c.Out) != 9 {
		t.Fatalf("genbump case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	s, okState := parseState(t, "genbump", idx, c.In)
	if !okState {
		if !slices.Equal(c.Out, safeResetRow(c.In[1])) {
			t.Fatalf("genbump bool-OOR state case %d in=%v: unexpected out=%v", idx, c.In, c.Out)
		}
		return false
	}
	d := model.ApplyGenerationBump(s, uint64(c.In[8])) //nolint:gosec // test vector values are >= 0
	got := encodeDecision(d)
	if !slices.Equal(got, c.Out) {
		t.Fatalf("genbump case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
	return true
}

func replayFreshness(t *testing.T, idx int, c vectorCase) bool {
	t.Helper()
	if len(c.In) != 10 || len(c.Out) != 9 {
		t.Fatalf("freshness case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	s, okState := parseState(t, "freshness", idx, c.In)
	if !okState {
		if !slices.Equal(c.Out, safeResetRow(c.In[1])) {
			t.Fatalf("freshness bool-OOR state case %d in=%v: unexpected out=%v", idx, c.In, c.Out)
		}
		return false
	}
	d := model.EvaluateFreshness(s, uint64(c.In[8]), uint64(c.In[9])) //nolint:gosec // test vector values are >= 0
	got := encodeDecision(d)
	if !slices.Equal(got, c.Out) {
		t.Fatalf("freshness case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
	return true
}

func replayCooldown(t *testing.T, idx int, c vectorCase) bool {
	t.Helper()
	if len(c.In) != 9 || len(c.Out) != 1 {
		t.Fatalf("cooldown case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	s, okState := parseState(t, "cooldown", idx, c.In)
	if !okState {
		if !slices.Equal(c.Out, []int64{0}) {
			t.Fatalf("cooldown bool-OOR state case %d in=%v: unexpected out=%v", idx, c.In, c.Out)
		}
		return false
	}
	got := []int64{b2i(model.IsCooldownActive(s, uint64(c.In[8])))} //nolint:gosec // test vector values are >= 0
	if !slices.Equal(got, c.Out) {
		t.Fatalf("cooldown case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
	return true
}
