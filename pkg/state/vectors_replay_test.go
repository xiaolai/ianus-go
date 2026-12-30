package state_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/state"
)

type vectorFile struct {
	SchemaVersion int            `json:"schema_version"`
	Machines      []string       `json:"machines"`
	Counts        map[string]int `json:"counts"`
	Cases         []vectorCase   `json:"cases"`
}

type vectorCase struct {
	Machine string   `json:"machine"`
	In      []uint64 `json:"in"`
	Out     []uint64 `json:"out"`
}

func TestVectorsReplay(t *testing.T) {
	raw, err := os.ReadFile("../../verification/state/vectors.json")
	if err != nil {
		t.Fatalf("read vectors.json: %v", err)
	}
	wantSHARaw, err := os.ReadFile("../../verification/state/vectors.json.sha256")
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
	if len(vf.Cases) != 1401 {
		t.Fatalf("case count = %d, want 1401", len(vf.Cases))
	}

	seen := make(map[string]int, 5)
	direct := 0
	boolDomainExcluded := 0

	for i, c := range vf.Cases {
		seen[c.Machine]++
		switch c.Machine {
		case "server":
			replayServer(t, i, c)
			direct++
		case "session":
			if replaySession(t, i, c) {
				direct++
			} else {
				boolDomainExcluded++
			}
		case "turn":
			if replayTurn(t, i, c) {
				direct++
			} else {
				boolDomainExcluded++
			}
		case "dedup":
			if replayDedup(t, i, c) {
				direct++
			} else {
				boolDomainExcluded++
			}
		case "account":
			if replayAccount(t, i, c) {
				direct++
			} else {
				boolDomainExcluded++
			}
		default:
			t.Fatalf("case %d: unknown machine %q", i, c.Machine)
		}
	}

	for _, m := range []string{"server", "session", "turn", "dedup", "account"} {
		if seen[m] != vf.Counts[m] {
			t.Fatalf("machine %s count = %d, want %d", m, seen[m], vf.Counts[m])
		}
	}
	if direct+boolDomainExcluded != 1401 {
		t.Fatalf("accounted vectors = %d, want 1401", direct+boolDomainExcluded)
	}
	t.Logf("replayed %d/%d vectors (%d direct Go calls + %d bool-domain>1 sentinels type-excluded and fail-closed verified)",
		direct+boolDomainExcluded, len(vf.Cases), direct, boolDomainExcluded)
}

func b2u(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func strictBool(v uint64) (bool, bool) {
	switch v {
	case 0:
		return false, true
	case 1:
		return true, true
	default:
		return false, false
	}
}

func replayServer(t *testing.T, idx int, c vectorCase) {
	t.Helper()
	if len(c.In) != 4 || len(c.Out) != 5 {
		t.Fatalf("server case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	d := state.StepServer(state.ServerInput{
		Current:     state.ServerState(c.In[0]), //nolint:gosec // intentional replay including out-of-range uint8 sentinels
		Event:       state.ServerEvent(c.In[1]), //nolint:gosec // intentional replay including out-of-range uint8 sentinels
		Attempts:    c.In[2],
		MaxAttempts: c.In[3],
	})
	got := []uint64{b2u(d.Valid), uint64(d.NextState), b2u(d.DetachSessions), b2u(d.ReplayTurns), uint64(d.AttemptOp)}
	if !slices.Equal(got, c.Out) {
		t.Fatalf("server case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
}

func replaySession(t *testing.T, idx int, c vectorCase) bool {
	t.Helper()
	if len(c.In) != 5 || len(c.Out) != 3 {
		t.Fatalf("session case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	gm, ok1 := strictBool(c.In[2])
	nc, ok2 := strictBool(c.In[3])
	q, ok3 := strictBool(c.In[4])
	if !ok1 || !ok2 || !ok3 {
		want := []uint64{0, uint64(state.SessionClosed), 0}
		if !slices.Equal(c.Out, want) {
			t.Fatalf("session bool-OOR case %d in=%v: unexpected sentinel out=%v", idx, c.In, c.Out)
		}
		return false
	}
	d := state.StepSession(state.SessionInput{
		Current:        state.SessionState(c.In[0]), //nolint:gosec // intentional replay including out-of-range uint8 sentinels
		Event:          state.SessionEvent(c.In[1]), //nolint:gosec // intentional replay including out-of-range uint8 sentinels
		GenMatch:       gm,
		NativeConflict: nc,
		Quarantined:    q,
	})
	got := []uint64{b2u(d.Valid), uint64(d.NextState), b2u(d.Fenced)}
	if !slices.Equal(got, c.Out) {
		t.Fatalf("session case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
	return true
}

func replayTurn(t *testing.T, idx int, c vectorCase) bool {
	t.Helper()
	if len(c.In) != 4 || len(c.Out) != 5 {
		t.Fatalf("turn case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	committed, ok1 := strictBool(c.In[2])
	pending, ok2 := strictBool(c.In[3])
	if !ok1 || !ok2 {
		want := []uint64{0, uint64(state.TurnLost), 1, 0, 1}
		if !slices.Equal(c.Out, want) {
			t.Fatalf("turn bool-OOR case %d in=%v: unexpected sentinel out=%v", idx, c.In, c.Out)
		}
		return false
	}
	d := state.StepTurn(state.TurnInput{
		Current:          state.TurnState(c.In[0]), //nolint:gosec // intentional replay including out-of-range uint8 sentinels
		Event:            state.TurnEvent(c.In[1]), //nolint:gosec // intentional replay including out-of-range uint8 sentinels
		Committed:        committed,
		PendingApprovals: pending,
	})
	got := []uint64{b2u(d.Valid), uint64(d.NextState), b2u(d.NextCommitted), b2u(d.ReplayAllowed), b2u(d.FailApprovals)}
	if !slices.Equal(got, c.Out) {
		t.Fatalf("turn case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
	return true
}

func replayDedup(t *testing.T, idx int, c vectorCase) bool {
	t.Helper()
	if len(c.In) != 2 || len(c.Out) != 1 {
		t.Fatalf("dedup case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	exists, ok1 := strictBool(c.In[0])
	digestMatch, ok2 := strictBool(c.In[1])
	if !ok1 || !ok2 {
		want := []uint64{uint64(state.DedupRejectConflict)}
		if !slices.Equal(c.Out, want) {
			t.Fatalf("dedup bool-OOR case %d in=%v: unexpected sentinel out=%v", idx, c.In, c.Out)
		}
		return false
	}
	got := []uint64{uint64(state.CheckTurnDedup(exists, digestMatch))}
	if !slices.Equal(got, c.Out) {
		t.Fatalf("dedup case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
	return true
}

func replayAccount(t *testing.T, idx int, c vectorCase) bool {
	t.Helper()
	if len(c.In) != 6 || len(c.Out) != 2 {
		t.Fatalf("account case %d: bad arity in=%v out=%v", idx, c.In, c.Out)
	}
	q, ok1 := strictBool(c.In[2])
	gm, ok2 := strictBool(c.In[3])
	po, ok3 := strictBool(c.In[4])
	ns, ok4 := strictBool(c.In[5])
	if !ok1 || !ok2 || !ok3 || !ok4 {
		want := []uint64{0, uint64(state.AdmitInvalidInput)}
		if !slices.Equal(c.Out, want) {
			t.Fatalf("account bool-OOR case %d in=%v: unexpected sentinel out=%v", idx, c.In, c.Out)
		}
		return false
	}
	d := state.AdmitAccount(state.AccountAdmitInput{
		Mode:            state.IsolationMode(c.In[0]), //nolint:gosec // intentional replay including out-of-range uint8 sentinels
		AuthState:       state.AuthState(c.In[1]),     //nolint:gosec // intentional replay including out-of-range uint8 sentinels
		Quarantined:     q,
		GenMatch:        gm,
		PathOverlap:     po,
		NativeSlotTaken: ns,
	})
	got := []uint64{b2u(d.Allowed), uint64(d.Reason)}
	if !slices.Equal(got, c.Out) {
		t.Fatalf("account case %d in=%v: got %v, want %v", idx, c.In, got, c.Out)
	}
	return true
}
