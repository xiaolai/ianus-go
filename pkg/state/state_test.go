package state_test

import (
	"math"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestTurnStateIsTerminal(t *testing.T) {
	cases := []struct {
		st   state.TurnState
		want bool
	}{
		{state.TurnRunning, false},
		{state.TurnAwaitingApproval, false},
		{state.TurnInterrupting, false},
		{state.TurnCompleted, true},
		{state.TurnFailed, true},
		{state.TurnCancelled, true},
		{state.TurnLost, true},
		{state.TurnState(99), false},
	}
	for _, tc := range cases {
		if got := tc.st.IsTerminal(); got != tc.want {
			t.Errorf("TurnState(%d).IsTerminal() = %v, want %v", tc.st, got, tc.want)
		}
	}
}

func TestCheckRequestDigest(t *testing.T) {
	var d1, d2 [32]byte
	d1[0] = 0xAA
	d2[0] = 0xBB

	if got := state.CheckRequestDigest(d1, false, d2); got != state.DedupAcceptNew {
		t.Fatalf("missing existing digest: got %v, want DedupAcceptNew", got)
	}
	if got := state.CheckRequestDigest(d1, true, d1); got != state.DedupReturnExisting {
		t.Fatalf("matching digest: got %v, want DedupReturnExisting", got)
	}
	if got := state.CheckRequestDigest(d1, true, d2); got != state.DedupRejectConflict {
		t.Fatalf("conflicting digest: got %v, want DedupRejectConflict", got)
	}

	k1 := state.TurnRequestKey{Principal: "p1", SessionID: "s1", RequestID: "r1"}
	k2 := state.TurnRequestKey{Principal: "p2", SessionID: "s1", RequestID: "r1"}
	if k1 == k2 {
		t.Fatalf("TurnRequestKey must distinguish principal")
	}
}

func TestBackoffPolicyDelay(t *testing.T) {
	var def state.BackoffPolicy
	cases := []struct {
		attempt uint64
		want    time.Duration
	}{
		{0, 500 * time.Millisecond},
		{1, 1 * time.Second},
		{2, 2 * time.Second},
		{5, 16 * time.Second},
		{6, 30 * time.Second},
		{100, 30 * time.Second},
		{math.MaxUint64, 30 * time.Second},
	}
	for _, tc := range cases {
		if got := def.Delay(tc.attempt); got != tc.want {
			t.Errorf("default Delay(%d) = %v, want %v", tc.attempt, got, tc.want)
		}
	}

	custom := state.BackoffPolicy{Base: 100 * time.Millisecond, Max: 500 * time.Millisecond, MaxAttempts: 4}
	if got := custom.Delay(0); got != 100*time.Millisecond {
		t.Errorf("custom Delay(0) = %v, want 100ms", got)
	}
	if got := custom.Delay(3); got != 500*time.Millisecond {
		t.Errorf("custom Delay(3) = %v, want 500ms", got)
	}

	inverted := state.BackoffPolicy{Base: 2 * time.Second, Max: 1 * time.Second}
	if got := inverted.Delay(0); got != 1*time.Second {
		t.Errorf("inverted Delay(0) = %v, want 1s", got)
	}
}
