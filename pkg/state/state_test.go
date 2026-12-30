package state_test

import (
	"encoding/json"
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

func TestEnumString(t *testing.T) {
	serverCases := map[state.ServerState]string{
		state.ServerStarting:   "starting",
		state.ServerReady:      "ready",
		state.ServerDegraded:   "degraded",
		state.ServerRestarting: "restarting",
		state.ServerStopped:    "stopped",
		state.ServerState(99):  "ServerState(99)",
	}
	for k, want := range serverCases {
		if got := k.String(); got != want {
			t.Errorf("ServerState(%d).String() = %q, want %q", k, got, want)
		}
	}

	sessionCases := map[state.SessionState]string{
		state.SessionActive:    "active",
		state.SessionDetached:  "detached",
		state.SessionResuming:  "resuming",
		state.SessionClosed:    "closed",
		state.SessionState(99): "SessionState(99)",
	}
	for k, want := range sessionCases {
		if got := k.String(); got != want {
			t.Errorf("SessionState(%d).String() = %q, want %q", k, got, want)
		}
	}

	turnCases := map[state.TurnState]string{
		state.TurnRunning:          "running",
		state.TurnAwaitingApproval: "awaiting_approval",
		state.TurnInterrupting:     "interrupting",
		state.TurnCompleted:        "completed",
		state.TurnFailed:           "failed",
		state.TurnCancelled:        "cancelled",
		state.TurnLost:             "lost",
		state.TurnState(99):        "TurnState(99)",
	}
	for k, want := range turnCases {
		if got := k.String(); got != want {
			t.Errorf("TurnState(%d).String() = %q, want %q", k, got, want)
		}
	}

	modeCases := map[state.IsolationMode]string{
		state.IsolationIsolated: "isolated",
		state.IsolationNative:   "native",
		state.IsolationMode(99): "IsolationMode(99)",
	}
	for k, want := range modeCases {
		if got := k.String(); got != want {
			t.Errorf("IsolationMode(%d).String() = %q, want %q", k, got, want)
		}
	}

	authCases := map[state.AuthState]string{
		state.AuthUnknown:    "unknown",
		state.AuthLoggedIn:   "logged_in",
		state.AuthExpired:    "expired",
		state.AuthUnverified: "unverified",
		state.AuthLoggedOut:  "logged_out",
		state.AuthState(99):  "AuthState(99)",
	}
	for k, want := range authCases {
		if got := k.String(); got != want {
			t.Errorf("AuthState(%d).String() = %q, want %q", k, got, want)
		}
	}
}

func checkEnumCodec[T ~uint8](
	t *testing.T,
	name string,
	values []T,
	invalidVal T,
	marshalText func(T) ([]byte, error),
	unmarshalText func(*T, []byte) error,
	unmarshalJSON func(*T, []byte) error,
) {
	t.Helper()
	for _, v := range values {
		txt, err := marshalText(v)
		if err != nil {
			t.Fatalf("%s(%d).MarshalText err: %v", name, v, err)
		}
		var gotText T
		if err := unmarshalText(&gotText, txt); err != nil {
			t.Fatalf("%s.UnmarshalText(%q) err: %v", name, txt, err)
		}
		if gotText != v {
			t.Fatalf("%s.UnmarshalText(%q) = %d, want %d", name, txt, gotText, v)
		}

		jBytes, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("%s(%d) json.Marshal err: %v", name, v, err)
		}
		wantJSON := `"` + string(txt) + `"`
		if string(jBytes) != wantJSON {
			t.Fatalf("%s(%d) json.Marshal = %s, want %s", name, v, jBytes, wantJSON)
		}

		var gotFromStr T
		if err := json.Unmarshal(jBytes, &gotFromStr); err != nil {
			t.Fatalf("%s json.Unmarshal(%s) err: %v", name, jBytes, err)
		}
		if gotFromStr != v {
			t.Fatalf("%s json.Unmarshal(%s) = %d, want %d", name, jBytes, gotFromStr, v)
		}

		legacyInt, _ := json.Marshal(uint8(v))
		var gotFromInt T
		if err := unmarshalJSON(&gotFromInt, legacyInt); err != nil {
			t.Fatalf("%s UnmarshalJSON(%s) err: %v", name, legacyInt, err)
		}
		if gotFromInt != v {
			t.Fatalf("%s UnmarshalJSON(%s) = %d, want %d", name, legacyInt, gotFromInt, v)
		}
	}

	if _, err := marshalText(invalidVal); err == nil {
		t.Fatalf("%s(%d).MarshalText expected error", name, invalidVal)
	}
	var dst T
	if err := unmarshalText(&dst, []byte("bogus_enum")); err == nil {
		t.Fatalf("%s.UnmarshalText(bogus) expected error", name)
	}
	for _, badJSON := range []string{`"bogus"`, `"0"`, `-1`, `99`, `1.5`, `true`, `{}`} {
		if err := unmarshalJSON(&dst, []byte(badJSON)); err == nil {
			t.Fatalf("%s.UnmarshalJSON(%s) expected error", name, badJSON)
		}
	}
}

func TestEnumTextAndJSONRoundTrip(t *testing.T) {
	checkEnumCodec(t, "ServerState",
		[]state.ServerState{state.ServerStarting, state.ServerReady, state.ServerDegraded, state.ServerRestarting, state.ServerStopped},
		state.ServerState(99),
		func(v state.ServerState) ([]byte, error) { return v.MarshalText() },
		func(p *state.ServerState, b []byte) error { return p.UnmarshalText(b) },
		func(p *state.ServerState, b []byte) error { return p.UnmarshalJSON(b) },
	)
	checkEnumCodec(t, "SessionState",
		[]state.SessionState{state.SessionActive, state.SessionDetached, state.SessionResuming, state.SessionClosed},
		state.SessionState(99),
		func(v state.SessionState) ([]byte, error) { return v.MarshalText() },
		func(p *state.SessionState, b []byte) error { return p.UnmarshalText(b) },
		func(p *state.SessionState, b []byte) error { return p.UnmarshalJSON(b) },
	)
	checkEnumCodec(t, "TurnState",
		[]state.TurnState{state.TurnRunning, state.TurnAwaitingApproval, state.TurnInterrupting, state.TurnCompleted, state.TurnFailed, state.TurnCancelled, state.TurnLost},
		state.TurnState(99),
		func(v state.TurnState) ([]byte, error) { return v.MarshalText() },
		func(p *state.TurnState, b []byte) error { return p.UnmarshalText(b) },
		func(p *state.TurnState, b []byte) error { return p.UnmarshalJSON(b) },
	)
	checkEnumCodec(t, "IsolationMode",
		[]state.IsolationMode{state.IsolationIsolated, state.IsolationNative},
		state.IsolationMode(99),
		func(v state.IsolationMode) ([]byte, error) { return v.MarshalText() },
		func(p *state.IsolationMode, b []byte) error { return p.UnmarshalText(b) },
		func(p *state.IsolationMode, b []byte) error { return p.UnmarshalJSON(b) },
	)
	checkEnumCodec(t, "AuthState",
		[]state.AuthState{state.AuthUnknown, state.AuthLoggedIn, state.AuthExpired, state.AuthUnverified, state.AuthLoggedOut},
		state.AuthState(99),
		func(v state.AuthState) ([]byte, error) { return v.MarshalText() },
		func(p *state.AuthState, b []byte) error { return p.UnmarshalText(b) },
		func(p *state.AuthState, b []byte) error { return p.UnmarshalJSON(b) },
	)
}
