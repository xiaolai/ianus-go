package approval_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/state"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func baseOwner() approval.CallerOwner {
	return approval.CallerOwner{
		SessionID:  "sess-1",
		TurnID:     "turn-1",
		AccountID:  "acct-1",
		Generation: 3,
		Principal:  "caesar",
	}
}

func baseRequest(id string) approval.PendingRequest {
	return approval.PendingRequest{
		ApprovalID:      id,
		ServerID:        "srv-1",
		SessionID:       "sess-1",
		TurnID:          "turn-1",
		AccountID:       "acct-1",
		Generation:      3,
		NativeRequestID: "native-" + id,
		Kind:            "command_exec",
		Summary:         "run command " + id,
		Options: []approval.ApprovalOption{
			{OptionID: "allow_once", Label: "Allow once", Kind: "allow_once"},
			{OptionID: "deny", Label: "Deny", Kind: "reject_once"},
		},
		RawPayload: json.RawMessage(`{"cmd":"echo hi"}`),
	}
}

func TestParallelApprovalsOutOfOrder(t *testing.T) {
	clk := state.NewFakeClock(time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC))
	r := approval.NewRouter(clk)
	owner := baseOwner()

	ids := []string{"ap-1", "ap-2", "ap-3"}
	channels := make(map[string]<-chan approval.Result, len(ids))
	for _, id := range ids {
		clk.Advance(time.Second)
		ch, err := r.Register(baseRequest(id), owner)
		if err != nil {
			t.Fatalf("Register(%s): %v", id, err)
		}
		channels[id] = ch
	}

	if got := r.PendingCount("turn-1"); got != 3 {
		t.Fatalf("PendingCount = %d, want 3", got)
	}

	// Resolve out-of-order: ap-3, ap-1, ap-2.
	order := []struct {
		id  string
		dec approval.Decision
	}{
		{"ap-3", approval.Decision{Kind: approval.DecisionDeny, OptionID: "deny", Reason: "no", Actor: "caesar"}},
		{"ap-1", approval.Decision{Kind: approval.DecisionAllowOnce, OptionID: "allow_once", Actor: "caesar"}},
		{"ap-2", approval.Decision{Kind: approval.DecisionAllowSession, OptionID: "allow_session", Answers: map[string]any{"scope": "cwd"}}},
	}

	for i, step := range order {
		if err := r.Resolve(step.id, owner, step.dec); err != nil {
			t.Fatalf("Resolve(%s): %v", step.id, err)
		}
		wantLeft := len(order) - i - 1
		if got := r.PendingCount("turn-1"); got != wantLeft {
			t.Fatalf("after Resolve(%s), PendingCount = %d, want %d", step.id, got, wantLeft)
		}

		res, ok := <-channels[step.id]
		if !ok {
			t.Fatalf("channel %s closed before delivering result", step.id)
		}
		if res.Err != nil {
			t.Fatalf("result %s err = %v, want nil", step.id, res.Err)
		}
		if res.Decision.Kind != step.dec.Kind || res.Decision.OptionID != step.dec.OptionID {
			t.Fatalf("result %s decision = %+v, want %+v", step.id, res.Decision, step.dec)
		}
		if _, open := <-channels[step.id]; open {
			t.Fatalf("channel %s not closed after delivery", step.id)
		}
	}
}

func TestWrongOwnerRejectedTicketRemainsPending(t *testing.T) {
	r := approval.NewRouter(nil)
	owner := baseOwner()
	ch, err := r.Register(baseRequest("ap-1"), owner)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	wrongOwners := []struct {
		name  string
		owner approval.CallerOwner
		dec   approval.Decision
	}{
		{"session", approval.CallerOwner{SessionID: "sess-other", TurnID: "turn-1", AccountID: "acct-1", Generation: 3, Principal: "caesar"}, approval.Decision{Kind: approval.DecisionAllowOnce}},
		{"turn", approval.CallerOwner{SessionID: "sess-1", TurnID: "turn-other", AccountID: "acct-1", Generation: 3, Principal: "caesar"}, approval.Decision{Kind: approval.DecisionAllowOnce}},
		{"account", approval.CallerOwner{SessionID: "sess-1", TurnID: "turn-1", AccountID: "acct-other", Generation: 3, Principal: "caesar"}, approval.Decision{Kind: approval.DecisionAllowOnce}},
		{"generation", approval.CallerOwner{SessionID: "sess-1", TurnID: "turn-1", AccountID: "acct-1", Generation: 4, Principal: "caesar"}, approval.Decision{Kind: approval.DecisionAllowOnce}},
		{"principal", approval.CallerOwner{SessionID: "sess-1", TurnID: "turn-1", AccountID: "acct-1", Generation: 3, Principal: "mallory"}, approval.Decision{Kind: approval.DecisionAllowOnce}},
		{"actor", owner, approval.Decision{Kind: approval.DecisionAllowOnce, Actor: "mallory"}},
	}

	for _, tc := range wrongOwners {
		if err := r.Resolve("ap-1", tc.owner, tc.dec); !errors.Is(err, approval.ErrApprovalOwnerMismatch) {
			t.Fatalf("%s: Resolve err = %v, want ErrApprovalOwnerMismatch", tc.name, err)
		}
	}

	if got := r.PendingCount("turn-1"); got != 1 {
		t.Fatalf("PendingCount = %d, want 1 (ticket must stay pending)", got)
	}
	select {
	case res := <-ch:
		t.Fatalf("waiter unblocked unexpectedly: %+v", res)
	default:
	}

	// Legitimate owner can still resolve.
	if err := r.Resolve("ap-1", owner, approval.Decision{Kind: approval.DecisionDeny, Actor: "caesar"}); err != nil {
		t.Fatalf("legitimate Resolve failed: %v", err)
	}
	res := <-ch
	if res.Err != nil || res.Decision.Kind != approval.DecisionDeny {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestDuplicateResolveRejectedFirstWins(t *testing.T) {
	r := approval.NewRouter(nil)
	owner := baseOwner()
	ch, err := r.Register(baseRequest("ap-dup"), owner)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	if err := r.Resolve("ap-dup", owner, approval.Decision{Kind: approval.DecisionDeny, Reason: "first"}); err != nil {
		t.Fatalf("first Resolve: %v", err)
	}
	if err := r.Resolve("ap-dup", owner, approval.Decision{Kind: approval.DecisionAllowOnce, Reason: "second"}); !errors.Is(err, approval.ErrApprovalAlreadyResolved) {
		t.Fatalf("second Resolve err = %v, want ErrApprovalAlreadyResolved", err)
	}

	res := <-ch
	if res.Err != nil || res.Decision.Kind != approval.DecisionDeny || res.Decision.Reason != "first" {
		t.Fatalf("first decision did not win: %+v", res)
	}

	// Re-registering same ID fails closed.
	if _, err := r.Register(baseRequest("ap-dup"), owner); !errors.Is(err, approval.ErrApprovalAlreadyResolved) {
		t.Fatalf("re-Register err = %v, want ErrApprovalAlreadyResolved", err)
	}

	// Unknown ID fails with ErrApprovalNotFound.
	if err := r.Resolve("missing", owner, approval.Decision{Kind: approval.DecisionDeny}); !errors.Is(err, approval.ErrApprovalNotFound) {
		t.Fatalf("Resolve(missing) err = %v, want ErrApprovalNotFound", err)
	}
}

func TestFailServerUnblocksMatchingImmediately(t *testing.T) {
	r := approval.NewRouter(nil)
	owner := baseOwner()

	req1 := baseRequest("s1-a")
	req1.ServerID = "srv-1"
	ch1, err := r.Register(req1, owner)
	if err != nil {
		t.Fatalf("Register 1: %v", err)
	}

	req2 := baseRequest("s1-b")
	req2.ServerID = "srv-1"
	req2.TurnID = "turn-2"
	owner2 := owner
	owner2.TurnID = "turn-2"
	ch2, err := r.Register(req2, owner2)
	if err != nil {
		t.Fatalf("Register 2: %v", err)
	}

	req3 := baseRequest("s2-a")
	req3.ServerID = "srv-2"
	req3.TurnID = "turn-3"
	owner3 := owner
	owner3.TurnID = "turn-3"
	ch3, err := r.Register(req3, owner3)
	if err != nil {
		t.Fatalf("Register 3: %v", err)
	}

	cause := errors.New("eof on stdio")
	if n := r.FailServer("srv-1", cause); n != 2 {
		t.Fatalf("FailServer(srv-1) = %d, want 2", n)
	}

	for _, ch := range []<-chan approval.Result{ch1, ch2} {
		select {
		case res, ok := <-ch:
			if !ok {
				t.Fatal("channel closed without result")
			}
			if !errors.Is(res.Err, approval.ErrServerLost) || !errors.Is(res.Err, cause) {
				t.Fatalf("res.Err = %v, want ErrServerLost wrapping cause", res.Err)
			}
			if res.Decision.Kind != approval.DecisionCancel {
				t.Fatalf("res.Decision.Kind = %v, want DecisionCancel (zero silent approve)", res.Decision.Kind)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for FailServer unblock")
		}
	}

	// Subsequent Resolve on failed ticket returns ErrApprovalAlreadyResolved.
	if err := r.Resolve("s1-a", owner, approval.Decision{Kind: approval.DecisionAllowOnce}); !errors.Is(err, approval.ErrApprovalAlreadyResolved) {
		t.Fatalf("Resolve after FailServer err = %v, want ErrApprovalAlreadyResolved", err)
	}

	// srv-2 remains pending and unaffected.
	if got := r.PendingCount(""); got != 1 {
		t.Fatalf("PendingCount(\"\") = %d, want 1", got)
	}
	if err := r.Resolve("s2-a", owner3, approval.Decision{Kind: approval.DecisionAllowOnce}); err != nil {
		t.Fatalf("Resolve(s2-a): %v", err)
	}
	if res := <-ch3; res.Err != nil || res.Decision.Kind != approval.DecisionAllowOnce {
		t.Fatalf("srv-2 result = %+v", res)
	}
}

func TestFailTurnAndContextCancelCleanup(t *testing.T) {
	r := approval.NewRouter(nil)
	owner1 := baseOwner()
	owner2 := baseOwner()
	owner2.TurnID = "turn-2"

	ch1, err := r.Register(baseRequest("t1-a"), owner1)
	if err != nil {
		t.Fatalf("Register t1-a: %v", err)
	}
	req2 := baseRequest("t2-a")
	req2.TurnID = "turn-2"
	ch2, err := r.Register(req2, owner2)
	if err != nil {
		t.Fatalf("Register t2-a: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-ch1:
		case <-ctx.Done():
			r.FailTurn("turn-1", ctx.Err())
		}
	}()

	cancel()
	wg.Wait()

	res, ok := <-ch1
	if !ok {
		t.Fatal("ch1 closed without FailTurn result")
	}
	if !errors.Is(res.Err, approval.ErrTurnCancelled) || !errors.Is(res.Err, context.Canceled) {
		t.Fatalf("res.Err = %v, want ErrTurnCancelled wrapping context.Canceled", res.Err)
	}
	if res.Decision.Kind != approval.DecisionCancel {
		t.Fatalf("Decision.Kind = %v, want DecisionCancel", res.Decision.Kind)
	}

	// turn-2 remains pending.
	if got := r.PendingCount("turn-2"); got != 1 {
		t.Fatalf("PendingCount(turn-2) = %d, want 1", got)
	}
	if n := r.FailTurn("turn-2", nil); n != 1 {
		t.Fatalf("FailTurn(turn-2) = %d, want 1", n)
	}
	res2 := <-ch2
	if !errors.Is(res2.Err, approval.ErrTurnCancelled) {
		t.Fatalf("res2.Err = %v, want ErrTurnCancelled", res2.Err)
	}
}

func TestPendingReturnsNonNilEmptySlice(t *testing.T) {
	r := approval.NewRouter(nil)
	got := r.Pending(approval.Filter{})
	if got == nil || len(got) != 0 {
		t.Fatalf("Pending() on empty router = %#v, want non-nil empty slice", got)
	}
	if listed := r.ListPending(""); listed == nil || len(listed) != 0 {
		t.Fatalf("ListPending(\"\") on empty router = %#v, want non-nil empty slice", listed)
	}
}
