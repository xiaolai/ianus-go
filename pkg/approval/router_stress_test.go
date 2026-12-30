package approval_test

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestPendingFilterAndIsolation(t *testing.T) {
	clk := state.NewFakeClock(time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC))
	r := approval.NewRouter(clk)
	owner := baseOwner()

	req1 := baseRequest("b-first-time")
	req1.Kind = "file_change"
	req1.CreatedAt = clk.Now()

	req2 := baseRequest("a-later-time")
	req2.ServerID = "srv-2"
	req2.Kind = "command_exec"
	clk.Advance(5 * time.Second)
	req2.CreatedAt = clk.Now()

	ch1, err := r.Register(req1, owner)
	if err != nil {
		t.Fatalf("Register 1: %v", err)
	}
	ch2, err := r.Register(req2, owner)
	if err != nil {
		t.Fatalf("Register 2: %v", err)
	}

	// Mutating caller slices after Register must not mutate stored requests.
	req1.Options[0].Label = "MUTATED"
	req1.RawPayload[0] = 'X'

	gotAll := r.ListPending("turn-1")
	if len(gotAll) != 2 || gotAll[0].ApprovalID != "b-first-time" || gotAll[1].ApprovalID != "a-later-time" {
		t.Fatalf("unexpected ListPending order: %+v", gotAll)
	}
	if gotAll[0].Options[0].Label == "MUTATED" || gotAll[0].RawPayload[0] == 'X' {
		t.Fatal("stored request mutated through caller slice")
	}

	filtered := r.Pending(approval.Filter{ServerID: "srv-2", Kind: "command_exec"})
	if len(filtered) != 1 || filtered[0].ApprovalID != "a-later-time" {
		t.Fatalf("Pending(filter) = %+v, want [a-later-time]", filtered)
	}

	snap, ok := r.Get("b-first-time")
	if !ok || snap.Kind != "file_change" {
		t.Fatalf("Get = (%+v, %v)", snap, ok)
	}

	answers := map[string]any{"nested": map[string]any{"k": "v"}}
	if err := r.Resolve("b-first-time", owner, approval.Decision{Kind: approval.DecisionAllowOnce, Answers: answers}); err != nil {
		t.Fatalf("Resolve 1: %v", err)
	}
	answers["nested"].(map[string]any)["k"] = "MUTATED"

	res1 := <-ch1
	if res1.Decision.Answers["nested"].(map[string]any)["k"] != "v" {
		t.Fatal("decision Answers mutated through caller map")
	}

	r.FailTurn("turn-1", nil)
	<-ch2
}

func TestValidationErrors(t *testing.T) {
	r := approval.NewRouter(nil)
	owner := baseOwner()

	if _, err := r.Register(approval.PendingRequest{}, owner); !errors.Is(err, approval.ErrInvalidRequest) {
		t.Fatalf("empty ID err = %v, want ErrInvalidRequest", err)
	}

	badGen := baseRequest("bad-gen")
	badGen.Generation = -1
	if _, err := r.Register(badGen, owner); !errors.Is(err, approval.ErrInvalidRequest) {
		t.Fatalf("negative gen err = %v, want ErrInvalidRequest", err)
	}

	mismatch := baseRequest("mismatch")
	mismatch.TurnID = "other-turn"
	if _, err := r.Register(mismatch, owner); !errors.Is(err, approval.ErrApprovalOwnerMismatch) {
		t.Fatalf("req/owner mismatch err = %v, want ErrApprovalOwnerMismatch", err)
	}

	ch, err := r.Register(baseRequest("valid-1"), owner)
	if err != nil {
		t.Fatalf("Register valid-1: %v", err)
	}
	if _, err := r.Register(baseRequest("valid-1"), owner); !errors.Is(err, approval.ErrInvalidRequest) {
		t.Fatalf("duplicate pending err = %v, want ErrInvalidRequest", err)
	}
	if err := r.Resolve("valid-1", owner, approval.Decision{Kind: approval.DecisionKind(99)}); !errors.Is(err, approval.ErrInvalidRequest) {
		t.Fatalf("invalid decision kind err = %v, want ErrInvalidRequest", err)
	}
	if err := r.Resolve("valid-1", owner, approval.Decision{Kind: approval.DecisionAllowOnce}); err != nil {
		t.Fatalf("Resolve valid-1: %v", err)
	}
	<-ch
}

func TestConcurrentStressRace(t *testing.T) {
	r := approval.NewRouter(nil)
	const workers = 16
	const perWorker = 50

	var resolvedCount atomic.Int64
	var failedCount atomic.Int64
	var wg sync.WaitGroup

	for w := range workers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			srvID := fmt.Sprintf("srv-%d", workerID%3)
			turnID := fmt.Sprintf("turn-%d", workerID%4)
			owner := approval.CallerOwner{
				SessionID:  "sess-stress",
				TurnID:     turnID,
				AccountID:  "acct-stress",
				Generation: 1,
				Principal:  "worker",
			}

			for i := range perWorker {
				id := fmt.Sprintf("w%d-%d", workerID, i)
				req := approval.PendingRequest{
					ApprovalID: id,
					ServerID:   srvID,
					Kind:       "tool_permission",
				}
				ch, err := r.Register(req, owner)
				if err != nil {
					t.Errorf("Register(%s): %v", id, err)
					return
				}

				var inner sync.WaitGroup
				inner.Add(3)

				// Wrong owner attempt.
				go func() {
					defer inner.Done()
					bad := owner
					bad.Principal = "intruder"
					_ = r.Resolve(id, bad, approval.Decision{Kind: approval.DecisionAllowOnce})
				}()

				// Legitimate resolve or turn/server failure race.
				go func() {
					defer inner.Done()
					switch i % 7 {
					case 0:
						r.FailTurn(turnID, nil)
					case 1:
						r.FailServer(srvID, errors.New("crash"))
					default:
						_ = r.Resolve(id, owner, approval.Decision{Kind: approval.DecisionAllowOnce})
						_ = r.Resolve(id, owner, approval.Decision{Kind: approval.DecisionDeny})
					}
				}()

				// Diagnostic reader.
				go func() {
					defer inner.Done()
					_ = r.PendingCount(turnID)
					_ = r.Pending(approval.Filter{ServerID: srvID})
				}()

				res, ok := <-ch
				if !ok {
					t.Errorf("channel %s closed without Result", id)
				} else if res.Err == nil {
					resolvedCount.Add(1)
				} else {
					failedCount.Add(1)
					if res.Decision.Kind != approval.DecisionCancel {
						t.Errorf("failed decision kind = %v, want DecisionCancel", res.Decision.Kind)
					}
				}
				inner.Wait()
			}
		}(w)
	}

	wg.Wait()
	if got := r.PendingCount(""); got != 0 {
		t.Fatalf("final PendingCount = %d, want 0", got)
	}
	if total := resolvedCount.Load() + failedCount.Load(); total != workers*perWorker {
		t.Fatalf("total outcomes = %d, want %d", total, workers*perWorker)
	}
}
