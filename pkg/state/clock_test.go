package state_test

import (
	"sync"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestFakeClockAdvanceAndMonotonicity(t *testing.T) {
	start := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)
	clk := state.NewFakeClock(start)

	if got := clk.Now(); !got.Equal(start) {
		t.Fatalf("Now() = %v, want %v", got, start)
	}

	clk.Advance(5 * time.Hour)
	want := start.Add(5 * time.Hour)
	if got := clk.Now(); !got.Equal(want) {
		t.Fatalf("Now() after Advance(5h) = %v, want %v", got, want)
	}

	clk.Advance(-1 * time.Hour)
	if got := clk.Now(); !got.Equal(want) {
		t.Fatalf("Now() after negative Advance = %v, want unchanged %v", got, want)
	}
}

func TestFakeClockConcurrentAccess(t *testing.T) {
	clk := state.NewFakeClock(time.Unix(0, 0))
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				clk.Advance(time.Millisecond)
			}
		}()
		go func() {
			defer wg.Done()
			var prev time.Time
			for j := 0; j < 100; j++ {
				cur := clk.Now()
				if cur.Before(prev) {
					t.Errorf("clock went backwards: %v < %v", cur, prev)
				}
				prev = cur
			}
		}()
	}
	wg.Wait()
	want := time.Unix(0, 0).Add(16 * 100 * time.Millisecond)
	if got := clk.Now(); !got.Equal(want) {
		t.Fatalf("final Now() = %v, want %v", got, want)
	}
}
