package activity_test

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
)

func TestFilterMatching(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	eL0 := activity.Envelope{
		Seq: 1, TS: ts, ServerID: "srv1", SessionID: "s1", TurnID: "t1", AccountID: "a1",
		Level: activity.LevelL0, Kind: activity.KindTurnStarted,
	}
	eL1 := activity.Envelope{
		Seq: 2, TS: ts, ServerID: "srv1", SessionID: "s1", TurnID: "t1", AccountID: "a1",
		Level: activity.LevelL1, Kind: activity.KindMessageDelta,
	}
	eL2 := activity.Envelope{
		Seq: 3, TS: ts, ServerID: "srv1", SessionID: "s1", TurnID: "t1", AccountID: "a1",
		Level: activity.LevelL2, Kind: activity.KindRawFrame,
	}

	// Zero-value Filter matches LevelL0 only.
	var f0 activity.Filter
	if !f0.Match(eL0) || f0.Match(eL1) || f0.Match(eL2) {
		t.Fatalf("zero Filter should match only L0")
	}

	fAll := activity.FilterAll()
	if !fAll.Match(eL0) || !fAll.Match(eL1) || !fAll.Match(eL2) {
		t.Fatalf("FilterAll should match L0, L1, L2")
	}

	// Scope fields and Kinds.
	tests := []struct {
		name string
		f    activity.Filter
		want bool
	}{
		{"match_all_fields", activity.Filter{ServerID: "srv1", SessionID: "s1", TurnID: "t1", AccountID: "a1", MaxLevel: activity.LevelL1, Kinds: []activity.Kind{activity.KindMessageDelta}}, true},
		{"wrong_server", activity.Filter{ServerID: "srv2", MaxLevel: activity.LevelL2}, false},
		{"wrong_session", activity.Filter{SessionID: "s2", MaxLevel: activity.LevelL2}, false},
		{"wrong_turn", activity.Filter{TurnID: "t2", MaxLevel: activity.LevelL2}, false},
		{"wrong_account", activity.Filter{AccountID: "a2", MaxLevel: activity.LevelL2}, false},
		{"wrong_kind", activity.Filter{MaxLevel: activity.LevelL2, Kinds: []activity.Kind{activity.KindToolStarted}}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.f.Match(eL1); got != tc.want {
				t.Fatalf("Match = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBusPreRedactionAndMonotonicSeq(t *testing.T) {
	secret := strings.Join([]string{"deepseek", "live", "custom", "xyz987"}, "_")
	redactor := activity.NewRedactor(secret)
	bus := activity.NewBus(activity.BusConfig{BufferSize: 16, Redactor: redactor})
	defer bus.Close()

	sub := bus.Subscribe(activity.FilterAll(), 0)
	defer sub.Close()

	bus.Publish(activity.Envelope{
		Level: activity.LevelL2,
		Kind:  activity.Kind("raw." + secret),
		Raw:   json.RawMessage(`{"auth":"` + secret + `"}`),
	})
	// Caller-committed journal seq (> lastSeq) is preserved.
	bus.Publish(activity.Envelope{
		Seq:   10,
		Level: activity.LevelL1,
		Kind:  activity.KindMessageDelta,
	})
	// Non-monotonic caller seq is bumped strictly above lastSeq.
	bus.Publish(activity.Envelope{
		Seq:   5,
		Level: activity.LevelL1,
		Kind:  activity.KindTurnCompleted,
	})

	e1 := <-sub.Events()
	e2 := <-sub.Events()
	e3 := <-sub.Events()

	if e1.Seq != 1 || e2.Seq != 10 || e3.Seq != 11 {
		t.Fatalf("unexpected monotonic seqs: %d, %d, %d", e1.Seq, e2.Seq, e3.Seq)
	}
	if !e1.Redacted {
		t.Fatal("expected bus to redact envelope")
	}
	if strings.Contains(string(e1.Raw), secret) || strings.Contains(string(e1.Kind), secret) {
		t.Fatalf("raw secret reached subscriber: kind=%q raw=%s", e1.Kind, e1.Raw)
	}
}

func TestBusSlowSubscriberDropsAndLaggedMarker(t *testing.T) {
	bus := activity.NewBus(activity.BusConfig{BufferSize: 8})
	defer bus.Close()

	fast := bus.Subscribe(activity.FilterAll(), 32)
	defer fast.Close()
	slow := bus.Subscribe(activity.FilterAll(), 2)
	defer slow.Close()

	ts := time.Unix(1700000100, 0).UTC()
	for i := 1; i <= 5; i++ {
		bus.Publish(activity.Envelope{
			TS:    ts,
			Level: activity.LevelL1,
			Kind:  activity.KindMessageDelta,
		})
	}

	// Fast subscriber received all 5 without any drops or blocking.
	if fast.Dropped() != 0 {
		t.Fatalf("fast subscriber dropped %d", fast.Dropped())
	}
	for i := 1; i <= 5; i++ {
		got := <-fast.Events()
		if got.Seq != int64(i) {
			t.Fatalf("fast got seq %d, want %d", got.Seq, i)
		}
	}

	// Slow subscriber buffered 1 and 2, dropped 3..5.
	if got := slow.Dropped(); got != 3 {
		t.Fatalf("slow Dropped() = %d, want 3", got)
	}
	s1 := <-slow.Events()
	s2 := <-slow.Events()
	if s1.Seq != 1 || s2.Seq != 2 {
		t.Fatalf("slow initial events: %d, %d", s1.Seq, s2.Seq)
	}

	// Publish seq 6 after slow drained its buffer -> receives Lagged(3, 5) then seq 6.
	bus.Publish(activity.Envelope{TS: ts, Level: activity.LevelL1, Kind: activity.KindTurnCompleted})
	lagEnv := <-slow.Events()
	if lagEnv.Kind != activity.KindSubscriberLagged || lagEnv.Level != activity.LevelL0 {
		t.Fatalf("expected KindSubscriberLagged L0, got kind=%s level=%d", lagEnv.Kind, lagEnv.Level)
	}
	var lag activity.Lagged
	if err := json.Unmarshal(lagEnv.Payload, &lag); err != nil {
		t.Fatalf("unmarshal Lagged payload: %v", err)
	}
	if lag.MissedFrom != 3 || lag.CurrentSeq != 5 {
		t.Fatalf("Lagged = %+v, want {MissedFrom:3 CurrentSeq:5}", lag)
	}

	s6 := <-slow.Events()
	if s6.Seq != 6 || s6.Kind != activity.KindTurnCompleted {
		t.Fatalf("expected seq 6 after lag marker, got seq=%d kind=%s", s6.Seq, s6.Kind)
	}
}

func TestBusSlowSubscriberBufOne(t *testing.T) {
	bus := activity.NewBus(activity.BusConfig{})
	defer bus.Close()

	slow := bus.Subscribe(activity.FilterAll(), 1)
	defer slow.Close()

	for range 3 {
		bus.Publish(activity.Envelope{Level: activity.LevelL1, Kind: activity.KindMessageDelta})
	}
	if got := <-slow.Events(); got.Seq != 1 {
		t.Fatalf("got seq %d, want 1", got.Seq)
	}

	// Buffer size 1: lag marker takes the 1 slot on publish #4, #4 is dropped.
	bus.Publish(activity.Envelope{Level: activity.LevelL1, Kind: activity.KindMessageDelta})
	lagEnv := <-slow.Events()
	var lag activity.Lagged
	if err := json.Unmarshal(lagEnv.Payload, &lag); err != nil {
		t.Fatalf("unmarshal Lagged: %v", err)
	}
	if lag.MissedFrom != 2 || lag.CurrentSeq != 3 {
		t.Fatalf("Lagged = %+v, want {MissedFrom:2 CurrentSeq:3}", lag)
	}
	if slow.Dropped() != 3 {
		t.Fatalf("Dropped() = %d, want 3", slow.Dropped())
	}

	// Audit Finding #3: subsequent publish-drain cycles must recover and deliver
	// real events instead of livelocking on repeated lag markers.
	for wantSeq := int64(5); wantSeq <= 7; wantSeq++ {
		bus.Publish(activity.Envelope{Level: activity.LevelL1, Kind: activity.KindMessageDelta})
		select {
		case ev := <-slow.Events():
			if ev.Kind != activity.KindMessageDelta || ev.Seq != wantSeq {
				t.Fatalf("expected real event seq=%d after lag recovery, got kind=%s seq=%d", wantSeq, ev.Kind, ev.Seq)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for recovered event seq=%d", wantSeq)
		}
	}
	if slow.Dropped() != 3 {
		t.Fatalf("Dropped() changed during recovered delivery = %d, want 3", slow.Dropped())
	}

	// Overflow a second time without draining -> lag marker re-arms honestly and recovers again.
	bus.Publish(activity.Envelope{Level: activity.LevelL1, Kind: activity.KindMessageDelta}) // seq 8 buffered
	bus.Publish(activity.Envelope{Level: activity.LevelL1, Kind: activity.KindMessageDelta}) // seq 9 dropped
	if got := <-slow.Events(); got.Seq != 8 {
		t.Fatalf("got seq %d, want 8", got.Seq)
	}
	bus.Publish(activity.Envelope{Level: activity.LevelL1, Kind: activity.KindMessageDelta}) // seq 10 triggers lag(9,9)
	lag2 := <-slow.Events()
	if lag2.Kind != activity.KindSubscriberLagged {
		t.Fatalf("expected second lag marker, got %s", lag2.Kind)
	}
	var lag2Payload activity.Lagged
	if err := json.Unmarshal(lag2.Payload, &lag2Payload); err != nil {
		t.Fatalf("unmarshal second Lagged: %v", err)
	}
	if lag2Payload.MissedFrom != 9 || lag2Payload.CurrentSeq != 9 {
		t.Fatalf("second Lagged = %+v, want {MissedFrom:9 CurrentSeq:9}", lag2Payload)
	}
	bus.Publish(activity.Envelope{Level: activity.LevelL1, Kind: activity.KindTurnCompleted}) // seq 11 delivered
	ev11 := <-slow.Events()
	if ev11.Kind != activity.KindTurnCompleted || ev11.Seq != 11 {
		t.Fatalf("expected recovered seq 11, got kind=%s seq=%d", ev11.Kind, ev11.Seq)
	}
}

func TestBusCloseIdempotentAndSubscribeAfterClose(t *testing.T) {
	bus := activity.NewBus(activity.BusConfig{})
	sub := bus.Subscribe(activity.FilterAll(), 4)

	sub.Close()
	sub.Close() // idempotent
	if _, ok := <-sub.Events(); ok {
		t.Fatal("expected closed subscription channel")
	}

	sub2 := bus.Subscribe(activity.FilterAll(), 4)
	bus.Close()
	bus.Close() // idempotent
	if _, ok := <-sub2.Events(); ok {
		t.Fatal("expected closed subscription channel after bus.Close")
	}

	// Publish after Close is a safe no-op.
	bus.Publish(activity.Envelope{Level: activity.LevelL0, Kind: activity.KindServerState})

	subAfter := bus.Subscribe(activity.FilterAll(), 4)
	if _, ok := <-subAfter.Events(); ok {
		t.Fatal("expected closed channel when subscribing to closed bus")
	}
	subAfter.Close()
}

func TestBusConcurrentPublishSubscribeCloseRace(t *testing.T) {
	redactor := activity.NewRedactor("conc-secret-token")
	bus := activity.NewBus(activity.BusConfig{BufferSize: 8, Redactor: redactor})

	var wg sync.WaitGroup
	// Publishers
	for p := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for range 100 {
				bus.Publish(activity.Envelope{
					ServerID: "srv1",
					Level:    activity.LevelL1,
					Kind:     activity.KindMessageDelta,
					Raw:      json.RawMessage(`{"tok":"conc-secret-token"}`),
				})
			}
			_ = id
		}(p)
	}

	// Dynamic subscribers opening, draining, and closing concurrently
	for s := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for range 10 {
				sub := bus.Subscribe(activity.FilterAll(), 4)
				var lastSeq int64
			drain:
				for range 5 {
					select {
					case ev, ok := <-sub.Events():
						if !ok {
							break drain
						}
						if ev.Seq <= lastSeq {
							t.Errorf("non-monotonic seq: prev=%d curr=%d", lastSeq, ev.Seq)
						}
						lastSeq = ev.Seq
						if strings.Contains(string(ev.Raw), "conc-secret-token") {
							t.Errorf("secret leaked in concurrent publish")
						}
					default:
						break drain
					}
				}
				sub.Close()
			}
			_ = id
		}(s)
	}

	wg.Wait()
	bus.Close()
}
