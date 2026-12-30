package jetstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/pkg/journal"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m,
		goleak.IgnoreTopFunction("time.Sleep"),
	)
}

func openTestJournal(t *testing.T) *journal.Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "runtime.db")
	store, err := journal.Open(dbPath, journal.Options{})
	if err != nil {
		t.Fatalf("journal.Open: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	return store
}

func appendActivities(t *testing.T, store *journal.Store, count int, startIdx int) []int64 {
	t.Helper()
	ctx := context.Background()
	seqs := make([]int64, 0, count)
	err := store.WithTx(ctx, func(tx *journal.Tx) error {
		for i := 0; i < count; i++ {
			idx := startIdx + i
			payload, _ := json.Marshal(map[string]any{"idx": idx, "msg": fmt.Sprintf("event-%d", idx)})
			rec, err := tx.InsertActivity(ctx, journal.ActivityRecord{
				TS:        time.Now().UnixNano(),
				ServerID:  "srv-1",
				SessionID: "sess-1",
				TurnID:    "turn-1",
				AccountID: "acct-1",
				Provider:  "codex",
				Dialect:   "codex",
				Level:     journal.LevelL1,
				Kind:      "turn.started",
				Payload:   payload,
			})
			if err != nil {
				return err
			}
			seqs = append(seqs, rec.Seq)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("InsertActivity batch: %v", err)
	}
	return seqs
}

func fetchStreamRecords(t *testing.T, b *Bridge, streamName string) []OutboxRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := b.JetStream().Stream(ctx, streamName)
	if err != nil {
		t.Fatalf("JetStream.Stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info: %v", err)
	}
	out := make([]OutboxRecord, 0, info.State.Msgs)
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
	})
	if err != nil {
		t.Fatalf("CreateOrUpdateConsumer: %v", err)
	}
	if info.State.Msgs == 0 {
		return out
	}
	if info.State.Msgs > 1000 {
		t.Fatalf("unexpectedly large stream msg count: %d", info.State.Msgs)
	}
	batch, err := cons.FetchNoWait(int(info.State.Msgs) + 10) //nolint:gosec // bounded <= 1000 above
	if err != nil {
		t.Fatalf("FetchNoWait: %v", err)
	}
	for msg := range batch.Messages() {
		var rec OutboxRecord
		if err := json.Unmarshal(msg.Data(), &rec); err != nil {
			t.Fatalf("unmarshal stream payload: %v", err)
		}
		if gotID := msg.Headers().Get(jetstream.MsgIDHeader); gotID != fmt.Sprintf("seq-%d", rec.Seq) {
			t.Fatalf("Nats-Msg-Id = %q, want %q", gotID, fmt.Sprintf("seq-%d", rec.Seq))
		}
		if err := msg.Ack(); err != nil {
			t.Fatalf("msg.Ack: %v", err)
		}
		out = append(out, rec)
	}
	if err := batch.Error(); err != nil {
		t.Fatalf("batch.Error: %v", err)
	}
	return out
}

func TestBridge_ZeroTCPSequentialAndDedupAndResume(t *testing.T) {
	ctx := context.Background()
	store := openTestJournal(t)
	src, err := NewJournalSource(store, journal.ActivityFilter{})
	if err != nil {
		t.Fatalf("NewJournalSource: %v", err)
	}

	jsDir := t.TempDir()
	b, err := Open(ctx, Config{
		Source:        src,
		StoreDir:      jsDir,
		StreamName:    "TEST_ACTIVITIES",
		SubjectPrefix: "test.activities",
	})
	if err != nil {
		t.Fatalf("Open bridge: %v", err)
	}

	// Verify zero TCP listener was opened and client uses in-process transport.
	if addr := b.Server().Addr(); addr != nil {
		_ = b.Close()
		t.Fatalf("expected nil Addr() with DontListen: true, got %v", addr)
	}
	if gotAddr := b.Conn().ConnectedAddr(); gotAddr != "pipe" {
		_ = b.Close()
		t.Fatalf("expected ConnectedAddr() == %q for in-process conn, got %q", "pipe", gotAddr)
	}

	seqs := appendActivities(t, store, 3, 1)
	n, err := b.SyncOnce(ctx)
	if err != nil {
		_ = b.Close()
		t.Fatalf("SyncOnce: %v", err)
	}
	if n != 3 {
		_ = b.Close()
		t.Fatalf("SyncOnce published %d, want 3", n)
	}
	if b.LastSeq() != seqs[2] {
		_ = b.Close()
		t.Fatalf("LastSeq = %d, want %d", b.LastSeq(), seqs[2])
	}

	got := fetchStreamRecords(t, b, "TEST_ACTIVITIES")
	if len(got) != 3 {
		_ = b.Close()
		t.Fatalf("stream msgs = %d, want 3", len(got))
	}
	for i, rec := range got {
		if rec.Seq != seqs[i] {
			_ = b.Close()
			t.Fatalf("record[%d].Seq = %d, want %d", i, rec.Seq, seqs[i])
		}
	}

	// Close and reopen with an empty MemoryCursorStore to force replay of seq 1..3.
	// JetStream must deduplicate every replayed message via Nats-Msg-Id: seq-<seq>.
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	replayBridge, err := Open(ctx, Config{
		Source:        src,
		CursorStore:   &MemoryCursorStore{},
		StoreDir:      jsDir,
		StreamName:    "TEST_ACTIVITIES",
		SubjectPrefix: "test.activities",
	})
	if err != nil {
		t.Fatalf("Open replayBridge: %v", err)
	}
	n, err = replayBridge.SyncOnce(ctx)
	if err != nil {
		_ = replayBridge.Close()
		t.Fatalf("replay SyncOnce: %v", err)
	}
	if n != 3 {
		_ = replayBridge.Close()
		t.Fatalf("replay SyncOnce count = %d, want 3", n)
	}
	stream, err := replayBridge.JetStream().Stream(ctx, "TEST_ACTIVITIES")
	if err != nil {
		_ = replayBridge.Close()
		t.Fatalf("Stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		_ = replayBridge.Close()
		t.Fatalf("stream.Info: %v", err)
	}
	if info.State.Msgs != 3 {
		_ = replayBridge.Close()
		t.Fatalf("after replay stream msgs = %d, want 3 (deduplicated)", info.State.Msgs)
	}
	if err := replayBridge.Close(); err != nil {
		t.Fatalf("replayBridge.Close: %v", err)
	}

	// Append 2 more activities and reopen using the persisted FileCursorStore in jsDir.
	moreSeqs := appendActivities(t, store, 2, 4)
	resumed, err := Open(ctx, Config{
		Source:        src,
		StoreDir:      jsDir,
		StreamName:    "TEST_ACTIVITIES",
		SubjectPrefix: "test.activities",
	})
	if err != nil {
		t.Fatalf("Open resumed: %v", err)
	}
	defer func() {
		if err := resumed.Close(); err != nil {
			t.Errorf("resumed.Close: %v", err)
		}
	}()
	if resumed.LastSeq() != seqs[2] {
		t.Fatalf("resumed initial LastSeq = %d, want %d", resumed.LastSeq(), seqs[2])
	}
	n, err = resumed.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("resumed SyncOnce: %v", err)
	}
	if n != 2 {
		t.Fatalf("resumed SyncOnce published = %d, want 2", n)
	}
	if resumed.LastSeq() != moreSeqs[1] {
		t.Fatalf("resumed LastSeq = %d, want %d", resumed.LastSeq(), moreSeqs[1])
	}

	all := fetchStreamRecords(t, resumed, "TEST_ACTIVITIES")
	if len(all) != 5 {
		t.Fatalf("total stream msgs = %d, want 5", len(all))
	}
}

func TestBridge_RunAndGracefulShutdown(t *testing.T) {
	store := openTestJournal(t)
	src, err := NewJournalSource(store, journal.ActivityFilter{})
	if err != nil {
		t.Fatalf("NewJournalSource: %v", err)
	}

	b, err := Open(context.Background(), Config{
		Source:       src,
		StoreDir:     t.TempDir(),
		PollInterval: 10 * time.Millisecond,
		BatchSize:    2,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := b.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- b.Run(runCtx)
	}()

	seqs := appendActivities(t, store, 4, 1)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if b.LastSeq() == seqs[len(seqs)-1] {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if b.LastSeq() != seqs[len(seqs)-1] {
		cancel()
		if runErr := <-done; runErr != nil {
			t.Logf("Run exited with: %v", runErr)
		}
		t.Fatalf("Run did not catch up to seq %d; got %d", seqs[len(seqs)-1], b.LastSeq())
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned error on cancel: %v", err)
	}

	got := fetchStreamRecords(t, b, defaultStreamName)
	if len(got) != 4 {
		t.Fatalf("stream msgs = %d, want 4", len(got))
	}
}

func TestBridge_ValidationAndDefaultSubject(t *testing.T) {
	if _, err := Open(context.Background(), Config{}); err == nil {
		t.Fatal("expected error for empty Config")
	}
	if _, err := NewJournalSource(nil, journal.ActivityFilter{}); err == nil {
		t.Fatal("expected error for nil journal store")
	}
	if _, err := NewFileCursorStore("   "); err == nil {
		t.Fatal("expected error for blank cursor path")
	}
	if got := defaultSubject("ianus.activities", "turn..started *>"); got != "ianus.activities.turn.started___" {
		t.Fatalf("defaultSubject = %q", got)
	}
	if got := defaultSubject("ianus.activities", "..."); got != "ianus.activities.event" {
		t.Fatalf("defaultSubject dots = %q", got)
	}
}

func TestBridge_MaxPayloadAndSkipOversized(t *testing.T) {
	ctx := context.Background()

	// Default MaxPayload is 8 MiB (exceeding the 4 MiB RPC max frame).
	store := openTestJournal(t)
	src, err := NewJournalSource(store, journal.ActivityFilter{})
	if err != nil {
		t.Fatalf("NewJournalSource: %v", err)
	}
	bDefault, err := Open(ctx, Config{
		Source:   src,
		StoreDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Open default bridge: %v", err)
	}
	if got := bDefault.Conn().MaxPayload(); got != 8<<20 {
		_ = bDefault.Close()
		t.Fatalf("default Conn().MaxPayload() = %d, want %d", got, 8<<20)
	}
	// Verify a >4 MiB payload publishes cleanly under default 8 MiB limit.
	bigPayload, _ := json.Marshal(map[string]string{"blob": strings.Repeat("a", 5<<20)})
	if err := store.WithTx(ctx, func(tx *journal.Tx) error {
		_, iErr := tx.InsertActivity(ctx, journal.ActivityRecord{
			TS: time.Now().UnixNano(), ServerID: "srv-1", SessionID: "sess-1",
			AccountID: "acct-1", Provider: "codex", Dialect: "codex",
			Level: journal.LevelL1, Kind: "turn.big", Payload: bigPayload,
		})
		return iErr
	}); err != nil {
		_ = bDefault.Close()
		t.Fatalf("InsertActivity big: %v", err)
	}
	if n, sErr := bDefault.SyncOnce(ctx); sErr != nil || n != 1 {
		_ = bDefault.Close()
		t.Fatalf("SyncOnce >4MiB = (%d, %v), want (1, nil)", n, sErr)
	}
	if err := bDefault.Close(); err != nil {
		t.Fatalf("bDefault.Close: %v", err)
	}

	// Oversized record must be skipped and advance cursor without stalling subsequent valid records.
	store2 := openTestJournal(t)
	src2, err := NewJournalSource(store2, journal.ActivityFilter{})
	if err != nil {
		t.Fatalf("NewJournalSource 2: %v", err)
	}
	var seqs []int64
	if err := store2.WithTx(ctx, func(tx *journal.Tx) error {
		blobs := []string{"ok-1", strings.Repeat("x", 4096), "ok-3"}
		for i, blob := range blobs {
			payload, _ := json.Marshal(map[string]any{"idx": i, "blob": blob})
			rec, iErr := tx.InsertActivity(ctx, journal.ActivityRecord{
				TS: time.Now().UnixNano(), ServerID: "srv-1", SessionID: "sess-1",
				AccountID: "acct-1", Provider: "codex", Dialect: "codex",
				Level: journal.LevelL1, Kind: "turn.started", Payload: payload,
			})
			if iErr != nil {
				return iErr
			}
			seqs = append(seqs, rec.Seq)
		}
		return nil
	}); err != nil {
		t.Fatalf("insert batch: %v", err)
	}

	type dropEvent struct {
		seq  int64
		size int
		err  error
	}
	var drops []dropEvent
	b, err := Open(ctx, Config{
		Source:     src2,
		StoreDir:   t.TempDir(),
		StreamName: "TEST_OVERSIZED",
		MaxPayload: 1024,
		OnDrop: func(rec OutboxRecord, size int, err error) {
			drops = append(drops, dropEvent{seq: rec.Seq, size: size, err: err})
		},
	})
	if err != nil {
		t.Fatalf("Open oversized bridge: %v", err)
	}
	defer func() { _ = b.Close() }()

	n, err := b.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("SyncOnce with oversized record: %v", err)
	}
	if n != 2 {
		t.Fatalf("SyncOnce published = %d, want 2", n)
	}
	if b.SkippedOversized() != 1 {
		t.Fatalf("SkippedOversized = %d, want 1", b.SkippedOversized())
	}
	if b.LastSeq() != seqs[2] {
		t.Fatalf("LastSeq = %d, want %d", b.LastSeq(), seqs[2])
	}
	if len(drops) != 1 || drops[0].seq != seqs[1] || drops[0].size <= 1024 || !errors.Is(drops[0].err, ErrPayloadTooLarge) {
		t.Fatalf("unexpected drops = %+v", drops)
	}
	got := fetchStreamRecords(t, b, "TEST_OVERSIZED")
	if len(got) != 2 || got[0].Seq != seqs[0] || got[1].Seq != seqs[2] {
		t.Fatalf("unexpected stream records = %+v", got)
	}
	if n2, err := b.SyncOnce(ctx); err != nil || n2 != 0 || b.SkippedOversized() != 1 || len(drops) != 1 {
		t.Fatalf("second SyncOnce = (%d, %v) skipped=%d drops=%d", n2, err, b.SkippedOversized(), len(drops))
	}
}
