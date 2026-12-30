package jetstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	defaultStreamName         = "IANUS_ACTIVITIES"
	defaultSubjectPrefix      = "ianus.activities"
	defaultDuplicatesWindow   = 2 * time.Minute
	defaultPollInterval       = 50 * time.Millisecond
	defaultBatchSize          = 128
	defaultServerReadyTimeout = 5 * time.Second
	defaultMaxPayload         = int32(8 << 20) // 8 MiB, exceeding RPC 4 MiB max frame
)

// ErrPayloadTooLarge indicates a serialized outbox record exceeded MaxPayload
// and was skipped after advancing the cursor.
var ErrPayloadTooLarge = errors.New("jetstream: payload exceeds MaxPayload")

// Config configures the embedded in-process NATS JetStream outbox bridge.
type Config struct {
	Source             OutboxSource
	CursorStore        CursorStore
	StoreDir           string
	StreamName         string
	SubjectPrefix      string
	DuplicatesWindow   time.Duration
	PollInterval       time.Duration
	BatchSize          int
	MaxPayload         int32
	ServerReadyTimeout time.Duration
	SubjectFunc        func(OutboxRecord) string
	OnError            func(error)
	OnDrop             func(OutboxRecord, int, error)
}

func (c *Config) normalize() error {
	if c.Source == nil {
		return errors.New("jetstream: outbox source is required")
	}
	if strings.TrimSpace(c.StoreDir) == "" {
		return errors.New("jetstream: StoreDir is required")
	}
	if c.StreamName == "" {
		c.StreamName = defaultStreamName
	}
	if c.SubjectPrefix == "" {
		c.SubjectPrefix = defaultSubjectPrefix
	}
	c.SubjectPrefix = strings.TrimSuffix(c.SubjectPrefix, ".")
	if c.DuplicatesWindow <= 0 {
		c.DuplicatesWindow = defaultDuplicatesWindow
	}
	if c.PollInterval <= 0 {
		c.PollInterval = defaultPollInterval
	}
	if c.BatchSize <= 0 {
		c.BatchSize = defaultBatchSize
	}
	if c.MaxPayload <= 0 {
		c.MaxPayload = defaultMaxPayload
	}
	if c.ServerReadyTimeout <= 0 {
		c.ServerReadyTimeout = defaultServerReadyTimeout
	}
	if c.CursorStore == nil {
		fs, err := NewFileCursorStore(filepath.Join(c.StoreDir, "bridge.cursor"))
		if err != nil {
			return err
		}
		c.CursorStore = fs
	}
	if c.SubjectFunc == nil {
		prefix := c.SubjectPrefix
		c.SubjectFunc = func(rec OutboxRecord) string {
			return defaultSubject(prefix, rec.Kind)
		}
	}
	return nil
}

// Bridge runs an embedded, in-process-only NATS JetStream server and forwards
// committed SQLite activities sequentially with Nats-Msg-Id deduplication.
type Bridge struct {
	cfg              Config
	srv              *server.Server
	nc               *nats.Conn
	js               jetstream.JetStream
	lastSeq          atomic.Int64
	skippedOversized atomic.Int64

	syncMu sync.Mutex
	closed atomic.Bool
}

// Open starts the embedded JetStream server with DontListen: true (zero TCP
// listener), connects in-process, provisions the target stream, and restores
// the persisted cursor.
func Open(ctx context.Context, cfg Config) (*Bridge, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cfg.normalize(); err != nil {
		return nil, err
	}

	opts := &server.Options{
		ServerName: "ianus-jetstream-embedded",
		DontListen: true,
		JetStream:  true,
		StoreDir:   cfg.StoreDir,
		MaxPayload: cfg.MaxPayload,
		NoSigs:     true,
		NoLog:      true,
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		return nil, fmt.Errorf("jetstream: create embedded server: %w", err)
	}
	ns.Start()
	if !ns.ReadyForConnections(cfg.ServerReadyTimeout) {
		ns.Shutdown()
		ns.WaitForShutdown()
		return nil, errors.New("jetstream: embedded server failed to become ready")
	}

	nc, err := nats.Connect("", nats.InProcessServer(ns))
	if err != nil {
		ns.Shutdown()
		ns.WaitForShutdown()
		return nil, fmt.Errorf("jetstream: in-process connect: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		ns.Shutdown()
		ns.WaitForShutdown()
		return nil, fmt.Errorf("jetstream: init jetstream context: %w", err)
	}

	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       cfg.StreamName,
		Subjects:   []string{cfg.SubjectPrefix + ".>"},
		Storage:    jetstream.FileStorage,
		Duplicates: cfg.DuplicatesWindow,
	})
	if err != nil {
		nc.Close()
		ns.Shutdown()
		ns.WaitForShutdown()
		return nil, fmt.Errorf("jetstream: create stream: %w", err)
	}

	seq, err := cfg.CursorStore.Load(ctx)
	if err != nil {
		nc.Close()
		ns.Shutdown()
		ns.WaitForShutdown()
		return nil, fmt.Errorf("jetstream: load cursor: %w", err)
	}

	b := &Bridge{
		cfg: cfg,
		srv: ns,
		nc:  nc,
		js:  js,
	}
	b.lastSeq.Store(seq)
	return b, nil
}

// Run polls the outbox source until ctx is canceled.
func (b *Bridge) Run(ctx context.Context) error {
	ticker := time.NewTicker(b.cfg.PollInterval)
	defer ticker.Stop()

	for {
		if _, err := b.SyncOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if b.cfg.OnError != nil {
				b.cfg.OnError(err)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// SyncOnce drains all currently available records sequentially from lastSeq and
// persists the cursor after each publish acknowledgement.
func (b *Bridge) SyncOnce(ctx context.Context) (int, error) {
	if b.closed.Load() {
		return 0, errors.New("jetstream: bridge closed")
	}
	b.syncMu.Lock()
	defer b.syncMu.Unlock()

	published := 0
	for {
		if err := ctx.Err(); err != nil {
			return published, err
		}
		cur := b.lastSeq.Load()
		recs, err := b.cfg.Source.ReadFrom(ctx, cur, b.cfg.BatchSize)
		if err != nil {
			return published, fmt.Errorf("jetstream: read outbox: %w", err)
		}
		if len(recs) == 0 {
			return published, nil
		}
		for _, rec := range recs {
			if err := ctx.Err(); err != nil {
				return published, err
			}
			if rec.Seq <= cur {
				continue
			}
			payload, err := json.Marshal(rec)
			if err != nil {
				return published, fmt.Errorf("jetstream: marshal seq %d: %w", rec.Seq, err)
			}
			if len(payload) > int(b.cfg.MaxPayload) {
				if sErr := b.skipOversized(ctx, rec, len(payload)); sErr != nil {
					return published, sErr
				}
				cur = rec.Seq
				continue
			}
			msgID := fmt.Sprintf("seq-%d", rec.Seq)
			subj := b.cfg.SubjectFunc(rec)
			if _, err := b.js.Publish(ctx, subj, payload, jetstream.WithMsgID(msgID)); err != nil {
				if errors.Is(err, nats.ErrMaxPayload) {
					if sErr := b.skipOversized(ctx, rec, len(payload)); sErr != nil {
						return published, sErr
					}
					cur = rec.Seq
					continue
				}
				return published, fmt.Errorf("jetstream: publish %s: %w", msgID, err)
			}
			if err := b.cfg.CursorStore.Save(ctx, rec.Seq); err != nil {
				return published, fmt.Errorf("jetstream: save cursor %d: %w", rec.Seq, err)
			}
			cur = rec.Seq
			b.lastSeq.Store(cur)
			published++
		}
		if len(recs) < b.cfg.BatchSize {
			return published, nil
		}
	}
}

// Close gracefully drains the in-process client and shuts down the embedded server.
func (b *Bridge) Close() error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	var drainErr error
	if b.nc != nil {
		drainErr = b.nc.Drain()
		b.nc.Close()
	}
	if b.srv != nil {
		b.srv.Shutdown()
		b.srv.WaitForShutdown()
	}
	return drainErr
}

func (b *Bridge) skipOversized(ctx context.Context, rec OutboxRecord, size int) error {
	if err := b.cfg.CursorStore.Save(ctx, rec.Seq); err != nil {
		return fmt.Errorf("jetstream: save cursor %d: %w", rec.Seq, err)
	}
	b.lastSeq.Store(rec.Seq)
	b.skippedOversized.Add(1)
	if b.cfg.OnDrop != nil {
		b.cfg.OnDrop(rec, size, ErrPayloadTooLarge)
	}
	return nil
}

// LastSeq returns the highest acknowledged sequence number.
func (b *Bridge) LastSeq() int64 {
	return b.lastSeq.Load()
}

// SkippedOversized returns the number of outbox records skipped because their
// serialized payload exceeded MaxPayload.
func (b *Bridge) SkippedOversized() int64 {
	return b.skippedOversized.Load()
}

// Server returns the underlying embedded NATS server.
func (b *Bridge) Server() *server.Server {
	return b.srv
}

// Conn returns the in-process NATS client connection.
func (b *Bridge) Conn() *nats.Conn {
	return b.nc
}

// JetStream returns the JetStream management and publish/consume handle.
func (b *Bridge) JetStream() jetstream.JetStream {
	return b.js
}

func defaultSubject(prefix, kind string) string {
	tok := strings.TrimSpace(kind)
	if tok == "" {
		return prefix + ".event"
	}
	var b strings.Builder
	b.Grow(len(tok))
	prevDot := false
	for i := 0; i < len(tok); i++ {
		ch := tok[i]
		switch {
		case ch == '.':
			if !prevDot && b.Len() > 0 {
				b.WriteByte('.')
				prevDot = true
			}
		case (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-':
			b.WriteByte(ch)
			prevDot = false
		default:
			b.WriteByte('_')
			prevDot = false
		}
	}
	clean := strings.Trim(b.String(), ".")
	if clean == "" {
		clean = "event"
	}
	return prefix + "." + clean
}
