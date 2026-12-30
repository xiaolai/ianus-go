package jetstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/xiaolai/ianus-go/pkg/journal"
)

// OutboxRecord is the canonical event payload published from the SQLite
// activities outbox into embedded JetStream.
type OutboxRecord struct {
	Seq       int64           `json:"seq"`
	TS        int64           `json:"ts"`
	ServerID  string          `json:"server_id,omitempty"`
	SessionID string          `json:"session_id,omitempty"`
	TurnID    string          `json:"turn_id,omitempty"`
	AccountID string          `json:"account_id,omitempty"`
	Provider  string          `json:"provider,omitempty"`
	Dialect   string          `json:"dialect,omitempty"`
	Level     uint8           `json:"level"`
	Kind      string          `json:"kind"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Raw       json.RawMessage `json:"raw,omitempty"`
	Redacted  bool            `json:"redacted"`
}

// OutboxSource reads committed activity records with seq > afterSeq ordered
// ascending by seq.
type OutboxSource interface {
	ReadFrom(ctx context.Context, afterSeq int64, limit int) ([]OutboxRecord, error)
}

// CursorStore persists the highest sequence number acknowledged by JetStream.
type CursorStore interface {
	Load(ctx context.Context) (int64, error)
	Save(ctx context.Context, seq int64) error
}

// JournalSource adapts *journal.Store as an OutboxSource.
type JournalSource struct {
	store  *journal.Store
	filter journal.ActivityFilter
}

// NewJournalSource constructs an OutboxSource backed by store and optional filter.
func NewJournalSource(store *journal.Store, filter journal.ActivityFilter) (*JournalSource, error) {
	if store == nil {
		return nil, errors.New("jetstream: journal store is required")
	}
	return &JournalSource{store: store, filter: filter}, nil
}

// ReadFrom reads committed activities from the SQLite journal after afterSeq.
func (s *JournalSource) ReadFrom(ctx context.Context, afterSeq int64, limit int) ([]OutboxRecord, error) {
	recs, err := s.store.ReadFrom(ctx, afterSeq, s.filter, limit)
	if err != nil {
		return nil, err
	}
	out := make([]OutboxRecord, len(recs))
	for i, r := range recs {
		out[i] = OutboxRecord{
			Seq:       r.Seq,
			TS:        r.TS,
			ServerID:  r.ServerID,
			SessionID: r.SessionID,
			TurnID:    r.TurnID,
			AccountID: r.AccountID,
			Provider:  r.Provider,
			Dialect:   r.Dialect,
			Level:     r.Level,
			Kind:      r.Kind,
			Payload:   r.Payload,
			Raw:       r.Raw,
			Redacted:  r.Redacted,
		}
	}
	return out, nil
}

// FileCursorStore persists the bridge cursor atomically in a local file.
type FileCursorStore struct {
	path string
	mu   sync.Mutex
}

// NewFileCursorStore returns a FileCursorStore writing to path.
func NewFileCursorStore(path string) (*FileCursorStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("jetstream: cursor path is required")
	}
	return &FileCursorStore{path: path}, nil
}

// Load reads the persisted sequence number, returning 0 if the file does not exist.
func (f *FileCursorStore) Load(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	data, err := os.ReadFile(f.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("jetstream: read cursor: %w", err)
	}
	raw := strings.TrimSpace(string(data))
	if raw == "" {
		return 0, nil
	}
	seq, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || seq < 0 {
		return 0, fmt.Errorf("jetstream: invalid cursor value %q", raw)
	}
	return seq, nil
}

// Save atomically writes seq to disk via a temporary file and rename.
func (f *FileCursorStore) Save(ctx context.Context, seq int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if seq < 0 {
		return fmt.Errorf("jetstream: negative cursor seq %d", seq)
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	dir := filepath.Dir(f.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("jetstream: mkdir cursor dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".cursor-*.tmp")
	if err != nil {
		return fmt.Errorf("jetstream: create temp cursor: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if _, err := tmp.WriteString(strconv.FormatInt(seq, 10) + "\n"); err != nil {
		cleanup()
		return fmt.Errorf("jetstream: write temp cursor: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("jetstream: sync temp cursor: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("jetstream: close temp cursor: %w", err)
	}
	if err := os.Rename(tmpName, f.path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("jetstream: rename cursor: %w", err)
	}
	return nil
}

// MemoryCursorStore keeps the cursor in memory (non-persistent).
type MemoryCursorStore struct {
	mu  sync.Mutex
	seq int64
}

// Load returns the current in-memory sequence number.
func (m *MemoryCursorStore) Load(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.seq, nil
}

// Save updates the in-memory sequence number.
func (m *MemoryCursorStore) Save(ctx context.Context, seq int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if seq < 0 {
		return fmt.Errorf("jetstream: negative cursor seq %d", seq)
	}
	m.mu.Lock()
	m.seq = seq
	m.mu.Unlock()
	return nil
}
