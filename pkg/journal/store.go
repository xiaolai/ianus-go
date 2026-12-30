package journal

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xiaolai/ianus-go/pkg/state"
	_ "modernc.org/sqlite" // Register pure-Go SQLite driver ("sqlite").
)

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

// Store is a single-writer pure-Go SQLite WAL store.
type Store struct {
	path         string
	isMemory     bool
	readOnly     bool
	userVersion  int
	db           *sql.DB
	writeMu      sync.Mutex
	closedMu     sync.RWMutex
	closed       bool
	walTightened atomic.Bool
	clock        state.Clock
	redact       RedactFunc
}

// Open initializes (or reopens) the SQLite WAL journal at path with 0o700
// directory and 0o600 database file permissions.
func Open(path string, opts Options) (*Store, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty db path", ErrInvalidInput)
	}
	clock := opts.Clock
	if clock == nil {
		clock = systemClock{}
	}
	busy := opts.BusyTimeout
	if busy < 0 {
		return nil, fmt.Errorf("%w: negative busy timeout", ErrInvalidInput)
	}
	if busy == 0 {
		busy = DefaultBusyTimeout
	}

	isMemory := path == ":memory:"
	absPath := path
	if !isMemory {
		var err error
		absPath, err = preparePrivateDBPath(path)
		if err != nil {
			return nil, err
		}
	}

	dsn := buildDSN(absPath, isMemory, busy)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("journal: open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	ctx := context.Background()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("journal: ping sqlite: %w", err)
	}
	if err := verifyPragmas(ctx, db, isMemory); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := migrate(ctx, db, clock.Now().UTC().UnixNano()); err != nil {
		_ = db.Close()
		return nil, err
	}
	st := &Store{
		path:        absPath,
		isMemory:    isMemory,
		userVersion: SchemaVersion,
		db:          db,
		clock:       clock,
		redact:      opts.Redact,
	}
	if !isMemory && tightenDBFileModes(absPath) {
		st.walTightened.Store(true)
	}
	return st, nil
}

func preparePrivateDBPath(path string) (string, error) {
	absPath, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return "", fmt.Errorf("journal: resolve db path: %w", err)
	}
	dir := filepath.Dir(absPath)
	_, statErr := os.Stat(dir)
	if os.IsNotExist(statErr) {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", fmt.Errorf("journal: mkdir %s: %w", dir, err)
		}
		if err := os.Chmod(dir, 0o700); err != nil { //nolint:gosec // Directory requires 0o700 owner search bit.
			return "", fmt.Errorf("journal: chmod dir %s: %w", dir, err)
		}
	} else if statErr != nil {
		return "", fmt.Errorf("journal: stat dir %s: %w", dir, statErr)
	}

	f, err := os.OpenFile(absPath, os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // Caller-configured DB path.
	if err != nil {
		return "", fmt.Errorf("journal: prepare db file %s: %w", absPath, err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("journal: close prepared db file %s: %w", absPath, err)
	}
	if err := os.Chmod(absPath, 0o600); err != nil {
		return "", fmt.Errorf("journal: chmod db file %s: %w", absPath, err)
	}
	return absPath, nil
}

func tightenDBFileModes(absPath string) bool {
	if _, err := os.Stat(absPath); err == nil {
		_ = os.Chmod(absPath, 0o600)
	}
	return tightenWALFileModes(absPath)
}

func tightenWALFileModes(absPath string) bool {
	walReady := false
	if _, err := os.Stat(absPath + "-wal"); err == nil {
		_ = os.Chmod(absPath+"-wal", 0o600)
		walReady = true
	}
	shmReady := false
	if _, err := os.Stat(absPath + "-shm"); err == nil {
		_ = os.Chmod(absPath+"-shm", 0o600)
		shmReady = true
	}
	return walReady && shmReady
}

func buildDSN(absPath string, isMemory bool, busy time.Duration) string {
	q := url.Values{}
	q.Add("_pragma", "busy_timeout("+strconv.FormatInt(busy.Milliseconds(), 10)+")")
	if !isMemory {
		q.Add("_pragma", "journal_mode(WAL)")
	}
	q.Add("_pragma", "synchronous(FULL)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Set("_txlock", "immediate")

	if isMemory {
		return "file::memory:?" + q.Encode()
	}
	return sqliteFileURI(absPath, q)
}

func sqliteFileURI(absPath string, q url.Values) string {
	uriPath := filepath.ToSlash(absPath)
	if !strings.HasPrefix(uriPath, "/") {
		uriPath = "/" + uriPath
	}
	u := url.URL{
		Scheme:   "file",
		Path:     uriPath,
		RawQuery: q.Encode(),
	}
	return u.String()
}

// Path returns the resolved database path (or ":memory:").
func (s *Store) Path() string { return s.path }

// ReadOnly reports whether the store was opened with OpenReadOnly.
func (s *Store) ReadOnly() bool { return s.readOnly }

// UserVersion returns the SQLite PRAGMA user_version observed when opened.
func (s *Store) UserVersion() int { return s.userVersion }

// Close closes the underlying SQLite connection. Safe to call multiple times.
func (s *Store) Close() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.closedMu.Lock()
	if s.closed {
		s.closedMu.Unlock()
		return nil
	}
	s.closed = true
	s.closedMu.Unlock()

	return s.db.Close()
}

func (s *Store) checkOpen() error {
	s.closedMu.RLock()
	closed := s.closed
	s.closedMu.RUnlock()
	if closed {
		return ErrClosed
	}
	return nil
}

func (s *Store) nowNanos() int64 {
	return s.clock.Now().UTC().UnixNano()
}

// WithTx executes fn inside a serialized BEGIN IMMEDIATE transaction.
func (s *Store) WithTx(ctx context.Context, fn func(tx *Tx) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if err := s.checkOpen(); err != nil {
		return err
	}
	if s.readOnly {
		return fmt.Errorf("%w: store is read-only", ErrInvalidInput)
	}
	sqlTx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("journal: begin tx: %w", err)
	}
	tx := &Tx{
		tx:    sqlTx,
		store: s,
		now:   s.nowNanos(),
	}
	defer func() {
		_ = sqlTx.Rollback()
	}()
	if err := fn(tx); err != nil {
		return err
	}
	if err := sqlTx.Commit(); err != nil {
		return mapSQLiteErr(fmt.Errorf("journal: commit tx: %w", err))
	}
	if !s.isMemory && !s.walTightened.Load() && tightenWALFileModes(s.path) {
		s.walTightened.Store(true)
	}
	return nil
}

// CommitAndPublish runs fn inside one BEGIN IMMEDIATE transaction, commits
// synchronously, releases writeMu, and ONLY THEN invokes onCommit with the
// persisted redacted activity records.
func (s *Store) CommitAndPublish(
	ctx context.Context,
	fn func(tx *Tx) ([]ActivityRecord, error),
	onCommit func([]ActivityRecord),
) ([]ActivityRecord, error) {
	var committed []ActivityRecord
	err := s.WithTx(ctx, func(tx *Tx) error {
		recs, err := fn(tx)
		if err != nil {
			return err
		}
		committed = make([]ActivityRecord, 0, len(recs))
		for _, rec := range recs {
			saved, err := tx.InsertActivity(ctx, rec)
			if err != nil {
				return err
			}
			committed = append(committed, saved)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if onCommit != nil && len(committed) > 0 {
		onCommit(committed)
	}
	return committed, nil
}

// CommitActivity persists one redacted ActivityRecord and invokes onCommit
// strictly after the SQLite transaction commits.
func (s *Store) CommitActivity(
	ctx context.Context,
	rec ActivityRecord,
	onCommit func(ActivityRecord),
) (ActivityRecord, error) {
	var saved ActivityRecord
	err := s.WithTx(ctx, func(tx *Tx) error {
		var err error
		saved, err = tx.InsertActivity(ctx, rec)
		return err
	})
	if err != nil {
		return ActivityRecord{}, err
	}
	if onCommit != nil {
		onCommit(saved)
	}
	return saved, nil
}

// CommitTurnTransition updates a turn (enforcing optional generation and prior
// state fencing) and persists redacted activities atomically before invoking
// onCommit strictly after commit succeeds.
func (s *Store) CommitTurnTransition(
	ctx context.Context,
	tr TurnTransition,
	onCommit func(TurnRecord, []ActivityRecord),
) (TurnRecord, []ActivityRecord, error) {
	var (
		updated   TurnRecord
		committed []ActivityRecord
	)
	err := s.WithTx(ctx, func(tx *Tx) error {
		var err error
		updated, err = tx.UpdateTurnState(
			ctx,
			tr.TurnID,
			tr.ExpectedGen,
			tr.ExpectedState,
			tr.NextState,
			tr.Committed,
			tr.ErrorCode,
			tr.ErrorMessage,
			tr.CompletedAt,
		)
		if err != nil {
			return err
		}
		committed = make([]ActivityRecord, 0, len(tr.Activities))
		for _, rec := range tr.Activities {
			if rec.TurnID == "" {
				rec.TurnID = updated.TurnID
			}
			if rec.SessionID == "" {
				rec.SessionID = updated.SessionID
			}
			if rec.ServerID == "" {
				rec.ServerID = updated.ServerID
			}
			if rec.AccountID == "" {
				rec.AccountID = updated.AccountID
			}
			saved, err := tx.InsertActivity(ctx, rec)
			if err != nil {
				return err
			}
			committed = append(committed, saved)
		}
		return nil
	})
	if err != nil {
		return TurnRecord{}, nil, err
	}
	if onCommit != nil {
		onCommit(updated, committed)
	}
	return updated, committed, nil
}
