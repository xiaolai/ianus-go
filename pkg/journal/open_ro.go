package journal

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// OpenReadOnly opens an existing SQLite database strictly read-only
// (mode=ro, PRAGMA query_only=ON) without creating directories/files, changing
// permissions, or running schema migrations. Returns os.ErrNotExist when path
// does not exist and ErrUnsupportedSchemaVersion when user_version exceeds
// SchemaVersion.
func OpenReadOnly(path string, opts Options) (*Store, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty db path", ErrInvalidInput)
	}
	if path == ":memory:" {
		return nil, os.ErrNotExist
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

	absPath, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("journal: resolve db path: %w", err)
	}
	info, err := os.Stat(absPath)
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, fmt.Errorf("%w: db path is a directory: %s", ErrInvalidInput, absPath)
	}

	dsn := buildReadOnlyDSN(absPath, busy)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("journal: open sqlite read-only: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	ctx := context.Background()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("journal: ping sqlite read-only: %w", err)
	}

	var queryOnly int
	if err := db.QueryRowContext(ctx, `PRAGMA query_only`).Scan(&queryOnly); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("journal: query query_only: %w", err)
	}
	if queryOnly != 1 {
		_ = db.Close()
		return nil, fmt.Errorf("journal: expected query_only=1, got %d", queryOnly)
	}

	var version int
	if err := db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("journal: read user_version: %w", err)
	}
	if version < 0 || version > SchemaVersion {
		_ = db.Close()
		return nil, fmt.Errorf("%w: db=%d supported=%d", ErrUnsupportedSchemaVersion, version, SchemaVersion)
	}

	return &Store{
		path:        absPath,
		readOnly:    true,
		userVersion: version,
		db:          db,
		clock:       clock,
		redact:      opts.Redact,
	}, nil
}

func buildReadOnlyDSN(absPath string, busy time.Duration) string {
	q := url.Values{}
	q.Set("mode", "ro")
	q.Add("_pragma", "busy_timeout("+strconv.FormatInt(busy.Milliseconds(), 10)+")")
	q.Add("_pragma", "query_only(ON)")
	q.Add("_pragma", "foreign_keys(ON)")
	u := url.URL{
		Scheme:   "file",
		Path:     filepath.ToSlash(absPath),
		RawQuery: q.Encode(),
	}
	return u.String()
}
