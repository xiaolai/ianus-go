// Package journal implements the single-writer pure-Go SQLite WAL store for
// durable runtime state, process leases, account fencing, and redacted
// Activity Stream persistence with gap-free seq catch-up.
package journal

import (
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/xiaolai/ianus-go/pkg/state"
)

// SchemaVersion is the current SQLite schema version tracked by both
// PRAGMA user_version and the schema_migrations table.
const SchemaVersion = 1

// DefaultBusyTimeout is applied to SQLite connections when Options.BusyTimeout is zero.
const DefaultBusyTimeout = 5 * time.Second

// DefaultReadLimit bounds ReadFrom queries when callers pass limit <= 0.
const DefaultReadLimit = 512

// Numeric state and mode discriminants matching ARCHITECTURE_V01.md §3.1 so
// pkg/journal stays decoupled from parallel Wave 1 packages.
const (
	IsolationIsolated uint8 = 0
	IsolationNative   uint8 = 1

	AuthUnknown    uint8 = 0
	AuthLoggedIn   uint8 = 1
	AuthExpired    uint8 = 2
	AuthUnverified uint8 = 3
	AuthLoggedOut  uint8 = 4

	ServerStarting   uint8 = 0
	ServerReady      uint8 = 1
	ServerDegraded   uint8 = 2
	ServerRestarting uint8 = 3
	ServerStopped    uint8 = 4

	SessionActive   uint8 = 0
	SessionDetached uint8 = 1
	SessionResuming uint8 = 2
	SessionClosed   uint8 = 3

	TurnRunning          uint8 = 0
	TurnAwaitingApproval uint8 = 1
	TurnInterrupting     uint8 = 2
	TurnCompleted        uint8 = 3
	TurnFailed           uint8 = 4
	TurnCancelled        uint8 = 5
	TurnLost             uint8 = 6

	LevelL0 uint8 = 0
	LevelL1 uint8 = 1
	LevelL2 uint8 = 2

	LeaseStatusActive   = "active"
	LeaseStatusReleased = "released"
	LeaseStatusLost     = "lost"
)

// Error sentinels returned by Store and Tx operations.
var (
	ErrNotFound                 = errors.New("journal: record not found")
	ErrConflict                 = errors.New("journal: unique constraint conflict")
	ErrActiveTurnExists         = errors.New("journal: session already has an active turn")
	ErrSingleSlotNativeConflict = errors.New("journal: single_slot_native conflict")
	ErrActiveLeaseConflict      = errors.New("journal: active lease lock conflict")
	ErrGenerationMismatch       = errors.New("journal: account generation mismatch")
	ErrUnsupportedSchemaVersion = errors.New("journal: unsupported schema version")
	ErrClosed                   = errors.New("journal: store closed")
	ErrInvalidInput             = errors.New("journal: invalid input")
	ErrInvalidDigest            = errors.New("journal: request digest must be 32 bytes")
)

// RedactFunc scrubs dynamic secrets (such as exact-literal tokens registered in
// activity.Redactor) before pkg/activity.RedactText runs.
type RedactFunc func(string) string

// Options configures Open.
type Options struct {
	Clock       state.Clock
	Redact      RedactFunc
	BusyTimeout time.Duration
}

// Tx wraps an active BEGIN IMMEDIATE SQLite transaction on the Store's single
// writer connection.
type Tx struct {
	tx    *sql.Tx
	store *Store
	now   int64
}

// AccountRecord mirrors the accounts table.
type AccountRecord struct {
	AccountID      string
	Provider       string
	IsolationMode  uint8
	ProfileDir     string
	Generation     int64
	AuthState      uint8
	IdentityDigest string
	Quarantined    bool
	QuarantineNote string
	BackendEnvRef  string
	CreatedAt      int64
	UpdatedAt      int64
}

// ServerRecord mirrors the servers table.
type ServerRecord struct {
	ServerID        string
	Dialect         string
	Provider        string
	AccountID       string
	IsolationScope  string
	State           uint8
	RestartAttempts uint64
	LastError       string
	PID             int
	PGID            int
	OSStartTime     uint64
	StartedAt       int64
	UpdatedAt       int64
}

// SessionRecord mirrors the sessions table.
type SessionRecord struct {
	SessionID         string
	ServerID          string
	AccountID         string
	Provider          string
	Dialect           string
	AccountGeneration int64
	NativeID          string
	IsolationMode     uint8
	CWD               string
	State             uint8
	CreatedAt         int64
	UpdatedAt         int64
}

// TurnRecord mirrors the turns table.
type TurnRecord struct {
	TurnID            string
	SessionID         string
	ServerID          string
	AccountID         string
	AccountGeneration int64
	Principal         string
	RequestID         string
	RequestDigest     [32]byte
	State             uint8
	CommittedOutput   bool
	ErrorCode         string
	ErrorMessage      string
	StartedAt         int64
	CompletedAt       *int64
	UpdatedAt         int64
}

// TurnTransition updates an existing turn and appends redacted activities in
// one atomic transaction before invoking an optional post-commit callback.
type TurnTransition struct {
	TurnID        string
	ExpectedGen   int64
	ExpectedState *uint8
	NextState     uint8
	Committed     bool
	ErrorCode     string
	ErrorMessage  string
	CompletedAt   *int64
	Activities    []ActivityRecord
}

// LeaseRecord mirrors the leases table.
type LeaseRecord struct {
	LeaseID     string
	ServerID    string
	TurnID      string
	PID         int
	PGID        int
	OSStartTime uint64
	LockKey     string
	Status      string
	AcquiredAt  int64
	ReleasedAt  *int64
}

// ActivityRecord mirrors the activities table.
type ActivityRecord struct {
	Seq       int64
	TS        int64
	ServerID  string
	SessionID string
	TurnID    string
	AccountID string
	Provider  string
	Dialect   string
	Level     uint8
	Kind      string
	Payload   json.RawMessage
	Raw       json.RawMessage
	Redacted  bool
}

// ActivityFilter filters ReadFrom queries. Nil MaxLevel matches all levels.
type ActivityFilter struct {
	ServerID  string
	SessionID string
	TurnID    string
	AccountID string
	MaxLevel  *uint8
	Kinds     []string
}

// LevelPtr returns a pointer to level for ActivityFilter.MaxLevel.
func LevelPtr(level uint8) *uint8 {
	v := level
	return &v
}

// ImportCheckpointRecord mirrors the import_checkpoints table.
type ImportCheckpointRecord struct {
	CheckpointID   string
	Provider       string
	AccountID      string
	SourcePathHash string
	CursorToken    string
	ItemsImported  int64
	LastDigest     string
	UpdatedAt      int64
}

// ReconcileReport summarizes startup crash reconciliation changes.
type ReconcileReport struct {
	CheckedLeases      int
	LostLeases         int
	LostTurns          int
	DetachedServers    int
	DetachedSessions   int
	StaleLocksReleased int
}

func isTurnActive(st uint8) bool {
	return st <= TurnInterrupting
}

func isTurnTerminal(st uint8) bool {
	return st >= TurnCompleted && st <= TurnLost
}
