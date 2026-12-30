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
const SchemaVersion = 2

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

	ProbeScopeAccount   = "account"
	ProbeScopeModel     = "model"
	ProbeScopeWorkspace = "workspace"

	ProbeSourceWarmRPC       = "warm_rpc"
	ProbeSourceCLIJSON       = "cli_json"
	ProbeSourcePassiveSignal = "passive_signal"
	ProbeSourcePluginHTTP    = "plugin_http"

	ProbeAvailObserved     = "observed"
	ProbeAvailUnconfigured = "unconfigured"
	ProbeAvailUnavailable  = "unavailable"
	ProbeAvailUnsupported  = "unsupported"
	ProbeAvailError        = "error"

	WindowUnknown   uint8 = 0
	WindowAvailable uint8 = 1
	WindowLow       uint8 = 2
	WindowExhausted uint8 = 3

	CooldownNone     uint8 = 0
	CooldownQuota429 uint8 = 1
	CooldownTimeout  uint8 = 2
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
	AccountID      string `json:"account_id"`
	Provider       string `json:"provider"`
	IsolationMode  uint8  `json:"isolation_mode"`
	ProfileDir     string `json:"profile_dir"`
	Generation     int64  `json:"generation"`
	AuthState      uint8  `json:"auth_state"`
	IdentityDigest string `json:"identity_digest"`
	Quarantined    bool   `json:"quarantined"`
	QuarantineNote string `json:"quarantine_note"`
	BackendEnvRef  string `json:"backend_env_ref"`
	CreatedAt      int64  `json:"created_at"`
	UpdatedAt      int64  `json:"updated_at"`
}

// ServerRecord mirrors the servers table.
type ServerRecord struct {
	ServerID        string `json:"server_id"`
	Dialect         string `json:"dialect"`
	Provider        string `json:"provider"`
	AccountID       string `json:"account_id"`
	IsolationScope  string `json:"isolation_scope"`
	State           uint8  `json:"state"`
	RestartAttempts uint64 `json:"restart_attempts"`
	LastError       string `json:"last_error"`
	PID             int    `json:"pid"`
	PGID            int    `json:"pgid"`
	OSStartTime     uint64 `json:"os_start_time"`
	StartedAt       int64  `json:"started_at"`
	UpdatedAt       int64  `json:"updated_at"`
}

// SessionRecord mirrors the sessions table.
type SessionRecord struct {
	SessionID         string `json:"session_id"`
	ServerID          string `json:"server_id"`
	AccountID         string `json:"account_id"`
	Provider          string `json:"provider"`
	Dialect           string `json:"dialect"`
	AccountGeneration int64  `json:"account_generation"`
	NativeID          string `json:"native_id"`
	IsolationMode     uint8  `json:"isolation_mode"`
	CWD               string `json:"cwd"`
	State             uint8  `json:"state"`
	CreatedAt         int64  `json:"created_at"`
	UpdatedAt         int64  `json:"updated_at"`
}

// TurnRecord mirrors the turns table.
type TurnRecord struct {
	TurnID            string   `json:"turn_id"`
	SessionID         string   `json:"session_id"`
	ServerID          string   `json:"server_id"`
	AccountID         string   `json:"account_id"`
	AccountGeneration int64    `json:"account_generation"`
	Principal         string   `json:"principal"`
	RequestID         string   `json:"request_id"`
	RequestDigest     [32]byte `json:"request_digest"`
	State             uint8    `json:"state"`
	CommittedOutput   bool     `json:"committed_output"`
	ErrorCode         string   `json:"error_code"`
	ErrorMessage      string   `json:"error_message"`
	StartedAt         int64    `json:"started_at"`
	CompletedAt       *int64   `json:"completed_at"`
	UpdatedAt         int64    `json:"updated_at"`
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
	LeaseID     string `json:"lease_id"`
	ServerID    string `json:"server_id"`
	TurnID      string `json:"turn_id"`
	PID         int    `json:"pid"`
	PGID        int    `json:"pgid"`
	OSStartTime uint64 `json:"os_start_time"`
	LockKey     string `json:"lock_key"`
	Status      string `json:"status"`
	AcquiredAt  int64  `json:"acquired_at"`
	ReleasedAt  *int64 `json:"released_at"`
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
// MaxSeq bounds seq inclusively (seq <= MaxSeq) when > 0; 0 means unbounded.
type ActivityFilter struct {
	ServerID  string
	SessionID string
	TurnID    string
	AccountID string
	MaxLevel  *uint8
	MaxSeq    int64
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
	CheckedLeases      int `json:"checked_leases"`
	LostLeases         int `json:"lost_leases"`
	LostTurns          int `json:"lost_turns"`
	DetachedServers    int `json:"detached_servers"`
	DetachedSessions   int `json:"detached_sessions"`
	StaleLocksReleased int `json:"stale_locks_released"`
}

// AccountProbeRecord mirrors the account_probes table.
// Nullable columns use pointer types (or nil slices) so SQL NULL never
// collapses to zero values.
type AccountProbeRecord struct {
	AccountID      string  `json:"account_id"`
	Scope          string  `json:"scope"`
	ScopeKey       string  `json:"scope_key"`
	Generation     int64   `json:"generation"`
	Source         string  `json:"source"`
	Availability   string  `json:"availability"`
	ObservedAt     int64   `json:"observed_at"`
	FetchedAt      int64   `json:"fetched_at"`
	TTLNS          int64   `json:"ttl_ns"`
	HasSnapshot    bool    `json:"has_snapshot"`
	Stale          bool    `json:"stale"`
	WindowStatus   uint8   `json:"window_status"`
	RemainingBP    *int64  `json:"remaining_bp,omitempty"`
	CooldownUntil  *int64  `json:"cooldown_until,omitempty"`
	CooldownKind   uint8   `json:"cooldown_kind"`
	AuthState      uint8   `json:"auth_state"`
	IdentityDigest string  `json:"identity_digest"`
	PlanType       *string `json:"plan_type,omitempty"`
	OrgType        *string `json:"org_type,omitempty"`
	RateLimitTier  *string `json:"rate_limit_tier,omitempty"`
	JWTUnverified  bool    `json:"jwt_unverified"`
	WindowsJSON    []byte  `json:"windows_json"`
	BalanceJSON    []byte  `json:"balance_json,omitempty"`
	LastError      string  `json:"last_error"`
	UpdatedAt      int64   `json:"updated_at"`
}

func isTurnActive(st uint8) bool {
	return st <= TurnInterrupting
}

func isTurnTerminal(st uint8) bool {
	return st >= TurnCompleted && st <= TurnLost
}
