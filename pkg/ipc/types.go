// Package ipc implements an owner-only local AF_UNIX NDJSON IPC server and
// client with cross-platform peer credential verification, bounded framing,
// and non-blocking event streaming.
package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const (
	// DefaultMaxFrameBytes bounds a single NDJSON request or response frame (1 MiB).
	DefaultMaxFrameBytes = 1 << 20
	// DefaultMaxJSONDepth bounds JSON nesting depth on incoming frames.
	DefaultMaxJSONDepth = 64
	// MaxSocketPathBytes enforces macOS sockaddr_un.sun_path length (103 bytes + NUL).
	MaxSocketPathBytes = 103
	// DefaultSubscribeBuffer bounds per-subscriber outbound event queues.
	DefaultSubscribeBuffer = 256
	// DefaultDialTimeout bounds initial UDS connection dialing when unspecified.
	DefaultDialTimeout = 5 * time.Second
)

// Canonical IPC method names.
const (
	MethodPing            = "runtime.ping"
	MethodPS              = "runtime.ps"
	MethodProbe           = "runtime.probe"
	MethodTurnRun         = "turn.run"
	MethodTurnCancel      = "turn.cancel"
	MethodEventsSubscribe = "events.subscribe"
)

// Sentinel errors returned by ipc Server, Client, and Framer.
var (
	ErrUnsupportedPlatform = errors.New("ipc: unsupported platform")
	ErrInvalidSocketPath   = errors.New("ipc: invalid socket path")
	ErrSocketPathTooLong   = errors.New("ipc: socket path exceeds 103 bytes")
	ErrSymlinkSocket       = errors.New("ipc: symlink socket path refused")
	ErrNotSocket           = errors.New("ipc: existing non-socket path refused")
	ErrSocketInUse         = errors.New("ipc: socket already in use")
	ErrPeerUIDMismatch     = errors.New("ipc: peer uid does not match owner")
	ErrFrameTooLarge       = errors.New("ipc: frame exceeds maximum size")
	ErrDepthExceeded       = errors.New("ipc: JSON nesting depth exceeded")
	ErrInvalidJSON         = errors.New("ipc: invalid JSON frame")
	ErrServerClosed        = errors.New("ipc: server closed")
	ErrClientClosed        = errors.New("ipc: client closed")
	ErrMethodNotFound      = errors.New("ipc: method not found")
	ErrInvalidParams       = errors.New("ipc: invalid parameters")
	ErrResponseIDMismatch  = errors.New("ipc: response id mismatch")
)

// Handler serves local IPC calls without coupling pkg/ipc to pkg/runtime.
type Handler interface {
	Ping(ctx context.Context) (PingResult, error)
	ListServers(ctx context.Context) (PSResult, error)
	ProbeAccount(ctx context.Context, req ProbeRequest) (ProbeResult, error)
	CancelTurn(ctx context.Context, req CancelTurnRequest) (CancelTurnResult, error)
	Subscribe(ctx context.Context, req SubscribeRequest) (<-chan Event, error)
}

// TurnRunner is an optional extension interface that Handler implementations may
// satisfy to serve turn.run over IPC.
type TurnRunner interface {
	RunTurn(ctx context.Context, req RunTurnRequest) (RunTurnResult, error)
}

// ServerConfig configures an owner-only AF_UNIX NDJSON Server.
type ServerConfig struct {
	SocketPath      string
	Handler         Handler
	MaxFrameBytes   int
	MaxJSONDepth    int
	SubscribeBuffer int
}

// ClientOption configures ipc.Dial.
type ClientOption func(*clientConfig)

type clientConfig struct {
	maxFrameBytes int
	maxJSONDepth  int
	dialTimeout   time.Duration
}

// WithMaxFrameBytes overrides the client's maximum NDJSON response frame size.
func WithMaxFrameBytes(n int) ClientOption {
	return func(c *clientConfig) {
		if n > 0 {
			c.maxFrameBytes = n
		}
	}
}

// WithMaxJSONDepth overrides the client's maximum JSON nesting depth.
func WithMaxJSONDepth(n int) ClientOption {
	return func(c *clientConfig) {
		if n > 0 {
			c.maxJSONDepth = n
		}
	}
}

// WithDialTimeout overrides the client's UDS dial timeout.
func WithDialTimeout(d time.Duration) ClientOption {
	return func(c *clientConfig) {
		if d > 0 {
			c.dialTimeout = d
		}
	}
}

// Request is a single NDJSON request frame sent from Client to Server.
type Request struct {
	ID     string          `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

// RPCError is a structured error returned in an IPC Response.
type RPCError struct {
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
}

func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code != "" {
		return fmt.Sprintf("ipc: %s: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("ipc: %s", e.Message)
}

// Response is a single NDJSON response or stream frame sent from Server to Client.
type Response struct {
	ID     string          `json:"id,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *RPCError       `json:"error,omitempty"`
	Event  *Event          `json:"event,omitempty"`
	Lagged *LagNotice      `json:"lagged,omitempty"`
	Done   bool            `json:"done,omitempty"`
}

// PingResult reports daemon liveness.
type PingResult struct {
	OK        bool   `json:"ok"`
	Version   string `json:"version,omitempty"`
	PID       int    `json:"pid,omitempty"`
	Timestamp int64  `json:"timestamp,omitempty"`
}

// AccountSummary mirrors a runtime account summary without importing pkg/runtime.
type AccountSummary struct {
	AccountID  string `json:"account_id"`
	Provider   string `json:"provider"`
	Generation int64  `json:"generation"`
	AuthState  string `json:"auth_state"`
	Mode       string `json:"mode"`
}

// ServerSummary mirrors a managed server snapshot without importing pkg/runtime.
type ServerSummary struct {
	ServerID        string `json:"server_id"`
	Dialect         string `json:"dialect"`
	Provider        string `json:"provider"`
	AccountID       string `json:"account_id"`
	IsolationScope  string `json:"isolation_scope"`
	State           string `json:"state"`
	PID             int    `json:"pid"`
	PGID            int    `json:"pgid"`
	RestartAttempts uint64 `json:"restart_attempts"`
	LastError       string `json:"last_error,omitempty"`
}

// PSResult summarizes registered accounts, active servers, leases, and approvals.
type PSResult struct {
	Accounts         []AccountSummary `json:"accounts"`
	Servers          []ServerSummary  `json:"servers"`
	ActiveLeases     int              `json:"active_leases"`
	PendingApprovals int              `json:"pending_approvals"`
}

// ProbeRequest specifies parameters for runtime.probe.
type ProbeRequest struct {
	AccountID     string `json:"account_id,omitempty"`
	Provider      string `json:"provider,omitempty"`
	Mode          string `json:"mode,omitempty"`
	Cached        bool   `json:"cached,omitempty"`
	IncludeModels bool   `json:"include_models,omitempty"`
	NoPersist     bool   `json:"no_persist,omitempty"`
}

// ProbeObservation describes one quota/auth probe observation.
type ProbeObservation struct {
	AccountID    string          `json:"account_id"`
	Provider     string          `json:"provider"`
	Scope        string          `json:"scope"`
	ScopeKey     string          `json:"scope_key,omitempty"`
	Source       string          `json:"source"`
	Availability string          `json:"availability"`
	WindowStatus string          `json:"window_status,omitempty"`
	RemainingBP  *int64          `json:"remaining_bp,omitempty"`
	Stale        bool            `json:"stale,omitempty"`
	LastError    string          `json:"last_error,omitempty"`
	Details      json.RawMessage `json:"details,omitempty"`
}

// ProbeResult holds the observations returned by runtime.probe.
type ProbeResult struct {
	Observations []ProbeObservation `json:"observations"`
}

// CancelTurnRequest identifies a turn to cancel via turn.cancel.
type CancelTurnRequest struct {
	TurnID string `json:"turn_id"`
}

// CancelTurnResult reports the outcome of turn.cancel.
type CancelTurnResult struct {
	TurnID    string `json:"turn_id"`
	Cancelled bool   `json:"cancelled"`
}

// RunTurnRequest specifies parameters for turn.run.
type RunTurnRequest struct {
	TurnID     string `json:"turn_id,omitempty"`
	SessionID  string `json:"session_id,omitempty"`
	AccountID  string `json:"account_id,omitempty"`
	Provider   string `json:"provider,omitempty"`
	Mode       string `json:"mode,omitempty"`
	CWD        string `json:"cwd,omitempty"`
	Model      string `json:"model,omitempty"`
	BinaryPath string `json:"binary_path,omitempty"`
	Principal  string `json:"principal,omitempty"`
	RequestID  string `json:"request_id,omitempty"`
	Prompt     string `json:"prompt"`
}

// OutputConflict mirrors dialect.OutputConflict without importing pkg/dialect.
type OutputConflict struct {
	ThreadID     string `json:"thread_id,omitempty"`
	NativeTurnID string `json:"native_turn_id,omitempty"`
	ItemID       string `json:"item_id"`
	DeltaSHA256  string `json:"delta_sha256"`
	DeltaBytes   int64  `json:"delta_bytes"`
	ItemSHA256   string `json:"item_sha256"`
	ItemBytes    int64  `json:"item_bytes"`
}

// RunTurnOutcome mirrors dialect.TurnResult without importing pkg/dialect.
type RunTurnOutcome struct {
	Status            string          `json:"status"`
	Summary           string          `json:"summary,omitempty"`
	SummaryTruncated  bool            `json:"summary_truncated,omitempty"`
	Output            string          `json:"output,omitempty"`
	OutputSource      string          `json:"output_source,omitempty"`
	OutputItemID      string          `json:"output_item_id,omitempty"`
	OutputBytes       int64           `json:"output_bytes,omitempty"`
	OutputTruncated   bool            `json:"output_truncated,omitempty"`
	Error             string          `json:"error,omitempty"`
	ErrorCode         string          `json:"error_code,omitempty"`
	StopReason        string          `json:"stop_reason,omitempty"`
	Conflict          *OutputConflict `json:"conflict,omitempty"`
	Usage             json.RawMessage `json:"usage,omitempty"`
	PermissionDenials json.RawMessage `json:"permission_denials,omitempty"`
}

// RunTurnResult reports the terminal outcome of turn.run.
type RunTurnResult struct {
	TurnID          string         `json:"turn_id"`
	SessionID       string         `json:"session_id"`
	State           string         `json:"state"`
	CommittedOutput bool           `json:"committed_output"`
	Deduplicated    bool           `json:"deduplicated"`
	Summary         string         `json:"summary,omitempty"`
	OutputSource    string         `json:"output_source,omitempty"`
	StopReason      string         `json:"stop_reason,omitempty"`
	Error           string         `json:"error,omitempty"`
	ErrorCode       string         `json:"error_code,omitempty"`
	Result          RunTurnOutcome `json:"result"`
}

// SubscribeRequest configures events.subscribe filtering and replay cursor.
type SubscribeRequest struct {
	AfterSeq  int64    `json:"after_seq,omitempty"`
	ServerID  string   `json:"server_id,omitempty"`
	SessionID string   `json:"session_id,omitempty"`
	TurnID    string   `json:"turn_id,omitempty"`
	AccountID string   `json:"account_id,omitempty"`
	MaxLevel  *uint8   `json:"max_level,omitempty"`
	Kinds     []string `json:"kinds,omitempty"`
}

// Event is a redacted activity envelope streamed by events.subscribe.
type Event struct {
	Seq       int64           `json:"seq"`
	TS        int64           `json:"ts,omitempty"`
	ServerID  string          `json:"server_id,omitempty"`
	SessionID string          `json:"session_id,omitempty"`
	TurnID    string          `json:"turn_id,omitempty"`
	AccountID string          `json:"account_id,omitempty"`
	Provider  string          `json:"provider,omitempty"`
	Dialect   string          `json:"dialect,omitempty"`
	Level     uint8           `json:"level"`
	Kind      string          `json:"kind"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Redacted  bool            `json:"redacted"`
}

// LagNotice informs a slow subscriber that intermediate events were dropped.
type LagNotice struct {
	Dropped       uint64 `json:"dropped"`
	MissedFromSeq int64  `json:"missed_from_seq,omitempty"`
	LastMissedSeq int64  `json:"last_missed_seq,omitempty"`
}

// StreamMessage delivers either a live/replayed Event or a LagNotice from Subscribe.
type StreamMessage struct {
	Event  *Event     `json:"event,omitempty"`
	Lagged *LagNotice `json:"lagged,omitempty"`
}
