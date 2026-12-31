// Package dialect defines provider-agnostic wire-protocol interfaces and shared
// emission helpers for ianus-go agent transports. It deliberately does not
// import pkg/proc, pkg/approval, pkg/account, or pkg/journal so Wave 2 packages
// stay decoupled and pkg/runtime adapts concrete types at composition time.
package dialect

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/state"
)

// DialectID identifies a versioned wire protocol dialect.
type DialectID string

const (
	DialectCodexApp     DialectID = "codexapp-v1"
	DialectACP          DialectID = "acp-v1"
	DialectClaudeStream DialectID = "claudestream-v1"
	DialectClaudeACP    DialectID = "claude-acp-v1"
)

// Provider identifies a supported CLI agent provider.
type Provider string

const (
	ProviderCodex  Provider = "codex"
	ProviderAgy    Provider = "agy"
	ProviderGrok   Provider = "grok"
	ProviderClaude Provider = "claude"
	ProviderGemini Provider = "gemini"
)

// Default client identification sent during protocol handshakes.
const (
	DefaultClientName    = "ianus-go"
	DefaultClientVersion = "1.1.2"
)

// Frame direction labels stored on L2 raw.frame payload metadata.
const (
	DirectionClientToServer = "client_to_server"
	DirectionServerToClient = "server_to_client"
)

// Capabilities reports protocol features supported by a dialect.
type Capabilities struct {
	Resume      bool     `json:"resume"`
	Fork        bool     `json:"fork"`
	Approvals   bool     `json:"approvals"`
	Interrupt   bool     `json:"interrupt"`
	Streaming   bool     `json:"streaming"`
	Usage       bool     `json:"usage"`
	AuthMethods []string `json:"auth_methods,omitempty"`
}

// LaunchPlan describes a subprocess command without importing pkg/proc.
type LaunchPlan struct {
	Binary string
	Args   []string
	Env    []string
	Dir    string
}

// Profile carries the resolved isolation settings required by BuildLaunchPlan
// without coupling pkg/dialect to pkg/account.
type Profile struct {
	AccountID      string
	Provider       Provider
	Mode           state.IsolationMode
	IsolationScope string
	VendorHome     string
	HomeDir        string
	XDGConfigDir   string
	XDGDataDir     string
	XDGCacheDir    string
	XDGStateDir    string
	TmpDir         string
	AgyAppDataRel  string
	GrokLeaderSock string
	Env            []string
}

// LaunchOptions configures provider command arguments.
type LaunchOptions struct {
	BinaryPath      string
	CWD             string
	Model           string
	ReasoningEffort string
	AdditionalDirs  []string
	NoPersistence   bool
	ClaudeBare      bool
	ExtraFlags      []string
}

// Transport supplies bidirectional byte streams for an attached server process.
type Transport struct {
	ReadCloser  io.ReadCloser
	WriteCloser io.WriteCloser
	StderrRing  func() []byte
}

// ServerInfo captures normalized metadata returned by Initialize.
type ServerInfo struct {
	Name            string          `json:"name"`
	Version         string          `json:"version,omitempty"`
	ProtocolVersion string          `json:"protocol_version,omitempty"`
	Capabilities    Capabilities    `json:"capabilities"`
	CodexHome       string          `json:"codex_home,omitempty"`
	PlatformFamily  string          `json:"platform_family,omitempty"`
	PlatformOS      string          `json:"platform_os,omitempty"`
	AuthMethods     []string        `json:"auth_methods,omitempty"`
	Meta            json.RawMessage `json:"meta,omitempty"`
}

// StartSessionRequest starts a new native provider session or thread.
type StartSessionRequest struct {
	SessionID string
	CWD       string
	Model     string
	Env       map[string]string
}

// ResumeSessionRequest reattaches to an existing native session or thread.
type ResumeSessionRequest struct {
	SessionID string
	NativeID  string
	CWD       string
}

// ForkSessionRequest forks an existing native session into a new native session.
type ForkSessionRequest struct {
	SessionID      string
	SourceNativeID string
	CWD            string
	Model          string
	Env            map[string]string
}

// StartTurnRequest executes one prompt turn inside an active session.
type StartTurnRequest struct {
	SessionID string
	NativeID  string
	TurnID    string
	Prompt    string
	Model     string
}

// OutputSource identifies the provenance of TurnResult.Output.
type OutputSource string

const (
	OutputNone          OutputSource = "none"
	OutputVerified      OutputSource = "verified"
	OutputItemCompleted OutputSource = "item_completed"
	OutputDeltaOnly     OutputSource = "delta_only"
	OutputResultFrame   OutputSource = "result_frame"
	OutputConflict      OutputSource = "conflict"
)

// OutputConflictDetail records raw-byte provenance when streamed deltas contradict
// an authoritative item/completed text payload for the same agentMessage item.
// Named OutputConflictDetail because OutputConflict is the OutputSource constant.
type OutputConflictDetail struct {
	ThreadID     string `json:"thread_id,omitempty"`
	NativeTurnID string `json:"native_turn_id,omitempty"`
	ItemID       string `json:"item_id"`
	DeltaSHA256  string `json:"delta_sha256"`
	DeltaBytes   int64  `json:"delta_bytes"`
	ItemSHA256   string `json:"item_sha256"`
	ItemBytes    int64  `json:"item_bytes"`
}

// TurnResult reports the terminal outcome of a turn.
type TurnResult struct {
	Status            string                `json:"status"`
	Summary           string                `json:"summary,omitempty"`
	Output            string                `json:"output,omitempty"`
	OutputSource      OutputSource          `json:"output_source,omitempty"`
	OutputItemID      string                `json:"output_item_id,omitempty"`
	OutputBytes       int64                 `json:"output_bytes,omitempty"`
	OutputTruncated   bool                  `json:"output_truncated,omitempty"`
	SummaryTruncated  bool                  `json:"summary_truncated,omitempty"`
	Error             string                `json:"error,omitempty"`
	ErrorCode         string                `json:"error_code,omitempty"`
	StopReason        string                `json:"stop_reason,omitempty"`
	Conflict          *OutputConflictDetail `json:"conflict,omitempty"`
	Usage             json.RawMessage       `json:"usage,omitempty"`
	PermissionDenials json.RawMessage       `json:"permission_denials,omitempty"`
}

// ApprovalDecisionKind selects how a reverse approval prompt is resolved.
type ApprovalDecisionKind uint8

const (
	ApprovalAllowOnce ApprovalDecisionKind = iota
	ApprovalAllowSession
	ApprovalDeny
	ApprovalCancel
)

// ApprovalOption describes one choice presented by the provider.
type ApprovalOption struct {
	OptionID string `json:"option_id"`
	Label    string `json:"label"`
	Kind     string `json:"kind"`
}

// ApprovalRequest represents a normalized reverse approval or tool prompt.
type ApprovalRequest struct {
	TurnID          string
	NativeRequestID string
	Kind            string
	Summary         string
	Options         []ApprovalOption
	Raw             json.RawMessage
}

// ApprovalDecision carries the caller's resolution for an ApprovalRequest.
type ApprovalDecision struct {
	Kind     ApprovalDecisionKind
	OptionID string
	Reason   string
	Actor    string
	Answers  map[string]any
}

// ApprovalHandler resolves reverse approval requests without coupling dialects
// to pkg/approval.
type ApprovalHandler interface {
	HandleApproval(ctx context.Context, req ApprovalRequest) (ApprovalDecision, error)
}

// ApprovalHandlerFunc adapts a function to ApprovalHandler.
type ApprovalHandlerFunc func(ctx context.Context, req ApprovalRequest) (ApprovalDecision, error)

// HandleApproval invokes f.
func (f ApprovalHandlerFunc) HandleApproval(ctx context.Context, req ApprovalRequest) (ApprovalDecision, error) {
	return f(ctx, req)
}

// EventSink receives redacted L0/L1/L2 activity envelopes.
type EventSink interface {
	Emit(env activity.Envelope)
}

// EventSinkFunc adapts a function to EventSink.
type EventSinkFunc func(env activity.Envelope)

// Emit invokes f.
func (f EventSinkFunc) Emit(env activity.Envelope) {
	f(env)
}

// Callbacks wires dialect events and reverse requests back into the runtime.
type Callbacks struct {
	Sink          EventSink
	OnFirstOutput func(turnID string)
	Approvals     ApprovalHandler
	OnAuthError   func(provider Provider, err error)
	OnProtocolErr func(err error, raw json.RawMessage)
	// OnQuotaSignal receives raw provider quota/account notifications
	// (e.g. codex account/rateLimits/updated, account/updated, account/login/completed)
	// so pkg/runtime routes them through the proved quota reducer without
	// coupling pkg/dialect to pkg/quota.
	OnQuotaSignal func(provider Provider, method string, raw json.RawMessage)
}

// AttachOptions configures a dialect SessionClient attached to a Transport.
type AttachOptions struct {
	ServerID      string
	AccountID     string
	ClientName    string
	ClientVersion string
	MaxFrameBytes int
	MaxJSONDepth  int
	Redactor      *activity.Redactor
	Clock         state.Clock
}

// SessionClient drives one attached provider server process.
type SessionClient interface {
	Initialize(ctx context.Context) (ServerInfo, error)
	StartSession(ctx context.Context, req StartSessionRequest) (nativeID string, err error)
	ResumeSession(ctx context.Context, req ResumeSessionRequest) error
	CloseSession(ctx context.Context, nativeID string) error
	StartTurn(ctx context.Context, req StartTurnRequest) (TurnResult, error)
	CancelTurn(ctx context.Context, nativeID, turnID string) error
	Close() error
	Done() <-chan struct{}
}

// ForkClient is an optional interface implemented by SessionClient dialects
// that support native session forking (for example ACP session/fork).
type ForkClient interface {
	ForkSession(ctx context.Context, req ForkSessionRequest) (nativeID string, err error)
}

// Dialect implements launch planning and wire attachment for one provider dialect.
type Dialect interface {
	ID() DialectID
	Provider() Provider
	ProtocolVersion() string
	Capabilities() Capabilities
	BuildLaunchPlan(profile Profile, opts LaunchOptions) (LaunchPlan, error)
	Attach(ctx context.Context, tr Transport, cb Callbacks, opts AttachOptions) (SessionClient, error)
}

// Error sentinels returned by dialect implementations.
var (
	ErrAuthRequired          = errors.New("dialect: authentication required")
	ErrMethodNotFound        = errors.New("dialect: method not found")
	ErrInvalidLaunchConfig   = errors.New("dialect: invalid launch configuration")
	ErrUnsupported           = errors.New("dialect: unsupported operation")
	ErrUnsupportedCapability = fmt.Errorf("%w: capability not supported", ErrUnsupported)
	ErrProtocol              = errors.New("dialect: protocol error")
	ErrTurnInProgress        = errors.New("dialect: turn already in progress")
	ErrTurnNotFound          = errors.New("dialect: turn not found")
	ErrClientClosed          = errors.New("dialect: client closed")
)

// AuthError indicates the provider rejected an operation with an auth-required error.
type AuthError struct {
	Provider Provider
	Code     int
	Message  string
	Data     json.RawMessage
}

// Error implements the error interface.
func (e *AuthError) Error() string {
	return fmt.Sprintf("%s (%s, code %d): %s", ErrAuthRequired, e.Provider, e.Code, e.Message)
}

// Unwrap returns ErrAuthRequired for errors.Is checks.
func (e *AuthError) Unwrap() error {
	return ErrAuthRequired
}

// MethodNotFoundError indicates the provider did not recognize an RPC method.
type MethodNotFoundError struct {
	Provider Provider
	Method   string
	Code     int
	Message  string
}

// Error implements the error interface.
func (e *MethodNotFoundError) Error() string {
	return fmt.Sprintf("%s (%s %q, code %d): %s", ErrMethodNotFound, e.Provider, e.Method, e.Code, e.Message)
}

// Unwrap returns ErrMethodNotFound for errors.Is checks.
func (e *MethodNotFoundError) Unwrap() error {
	return ErrMethodNotFound
}
