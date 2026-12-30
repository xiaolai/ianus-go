package state

import (
	"errors"
	"fmt"
	"time"
)

// ServerState enumerates subprocess server lifecycle states.
// Numeric values match verification/state/vectors.json 1:1.
type ServerState uint8

const (
	ServerStarting   ServerState = 0
	ServerReady      ServerState = 1
	ServerDegraded   ServerState = 2
	ServerRestarting ServerState = 3
	ServerStopped    ServerState = 4
)

// String returns the canonical snake_case name of s.
func (s ServerState) String() string {
	switch s {
	case ServerStarting:
		return "starting"
	case ServerReady:
		return "ready"
	case ServerDegraded:
		return "degraded"
	case ServerRestarting:
		return "restarting"
	case ServerStopped:
		return "stopped"
	default:
		return fmt.Sprintf("ServerState(%d)", s)
	}
}

// ServerEvent enumerates events driving StepServer.
type ServerEvent uint8

const (
	EvServerHandshakeOK   ServerEvent = 0
	EvServerHandshakeFail ServerEvent = 1
	EvServerDegrade       ServerEvent = 2
	EvServerRecover       ServerEvent = 3
	EvServerCrash         ServerEvent = 4
	EvServerRetryTimer    ServerEvent = 5
	EvServerStop          ServerEvent = 6
	EvServerReapComplete  ServerEvent = 7
)

// AttemptOp describes how a server restart counter must change.
type AttemptOp uint8

const (
	AttemptKeep  AttemptOp = 0
	AttemptInc   AttemptOp = 1
	AttemptReset AttemptOp = 2
)

// SessionState enumerates session lifecycle states.
type SessionState uint8

const (
	SessionActive   SessionState = 0
	SessionDetached SessionState = 1
	SessionResuming SessionState = 2
	SessionClosed   SessionState = 3
)

// String returns the canonical snake_case name of s.
func (s SessionState) String() string {
	switch s {
	case SessionActive:
		return "active"
	case SessionDetached:
		return "detached"
	case SessionResuming:
		return "resuming"
	case SessionClosed:
		return "closed"
	default:
		return fmt.Sprintf("SessionState(%d)", s)
	}
}

// SessionEvent enumerates events driving StepSession.
type SessionEvent uint8

const (
	EvSessionServerLost  SessionEvent = 0
	EvSessionResumeStart SessionEvent = 1
	EvSessionResumeOK    SessionEvent = 2
	EvSessionResumeFail  SessionEvent = 3
	EvSessionClose       SessionEvent = 4
	EvSessionFence       SessionEvent = 5
)

// TurnState enumerates turn lifecycle states.
type TurnState uint8

const (
	TurnRunning          TurnState = 0
	TurnAwaitingApproval TurnState = 1
	TurnInterrupting     TurnState = 2
	TurnCompleted        TurnState = 3
	TurnFailed           TurnState = 4
	TurnCancelled        TurnState = 5
	TurnLost             TurnState = 6
)

// String returns the canonical snake_case name of t.
func (t TurnState) String() string {
	switch t {
	case TurnRunning:
		return "running"
	case TurnAwaitingApproval:
		return "awaiting_approval"
	case TurnInterrupting:
		return "interrupting"
	case TurnCompleted:
		return "completed"
	case TurnFailed:
		return "failed"
	case TurnCancelled:
		return "cancelled"
	case TurnLost:
		return "lost"
	default:
		return fmt.Sprintf("TurnState(%d)", t)
	}
}

// IsTerminal reports whether t is Completed, Failed, Cancelled, or Lost.
func (t TurnState) IsTerminal() bool {
	switch t {
	case TurnCompleted, TurnFailed, TurnCancelled, TurnLost:
		return true
	case TurnRunning, TurnAwaitingApproval, TurnInterrupting:
		return false
	default:
		return false
	}
}

// TurnEvent enumerates events driving StepTurn.
type TurnEvent uint8

const (
	EvTurnApprovalRequested TurnEvent = 0
	EvTurnApprovalResolved  TurnEvent = 1
	EvTurnFirstOutput       TurnEvent = 2
	EvTurnCancel            TurnEvent = 3
	EvTurnComplete          TurnEvent = 4
	EvTurnFail              TurnEvent = 5
	EvTurnServerLost        TurnEvent = 6
	EvTurnInterruptDone     TurnEvent = 7
)

// DedupResult is the outcome of turn request deduplication.
type DedupResult uint8

const (
	DedupAcceptNew      DedupResult = 0
	DedupReturnExisting DedupResult = 1
	DedupRejectConflict DedupResult = 2
)

// IsolationMode distinguishes isolated per-account profiles from native mode.
type IsolationMode uint8

const (
	IsolationIsolated IsolationMode = 0
	IsolationNative   IsolationMode = 1
)

// String returns the canonical snake_case name of m.
func (m IsolationMode) String() string {
	switch m {
	case IsolationIsolated:
		return "isolated"
	case IsolationNative:
		return "native"
	default:
		return fmt.Sprintf("IsolationMode(%d)", m)
	}
}

// AuthState represents an account's recorded authentication status.
type AuthState uint8

const (
	AuthUnknown    AuthState = 0
	AuthLoggedIn   AuthState = 1
	AuthExpired    AuthState = 2
	AuthUnverified AuthState = 3
	AuthLoggedOut  AuthState = 4
)

// String returns the canonical snake_case name of a.
func (a AuthState) String() string {
	switch a {
	case AuthUnknown:
		return "unknown"
	case AuthLoggedIn:
		return "logged_in"
	case AuthExpired:
		return "expired"
	case AuthUnverified:
		return "unverified"
	case AuthLoggedOut:
		return "logged_out"
	default:
		return fmt.Sprintf("AuthState(%d)", a)
	}
}

// AdmitReason identifies why AdmitAccount allowed or rejected an account.
type AdmitReason uint8

const (
	AdmitOK                    AdmitReason = 0
	AdmitInvalidInput          AdmitReason = 1
	AdmitQuarantined           AdmitReason = 2
	AdmitGenMismatch           AdmitReason = 3
	AdmitNotLoggedIn           AdmitReason = 4
	AdmitPathOverlap           AdmitReason = 5
	AdmitSingleSlotNativeTaken AdmitReason = 6
)

// ServerInput supplies inputs to StepServer.
type ServerInput struct {
	Current     ServerState
	Event       ServerEvent
	Attempts    uint64
	MaxAttempts uint64
}

// ServerDecision is the pure result of StepServer.
type ServerDecision struct {
	Valid          bool
	NextState      ServerState
	DetachSessions bool
	ReplayTurns    bool // formally proved always false
	AttemptOp      AttemptOp
}

// SessionInput supplies inputs to StepSession.
type SessionInput struct {
	Current        SessionState
	Event          SessionEvent
	GenMatch       bool
	NativeConflict bool
	Quarantined    bool
}

// SessionDecision is the pure result of StepSession.
type SessionDecision struct {
	Valid     bool
	NextState SessionState
	Fenced    bool
}

// TurnInput supplies inputs to StepTurn.
type TurnInput struct {
	Current          TurnState
	Event            TurnEvent
	Committed        bool
	PendingApprovals bool // true iff >=1 approval remains open after this resolve
}

// TurnDecision is the pure result of StepTurn.
type TurnDecision struct {
	Valid         bool
	NextState     TurnState
	NextCommitted bool // monotonic: true -> true
	ReplayAllowed bool // formally proved always false
	FailApprovals bool
}

// TurnRequestKey uniquely scopes turn idempotency deduplication.
type TurnRequestKey struct {
	Principal string
	SessionID string
	RequestID string
}

// AccountAdmitInput supplies inputs to AdmitAccount.
type AccountAdmitInput struct {
	Mode            IsolationMode
	AuthState       AuthState
	Quarantined     bool
	GenMatch        bool
	PathOverlap     bool
	NativeSlotTaken bool
}

// AccountAdmitDecision is the pure result of AdmitAccount.
type AccountAdmitDecision struct {
	Allowed bool
	Reason  AdmitReason
}

const (
	defaultBackoffBase = 500 * time.Millisecond
	defaultBackoffMax  = 30 * time.Second
)

// BackoffPolicy computes bounded exponential restart delay with zero global RNG.
type BackoffPolicy struct {
	Base        time.Duration // default 500ms
	Max         time.Duration // default 30s
	MaxAttempts uint64        // default 3
}

// Delay returns the bounded exponential delay for attempt (0-indexed).
func (p BackoffPolicy) Delay(attempt uint64) time.Duration {
	base := p.Base
	if base <= 0 {
		base = defaultBackoffBase
	}
	maxDelay := p.Max
	if maxDelay <= 0 {
		maxDelay = defaultBackoffMax
	}
	if maxDelay <= base {
		return maxDelay
	}
	delay := base
	for range attempt {
		if delay > maxDelay/2 {
			return maxDelay
		}
		delay *= 2
	}
	return delay
}

// Error sentinels returned by state-enforcing layers.
var (
	ErrInvalidTransition        = errors.New("state: invalid transition")
	ErrGenerationMismatch       = errors.New("state: account generation mismatch")
	ErrDuplicateConflict        = errors.New("state: duplicate request_id with conflicting digest")
	ErrSingleSlotNativeConflict = errors.New("state: single_slot_native conflict")
	ErrAccountQuarantined       = errors.New("state: account quarantined")
	ErrAccountUnauthenticated   = errors.New("state: account not logged in")
	ErrPathOverlap              = errors.New("state: profile paths overlap or nest")
)
