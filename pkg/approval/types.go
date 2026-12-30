// Package approval implements the owner-bound, single-use, parallel
// bidirectional approval and elicitation router for ianus-go.
package approval

import (
	"encoding/json"
	"errors"
	"time"
)

// ApprovalOption describes a selectable option presented to an approver.
type ApprovalOption struct {
	OptionID string `json:"option_id"`
	Label    string `json:"label"`
	Kind     string `json:"kind"` // allow_once | allow_session | reject_once | reject_always
}

// PendingRequest captures an inbound approval or elicitation awaiting a decision.
type PendingRequest struct {
	ApprovalID      string
	ServerID        string
	SessionID       string
	TurnID          string
	AccountID       string
	Generation      int64
	NativeRequestID string
	Kind            string // command_exec | file_change | permissions | elicitation | tool_permission | user_input
	Summary         string
	Options         []ApprovalOption
	RawPayload      json.RawMessage
	CreatedAt       time.Time
}

// DecisionKind enumerates valid terminal approval decisions.
type DecisionKind uint8

const (
	DecisionAllowOnce DecisionKind = iota
	DecisionAllowSession
	DecisionDeny
	DecisionCancel
)

// Valid reports whether k is a recognized DecisionKind value.
func (k DecisionKind) Valid() bool {
	switch k {
	case DecisionAllowOnce, DecisionAllowSession, DecisionDeny, DecisionCancel:
		return true
	}
	return false
}

// String returns a human-readable label for k.
func (k DecisionKind) String() string {
	switch k {
	case DecisionAllowOnce:
		return "allow_once"
	case DecisionAllowSession:
		return "allow_session"
	case DecisionDeny:
		return "deny"
	case DecisionCancel:
		return "cancel"
	}
	return "unknown"
}

// Decision carries the approver's choice and optional structured answers.
type Decision struct {
	Kind     DecisionKind
	OptionID string
	Reason   string
	Actor    string // must match expected owner principal when set
	Answers  map[string]any
}

// CallerOwner binds an approval ticket to its owning session, turn, account
// generation, and principal.
type CallerOwner struct {
	SessionID  string
	TurnID     string
	AccountID  string
	Generation int64
	Principal  string
}

// Result is delivered once on the channel returned by Register.
type Result struct {
	Decision Decision
	Err      error
}

// Filter restricts Pending snapshot queries. Empty fields match all entries.
type Filter struct {
	ServerID  string
	SessionID string
	TurnID    string
	AccountID string
	Kind      string
}

var (
	ErrApprovalNotFound        = errors.New("approval: not found")
	ErrApprovalAlreadyResolved = errors.New("approval: already resolved")
	ErrApprovalOwnerMismatch   = errors.New("approval: owner mismatch")
	ErrServerLost              = errors.New("approval: server lost")
	ErrTurnCancelled           = errors.New("approval: turn cancelled")
	ErrInvalidRequest          = errors.New("approval: invalid request")
)
