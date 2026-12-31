package activity

import (
	"encoding/json"
	"slices"
	"time"
)

// Level classifies Activity Stream verbosity.
type Level uint8

const (
	// LevelL0 covers lifecycle transitions, errors, and lag/health markers.
	LevelL0 Level = 0
	// LevelL1 covers normalized semantic events.
	LevelL1 Level = 1
	// LevelL2 covers redacted raw wire frames verbatim.
	LevelL2 Level = 2
)

// Kind identifies the semantic type of an Envelope.
type Kind string

const (
	KindServerState      Kind = "server.state"
	KindSessionState     Kind = "session.state"
	KindTurnStarted      Kind = "turn.started"
	KindTurnCompleted    Kind = "turn.completed"
	KindTurnFailed       Kind = "turn.failed"
	KindTurnCancelled    Kind = "turn.cancelled"
	KindTurnLost         Kind = "turn.lost"
	KindMessageDelta     Kind = "message.delta"
	KindMessageCompleted Kind = "message.completed"
	KindThoughtDelta     Kind = "thought.delta"
	KindToolStarted      Kind = "tool.started"
	KindToolUpdated      Kind = "tool.updated"
	KindToolCompleted    Kind = "tool.completed"
	KindSubagentStarted  Kind = "subagent.started"
	KindSubagentDone     Kind = "subagent.completed"
	KindApprovalReq      Kind = "approval.requested"
	KindApprovalRes      Kind = "approval.resolved"
	KindUsageUpdated     Kind = "usage.updated"
	KindPlanUpdated      Kind = "plan.updated"
	KindQuotaObserved    Kind = "quota.observed"
	KindAccountStatus    Kind = "account.status"
	KindRawFrame         Kind = "raw.frame"
	KindDiagnosticStderr Kind = "diagnostic.stderr"
	KindSubscriberLagged Kind = "subscriber.lagged"
)

// Envelope is the canonical Activity Stream record emitted to Bus and Journal.
type Envelope struct {
	Seq       int64           `json:"seq"`
	TS        time.Time       `json:"ts"`
	ServerID  string          `json:"server_id,omitempty"`
	SessionID string          `json:"session_id,omitempty"`
	TurnID    string          `json:"turn_id,omitempty"`
	AccountID string          `json:"account_id,omitempty"`
	Provider  string          `json:"provider,omitempty"`
	Dialect   string          `json:"dialect,omitempty"`
	Level     Level           `json:"level"`
	Kind      Kind            `json:"kind"`
	Redacted  bool            `json:"redacted"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Raw       json.RawMessage `json:"raw,omitempty"`
}

// Lagged is the payload emitted on KindSubscriberLagged envelopes when a slow
// subscriber drops events due to a full buffer.
type Lagged struct {
	MissedFrom int64 `json:"missed_from"`
	CurrentSeq int64 `json:"current_seq"`
}

// Filter selects envelopes delivered to a Bus subscription.
// Zero value matches LevelL0 envelopes across all scopes; use FilterAll()
// to match all levels (L0–L2).
type Filter struct {
	ServerID  string
	SessionID string
	TurnID    string
	AccountID string
	MaxLevel  Level // inclusive: 0=L0 only, 1=L0+L1, 2=all (default via FilterAll)
	Kinds     []Kind
}

// FilterAll returns a Filter matching all activity levels (L0, L1, L2).
func FilterAll() Filter {
	return Filter{MaxLevel: LevelL2}
}

// Match reports whether e satisfies all criteria of f.
func (f Filter) Match(e Envelope) bool {
	if e.Level > f.MaxLevel {
		return false
	}
	if f.ServerID != "" && e.ServerID != f.ServerID {
		return false
	}
	if f.SessionID != "" && e.SessionID != f.SessionID {
		return false
	}
	if f.TurnID != "" && e.TurnID != f.TurnID {
		return false
	}
	if f.AccountID != "" && e.AccountID != f.AccountID {
		return false
	}
	if len(f.Kinds) > 0 && !slices.Contains(f.Kinds, e.Kind) {
		return false
	}
	return true
}
