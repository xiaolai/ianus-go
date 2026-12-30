// Package model implements the formally verified, zero-I/O quota state reducer
// matching verification/quota/rattle/src/main.rt 1:1.
package model

import "fmt"

// WindowStatus classifies normalized remaining quota headroom.
// Numeric values match verification/quota/vectors.json 1:1.
type WindowStatus uint8

const (
	WindowUnknown   WindowStatus = 0
	WindowAvailable WindowStatus = 1
	WindowLow       WindowStatus = 2
	WindowExhausted WindowStatus = 3
)

// String returns the canonical snake_case name of w.
func (w WindowStatus) String() string {
	switch w {
	case WindowUnknown:
		return "unknown"
	case WindowAvailable:
		return "available"
	case WindowLow:
		return "low"
	case WindowExhausted:
		return "exhausted"
	default:
		return fmt.Sprintf("WindowStatus(%d)", w)
	}
}

// CooldownKind distinguishes rate-limit cooldowns from timeout cooldowns.
// Numeric values match verification/quota/vectors.json 1:1.
type CooldownKind uint8

const (
	CooldownNone     CooldownKind = 0
	CooldownQuota429 CooldownKind = 1
	CooldownTimeout  CooldownKind = 2
)

// String returns the canonical snake_case name of c.
func (c CooldownKind) String() string {
	switch c {
	case CooldownNone:
		return "none"
	case CooldownQuota429:
		return "quota_429"
	case CooldownTimeout:
		return "timeout"
	default:
		return fmt.Sprintf("CooldownKind(%d)", c)
	}
}

const (
	// UnknownBP represents an absent/unknown remaining basis-point reading.
	UnknownBP int64 = -1
	// MinBP is 0.00% remaining (exhausted).
	MinBP int64 = 0
	// MaxBP is 100.00% remaining.
	MaxBP int64 = 10000
	// DefaultLowThresholdBP marks windows at or below 20.00% as low.
	DefaultLowThresholdBP int64 = 2000
)

// QuotaState holds the canonical persisted state for one account/scope row.
type QuotaState struct {
	HasSnapshot   bool
	Generation    uint64
	ObservedAt    uint64
	Stale         bool
	WindowStatus  WindowStatus
	RemainingBP   int64
	CooldownUntil uint64
	CooldownKind  CooldownKind
}

// Decision is the pure result returned by every reducer transition.
type Decision struct {
	Applied bool
	State   QuotaState
}
