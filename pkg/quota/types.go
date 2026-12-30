// Package quota defines the normalized nullable account/quota telemetry schema,
// percentage/timestamp normalization helpers, and official CLI/wire parsers for
// Codex, Antigravity (agy), Grok, and Claude.
package quota

import (
	"context"
	"errors"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/quota/model"
	"github.com/xiaolai/ianus-go/pkg/state"
)

var (
	// ErrSymlinkRefused indicates a lock or auth file path resolved through a symlink.
	ErrSymlinkRefused = errors.New("quota: symlink path refused")
	// ErrNotRegularFile indicates a lock or auth file path is not a regular file.
	ErrNotRegularFile = errors.New("quota: path is not a regular file")
	// ErrLockTimeout indicates AcquireSharedLock could not acquire LOCK_SH before its deadline.
	ErrLockTimeout = errors.New("quota: shared lock acquisition timed out")
	// ErrLockUnsupported indicates POSIX flock is unsupported on this platform.
	ErrLockUnsupported = errors.New("quota: shared flock unsupported on this platform")
	// ErrFileTooLarge indicates a file exceeded the maximum read size cap.
	ErrFileTooLarge = errors.New("quota: file exceeds maximum read size")
)

// Source identifies the ladder tier that produced an Observation.
type Source string

const (
	SourceWarmRPC       Source = "warm_rpc"
	SourceCLIJSON       Source = "cli_json"
	SourcePassiveSignal Source = "passive_signal"
	SourcePluginHTTP    Source = "plugin_http"
)

// Scope identifies the target granularity of an Observation.
type Scope string

const (
	ScopeAccount   Scope = "account"
	ScopeModel     Scope = "model"
	ScopeWorkspace Scope = "workspace"
)

// WindowStatus aliases model.WindowStatus so callers share one enum.
type WindowStatus = model.WindowStatus

const (
	WindowUnknown   = model.WindowUnknown
	WindowAvailable = model.WindowAvailable
	WindowLow       = model.WindowLow
	WindowExhausted = model.WindowExhausted
)

// CooldownKind aliases model.CooldownKind so callers share one enum.
type CooldownKind = model.CooldownKind

const (
	CooldownNone     = model.CooldownNone
	CooldownQuota429 = model.CooldownQuota429
	CooldownTimeout  = model.CooldownTimeout
)

// Availability classifies probe outcome honesty.
type Availability string

const (
	AvailabilityObserved     Availability = "observed"
	AvailabilityUnconfigured Availability = "unconfigured"
	AvailabilityUnavailable  Availability = "unavailable"
	AvailabilityUnsupported  Availability = "unsupported"
	AvailabilityError        Availability = "error"
)

// QuotaWindow carries normalized single-scale percentages in [0, 100].
// Unknown != 0: when upstream omits or corrupts the metric, BOTH RemainingPct
// and UsedPct remain nil and Status is WindowUnknown.
type QuotaWindow struct {
	ID            string       `json:"id"`
	Label         string       `json:"label"`
	WindowSeconds *int64       `json:"window_seconds,omitempty"`
	RemainingPct  *float64     `json:"remaining_pct"`
	UsedPct       *float64     `json:"used_pct"`
	Status        WindowStatus `json:"status"`
	ResetsAt      *time.Time   `json:"resets_at,omitempty"`
	ResetText     *string      `json:"reset_text,omitempty"`
}

// BalanceSnapshot holds optional prepaid credit or spend balances (never used
// to fabricate percentage windows).
type BalanceSnapshot struct {
	Available *bool         `json:"available,omitempty"`
	Unlimited *bool         `json:"unlimited,omitempty"`
	Credits   *float64      `json:"credits,omitempty"`
	Balances  []BalanceInfo `json:"balances,omitempty"`
}

// BalanceInfo holds a single currency balance record.
type BalanceInfo struct {
	Currency string   `json:"currency"`
	Total    *float64 `json:"total,omitempty"`
	ToppedUp *float64 `json:"topped_up,omitempty"`
	Granted  *float64 `json:"granted,omitempty"`
}

// CooldownInfo describes an active or recorded cooldown window.
type CooldownInfo struct {
	Kind   CooldownKind `json:"kind"`
	Until  *time.Time   `json:"until,omitempty"`
	Reason string       `json:"reason,omitempty"`
}

// AccountStatusSnapshot covers IG-S03 read-only auth/subscription metadata.
// Raw email/userId are NEVER persisted or emitted; IdentityDigest holds
// lowercase hex sha256(provider + ":" + canonicalSubject).
type AccountStatusSnapshot struct {
	AuthState      state.AuthState  `json:"auth_state"`
	IdentityDigest string           `json:"identity_digest,omitempty"`
	PlanType       *string          `json:"plan_type,omitempty"`
	JWTUnverified  *bool            `json:"jwt_unverified,omitempty"`
	AuthMethod     *string          `json:"auth_method,omitempty"`
	APIProvider    *string          `json:"api_provider,omitempty"`
	OrgType        *string          `json:"org_type,omitempty"`
	RateLimitTier  *string          `json:"rate_limit_tier,omitempty"`
	LoginExpiresAt *time.Time       `json:"login_expires_at,omitempty"`
	Entitlements   map[string]*bool `json:"entitlements,omitempty"`
}

// Observation is the canonical redacted output of one probe or passive signal.
type Observation struct {
	AccountID     string                 `json:"account_id"`
	Provider      account.Provider       `json:"provider"`
	Generation    int64                  `json:"generation"`
	Mode          state.IsolationMode    `json:"mode"`
	Source        Source                 `json:"source"`
	Scope         Scope                  `json:"scope"`
	ScopeKey      string                 `json:"scope_key"`
	Availability  Availability           `json:"availability"`
	ObservedAt    *time.Time             `json:"observed_at,omitempty"`
	FetchedAt     time.Time              `json:"fetched_at"`
	TTL           time.Duration          `json:"-"`
	TTLSeconds    int64                  `json:"ttl_seconds,omitempty"`
	Stale         bool                   `json:"stale"`
	Windows       []QuotaWindow          `json:"windows"`
	Models        []ModelInfo            `json:"models,omitempty"`
	Balance       *BalanceSnapshot       `json:"balance,omitempty"`
	Cooldown      *CooldownInfo          `json:"cooldown,omitempty"`
	AccountStatus *AccountStatusSnapshot `json:"account_status,omitempty"`
	Error         string                 `json:"error,omitempty"`
}

// ModelInfo holds normalized non-secret model catalog metadata.
type ModelInfo struct {
	ID             string   `json:"id"`
	DisplayName    string   `json:"display_name,omitempty"`
	Description    string   `json:"description,omitempty"`
	IsDefault      *bool    `json:"is_default,omitempty"`
	Hidden         *bool    `json:"hidden,omitempty"`
	SupportsEffort []string `json:"supports_effort,omitempty"`
	DefaultEffort  *string  `json:"default_effort,omitempty"`
	MaxContext     *int64   `json:"max_context,omitempty"`
	Provider       string   `json:"provider,omitempty"`
}

// ProbeRequest identifies one target account and timeout policy for a probe.
type ProbeRequest struct {
	Account        account.Account
	Profile        *account.ResolvedProfile
	Now            time.Time
	TTL            time.Duration
	Timeout        time.Duration
	LowBP          int64
	IncludeModels  bool
	GrokLeaderSock string
	LockPath       string
	Env            []string
	UsePlugin      bool
}

// Plugin is an opt-in Tier 4 quota probe provider (disabled by default).
type Plugin interface {
	Name() string
	Probe(ctx context.Context, req ProbeRequest) (Observation, error)
}
