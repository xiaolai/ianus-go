// Package runtime exposes the public headless Go SDK surface for ianus-go,
// composing state, activity, rpc, journal, account, approval, proc, and dialect.
package runtime

import (
	"errors"
	"path/filepath"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/dialect/acp"
	"github.com/xiaolai/ianus-go/pkg/dialect/claudestream"
	"github.com/xiaolai/ianus-go/pkg/dialect/codexapp"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/quota"
	"github.com/xiaolai/ianus-go/pkg/rpc"
	"github.com/xiaolai/ianus-go/pkg/state"
)

// Version identifies the current ianus-go runtime release version.
const Version = "1.1.0"

const (
	defaultBusBufferSize = 256
	defaultPrincipal     = "local"
	defaultDBFileName    = "runtime.db"
)

// Sentinel errors returned by Runtime methods.
var (
	ErrRuntimeClosed          = errors.New("runtime: closed")
	ErrServerNotFound         = errors.New("runtime: server not found")
	ErrSessionNotFound        = errors.New("runtime: session not found")
	ErrTurnNotFound           = errors.New("runtime: turn not found")
	ErrDialectNotFound        = errors.New("runtime: dialect not registered for provider")
	ErrUnsupportedCapability  = dialect.ErrUnsupportedCapability
	ErrServerCapacityExceeded = errors.New("runtime: server session capacity exceeded")
)

// Config configures the ianus-go runtime.
type Config struct {
	HomeDir              string // defaults to $HOME/.codices
	DBPath               string // defaults to filepath.Join(HomeDir, "runtime.db")
	MaxFrameBytes        int
	MaxJSONDepth         int
	Clock                state.Clock
	Backoff              state.BackoffPolicy
	KillGrace            time.Duration
	StderrCap            int
	BusBufferSize        int
	GOOS                 string
	AgyAppDataRel        string
	PathEnv              string
	Proxy                account.ProxyConfig
	Registry             *dialect.Registry
	BinaryOverrides      map[account.Provider]string
	QuotaRunner          quota.Runner
	AgyLockPath          string // overrides default <HomeDir>/locks/agy-auth.lock for native agy probes
	ReadOnly             bool   // open an existing journal read-only without creating or migrating
	SkipStartupReconcile bool
	EnableClaudeACP      bool                      // opt-in default claude-acp-v1 instead of claudestream-v1 (default false)
	MaxSessionsPerServer map[dialect.DialectID]int // optional per-dialect active session cap per server (<=0 means unlimited)
}

// DefaultConfig returns safe default runtime settings.
func DefaultConfig() Config {
	return Config{
		MaxFrameBytes: rpc.DefaultMaxFrameBytes,
		MaxJSONDepth:  rpc.DefaultMaxJSONDepth,
		KillGrace:     proc.DefaultKillGrace,
		StderrCap:     proc.DefaultStderrRingBytes,
		BusBufferSize: defaultBusBufferSize,
		AgyAppDataRel: account.DefaultAgyAppDataRel,
	}
}

// DefaultRegistry returns a Registry pre-wired with all supported dialects:
// codexapp (codex), acp (agy, grok, gemini), claudestream (claude default),
// and opt-in claude-acp-v1 (claude).
func DefaultRegistry() *dialect.Registry {
	return dialect.NewRegistry(
		codexapp.New(),
		acp.NewAgy(),
		acp.NewGrok(),
		acp.NewGemini(),
		claudestream.New(),
		acp.NewClaudeACPDialect(),
	)
}

func normalizeConfig(cfg Config) Config {
	if cfg.MaxFrameBytes <= 0 {
		cfg.MaxFrameBytes = rpc.DefaultMaxFrameBytes
	}
	if cfg.MaxJSONDepth <= 0 {
		cfg.MaxJSONDepth = rpc.DefaultMaxJSONDepth
	}
	if cfg.KillGrace <= 0 {
		cfg.KillGrace = proc.DefaultKillGrace
	}
	if cfg.StderrCap <= 0 {
		cfg.StderrCap = proc.DefaultStderrRingBytes
	}
	if cfg.BusBufferSize <= 0 {
		cfg.BusBufferSize = defaultBusBufferSize
	}
	if cfg.AgyAppDataRel == "" {
		cfg.AgyAppDataRel = account.DefaultAgyAppDataRel
	}
	if cfg.Registry == nil {
		cfg.Registry = DefaultRegistry()
	}
	if cfg.DBPath == "" && cfg.HomeDir != "" {
		cfg.DBPath = filepath.Join(cfg.HomeDir, defaultDBFileName)
	}
	if cfg.MaxSessionsPerServer != nil {
		cloned := make(map[dialect.DialectID]int, len(cfg.MaxSessionsPerServer))
		for k, v := range cfg.MaxSessionsPerServer {
			cloned[k] = v
		}
		cfg.MaxSessionsPerServer = cloned
	}
	return cfg
}

// RegisterAccountRequest registers an account profile with optional in-memory
// BackendEnv overrides (strictly for isolated Claude accounts).
type RegisterAccountRequest struct {
	account.RegisterRequest
	BackendEnv *account.BackendEnv
}

// ServerOptions configures StartServer.
type ServerOptions struct {
	ExpectedGen     int64
	DialectOverride dialect.DialectID
	CWD             string
	Model           string
	ReasoningEffort string
	AdditionalDirs  []string
	BinaryPath      string
	NoPersistence   bool
	ClaudeBare      bool
	ExtraFlags      []string
	ClientName      string
	ClientVersion   string
}

// ServerInfo is an immutable snapshot of a managed server process.
type ServerInfo struct {
	ServerID        string             `json:"server_id"`
	Dialect         string             `json:"dialect"`
	Provider        account.Provider   `json:"provider"`
	AccountID       string             `json:"account_id"`
	IsolationScope  string             `json:"isolation_scope"`
	State           state.ServerState  `json:"state"`
	PID             int                `json:"pid"`
	PGID            int                `json:"pgid"`
	OSStartTime     uint64             `json:"os_start_time"`
	RestartAttempts uint64             `json:"restart_attempts"`
	StartedAt       time.Time          `json:"started_at"`
	LastError       string             `json:"last_error,omitempty"`
	Protocol        dialect.ServerInfo `json:"protocol"`
}

// OpenSessionRequest opens or resumes a logical session on a server.
type OpenSessionRequest struct {
	SessionID      string
	ServerID       string
	AccountID      string // used when ServerID is empty
	CWD            string
	Model          string
	ResumeNativeID string
	Env            map[string]string
	ServerOpts     ServerOptions
}

// ForkSessionRequest forks an existing logical session into a new session.
type ForkSessionRequest struct {
	SessionID       string // optional; auto-generated when empty
	SourceSessionID string // required logical session ID to fork from
	CWD             string // optional; defaults to source session CWD
	Model           string
}

// Session describes an active or persisted logical session.
type Session struct {
	SessionID         string              `json:"session_id"`
	ServerID          string              `json:"server_id"`
	AccountID         string              `json:"account_id"`
	Provider          account.Provider    `json:"provider"`
	Dialect           string              `json:"dialect"`
	AccountGeneration int64               `json:"account_generation"`
	NativeID          string              `json:"native_id,omitempty"`
	IsolationMode     state.IsolationMode `json:"isolation_mode"`
	CWD               string              `json:"cwd"`
	State             state.SessionState  `json:"state"`
}

// RunTurnRequest executes one prompt turn inside an existing session.
type RunTurnRequest struct {
	TurnID    string
	SessionID string
	Principal string
	RequestID string
	Prompt    string
	Model     string
}

// TurnResult reports the terminal outcome of RunTurn.
type TurnResult struct {
	TurnID          string             `json:"turn_id"`
	SessionID       string             `json:"session_id"`
	State           state.TurnState    `json:"state"`
	CommittedOutput bool               `json:"committed_output"`
	Deduplicated    bool               `json:"deduplicated"`
	Result          dialect.TurnResult `json:"result"`
	Err             error              `json:"-"`
}

// DoctorReport summarizes runtime health, journal cursor, leases, accounts,
// servers, pending approvals, capability matrix, and installed CLI binaries.
type DoctorReport struct {
	Version          string                    `json:"version"`
	HomeDir          string                    `json:"home_dir"`
	DBPath           string                    `json:"db_path"`
	GOOS             string                    `json:"goos"`
	LastSeq          int64                     `json:"last_seq"`
	StartupReport    journal.ReconcileReport   `json:"startup_report"`
	Accounts         []account.Account         `json:"accounts"`
	ActiveServers    []ServerInfo              `json:"active_servers"`
	ActiveLeases     []journal.LeaseRecord     `json:"active_leases"`
	PendingApprovals int                       `json:"pending_approvals"`
	Capabilities     []account.CapabilityEntry `json:"capabilities"`
	Binaries         map[string]string         `json:"binaries"`
}
