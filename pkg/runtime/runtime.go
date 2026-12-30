package runtime

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/approval"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/proc"
	"github.com/xiaolai/ianus-go/pkg/quota"
)

// Runtime composes all ianus-go subsystems behind one public headless SDK facade.
type Runtime struct {
	cfg            Config
	store          *journal.Store
	redactor       *activity.Redactor
	bus            *activity.Bus
	accounts       *account.Manager
	approvals      *approval.Router
	leases         *journalLeaseStore
	pool           *proc.Pool
	registry       *dialect.Registry
	prober         *quota.Prober
	deepSeekClient *http.Client
	startupReport  journal.ReconcileReport

	accountEnvMu     sync.RWMutex
	passiveMu        sync.Mutex
	passiveClosed    bool
	passiveCh        chan passiveQuotaSignal
	passiveWG        sync.WaitGroup
	startLocksMu     sync.Mutex
	startLocks       map[proc.ServerKey]*startLockEntry
	startWG          sync.WaitGroup
	publishMu        sync.Mutex
	sessionCapMu     sync.Mutex
	mu               sync.Mutex
	closed           bool
	servers          map[string]*attachedServer
	serversByKey     map[proc.ServerKey]*attachedServer
	sessionDigests   map[string]string
	inflightSessions map[string]int
	turns            map[string]*activeTurn
	nextSessionID    atomic.Uint64
	nextTurnID       atomic.Uint64
	nextAprID        atomic.Uint64
}

// Open initializes the SQLite journal, redactor, bus, account manager, approval
// router, warm process pool, dialect registry, and runs startup crash recovery.
func Open(ctx context.Context, cfg Config) (*Runtime, error) {
	cfg = normalizeConfig(cfg)
	_, initialProxySecrets, err := account.ResolveProxyEnv(cfg.Proxy, os.Environ())
	if err != nil {
		return nil, err
	}
	if cfg.HomeDir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, fmt.Errorf("runtime: resolve home dir: %w", err)
		}
		cfg.HomeDir = filepath.Join(home, ".codices")
	}
	if cfg.DBPath == "" {
		cfg.DBPath = filepath.Join(cfg.HomeDir, defaultDBFileName)
	}

	redactor := activity.NewRedactor()
	for _, s := range initialProxySecrets {
		redactor.RegisterSecret(s)
	}
	jOpts := journal.Options{
		Clock:  cfg.Clock,
		Redact: redactor.RedactText,
	}
	var store *journal.Store
	if cfg.ReadOnly {
		store, err = journal.OpenReadOnly(cfg.DBPath, jOpts) //nolint:contextcheck // journal.OpenReadOnly does not take a context
		cfg.SkipStartupReconcile = true
	} else {
		store, err = journal.Open(cfg.DBPath, jOpts) //nolint:contextcheck // journal.Open does not take a context
	}
	if err != nil {
		return nil, err
	}

	rt := &Runtime{
		cfg:              cfg,
		store:            store,
		redactor:         redactor,
		bus:              activity.NewBus(activity.BusConfig{BufferSize: cfg.BusBufferSize, Redactor: redactor}),
		accounts:         account.NewManager(account.Config{HomeRoot: cfg.HomeDir, GOOS: cfg.GOOS, AgyAppDataRel: cfg.AgyAppDataRel, PathEnv: cfg.PathEnv, Proxy: cfg.Proxy}, &journalAccountStore{store: store}, redactor),
		approvals:        approval.NewRouter(cfg.Clock),
		leases:           newJournalLeaseStore(store, cfg.Clock),
		registry:         cfg.Registry,
		startLocks:       make(map[proc.ServerKey]*startLockEntry),
		servers:          make(map[string]*attachedServer),
		serversByKey:     make(map[proc.ServerKey]*attachedServer),
		sessionDigests:   make(map[string]string),
		inflightSessions: make(map[string]int),
		turns:            make(map[string]*activeTurn),
	}
	rt.prober = quota.NewProber(cfg.QuotaRunner)
	rt.prober.Redactor = rt.sanitizeProbeText
	rt.prober.Clock = rt.now
	rt.prober.HomeRoot = cfg.HomeDir
	rt.prober.WarmCodexProbe = rt.warmCodexProbe
	if cfg.BinaryOverrides != nil {
		rt.prober.CodexBinary = cfg.BinaryOverrides[account.ProviderCodex]
		rt.prober.AgyBinary = cfg.BinaryOverrides[account.ProviderAgy]
		rt.prober.GrokBinary = cfg.BinaryOverrides[account.ProviderGrok]
		rt.prober.ClaudeBinary = cfg.BinaryOverrides[account.ProviderClaude]
		rt.prober.GeminiBinary = cfg.BinaryOverrides[account.ProviderGemini]
	}
	rt.pool = proc.NewPool(proc.PoolConfig{
		IDPrefix:   fmt.Sprintf("srv-%d", time.Now().UTC().UnixNano()),
		Backoff:    cfg.Backoff,
		KillGrace:  cfg.KillGrace,
		StderrCap:  cfg.StderrCap,
		Clock:      cfg.Clock,
		Redactor:   redactor,
		RedactFunc: redactor.RedactText,
		LeaseStore: rt.leases,
		OnState:    rt.handleServerState,
		OnStderr:   rt.handleServerStderr,
	})

	if !cfg.SkipStartupReconcile {
		report, err := rt.ReconcileStartup(ctx)
		if err != nil {
			rt.bus.Close()
			_ = store.Close()
			return nil, err
		}
		rt.startupReport = report
	}
	return rt, nil
}

// ReconcileStartup seals dead in-flight turns as Lost and releases stale leases.
func (rt *Runtime) ReconcileStartup(ctx context.Context) (journal.ReconcileReport, error) {
	rt.publishMu.Lock()
	defer rt.publishMu.Unlock()
	return rt.store.ReconcileCrash(ctx, proc.IsSameProcessAlive, rt.publishCommitted)
}

// StartupReport returns the crash reconciliation report captured during Open.
func (rt *Runtime) StartupReport() journal.ReconcileReport { return rt.startupReport }

// DBUserVersion returns the SQLite PRAGMA user_version observed when opened.
func (rt *Runtime) DBUserVersion() int { return rt.store.UserVersion() }

// RegisterAccount validates and persists an account, storing any opt-in
// BackendEnv strictly in memory with immediate redactor registration.
func (rt *Runtime) RegisterAccount(ctx context.Context, req RegisterAccountRequest) (account.Account, error) {
	return rt.registerAccount(ctx, req)
}

// StartServer resolves an admitted account, starts (or reuses) its warm
// subprocess via proc.Pool, attaches the provider dialect, and runs Initialize.
func (rt *Runtime) StartServer(ctx context.Context, accountID string, opts ServerOptions) (ServerInfo, error) {
	return rt.startServer(ctx, accountID, opts)
}

// ServerClient exposes the underlying dialect.SessionClient for a live server.
func (rt *Runtime) ServerClient(serverID string) (dialect.SessionClient, bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	att, ok := rt.servers[serverID]
	if !ok {
		return nil, false
	}
	return att.client, true
}

// OpenSession opens or resumes a logical session and persists it in SQLite.
func (rt *Runtime) OpenSession(ctx context.Context, req OpenSessionRequest) (Session, error) {
	return rt.openSession(ctx, req)
}

// ForkSession forks an existing logical session into a new native and logical
// session when the underlying server dialect supports session/fork.
func (rt *Runtime) ForkSession(ctx context.Context, req ForkSessionRequest) (Session, error) {
	return rt.forkSession(ctx, req)
}

// RunTurn executes a deduplicated, generation-fenced turn on an open session.
func (rt *Runtime) RunTurn(ctx context.Context, req RunTurnRequest) (TurnResult, error) {
	return rt.runTurn(ctx, req)
}

// CancelTurn transitions an active turn to Interrupting, fails pending approvals,
// and forwards the cancel RPC/notification to the attached dialect client.
func (rt *Runtime) CancelTurn(ctx context.Context, turnID string) error {
	return rt.cancelTurn(ctx, turnID)
}

// ResolveApproval resolves an owner-bound pending approval ticket.
func (rt *Runtime) ResolveApproval(approvalID string, owner approval.CallerOwner, dec approval.Decision) error {
	return rt.approvals.Resolve(approvalID, owner, dec)
}

// Subscribe registers a live non-blocking Activity Bus subscriber.
func (rt *Runtime) Subscribe(filter activity.Filter) *activity.Subscription {
	return rt.bus.Subscribe(filter, rt.cfg.BusBufferSize)
}

// SubscribeFrom replays committed SQLite envelopes after afterSeq without gaps
// and returns a live subscription covering subsequent events.
func (rt *Runtime) SubscribeFrom(ctx context.Context, afterSeq int64, filter activity.Filter) ([]activity.Envelope, *activity.Subscription, error) {
	return rt.subscribeFrom(ctx, afterSeq, filter)
}

// ListServers returns snapshots of all currently attached servers.
func (rt *Runtime) ListServers() []ServerInfo {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := make([]ServerInfo, 0, len(rt.servers))
	for _, att := range rt.servers {
		out = append(out, snapshotServer(att))
	}
	return out
}

// ListAccounts returns persisted accounts (empty provider returns all).
func (rt *Runtime) ListAccounts(ctx context.Context, provider account.Provider) ([]account.Account, error) {
	return (&journalAccountStore{store: rt.store}).ListAccounts(ctx, provider)
}

// ListPendingApprovals returns unresolved approval requests matching filter.
func (rt *Runtime) ListPendingApprovals(filter approval.Filter) []approval.PendingRequest {
	return rt.approvals.Pending(filter)
}

// Doctor returns runtime health, active leases, capability matrix, and binaries.
func (rt *Runtime) Doctor(ctx context.Context) (DoctorReport, error) {
	return rt.buildDoctorReport(ctx)
}

// StopServer stops a live server (or clears an exhausted ServerStopped pool entry).
func (rt *Runtime) StopServer(ctx context.Context, serverID string) error {
	return rt.stopServer(ctx, serverID)
}

// CloseSession best-effort closes a native session, persists SessionClosed, and
// evicts its in-memory identity digest binding.
func (rt *Runtime) CloseSession(ctx context.Context, sessionID string) error {
	return rt.closeSession(ctx, sessionID)
}

// LogoutAccount logs out an account, fences its generation, and stops all live
// servers owned by that account so stale credentials cannot linger in memory.
func (rt *Runtime) LogoutAccount(ctx context.Context, accountID string) (account.Account, int, error) {
	return rt.logoutAccount(ctx, accountID)
}

// QuarantineAccount quarantines an account, fences its generation, and stops all
// live servers owned by that account.
func (rt *Runtime) QuarantineAccount(ctx context.Context, accountID, note string) (account.Account, int, error) {
	return rt.quarantineAccount(ctx, accountID, note)
}

// Close fails pending approvals, stops all managed servers and dialect clients,
// cleans temporary socket dirs, and closes the Activity Bus and SQLite journal.
func (rt *Runtime) Close(ctx context.Context) error {
	return rt.closeRuntime(ctx)
}
