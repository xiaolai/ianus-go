package account

import (
	"context"
	"fmt"
	"runtime"
	"sync"

	"github.com/xiaolai/ianus-go/pkg/state"
)

// Manager enforces isolation layout, overlap checks, single_slot_native
// exclusion, generation fencing, and in-memory BackendEnv injection.
type Manager struct {
	cfg      Config
	store    Store
	redactor SecretRegistrar

	mu          sync.RWMutex
	backendEnvs map[string]BackendEnv
}

// NewManager constructs a Manager bound to store and an optional SecretRegistrar
// (such as *activity.Redactor).
func NewManager(cfg Config, store Store, redactor SecretRegistrar) *Manager {
	if cfg.GOOS == "" {
		cfg.GOOS = runtime.GOOS
	}
	if cfg.AgyAppDataRel == "" {
		cfg.AgyAppDataRel = DefaultAgyAppDataRel
	}
	m := &Manager{
		cfg:         cfg,
		store:       store,
		redactor:    redactor,
		backendEnvs: make(map[string]BackendEnv),
	}
	m.registerSecrets(extractProxySecrets(cfg.Proxy))
	return m
}

// RegisterBackendEnv stores operator-supplied endpoint/auth overrides strictly
// in memory and immediately registers secret values with the redactor.
func (m *Manager) RegisterBackendEnv(accountID string, env BackendEnv) error {
	if err := validateAccountID(accountID); err != nil {
		return err
	}
	if err := validateBackendEnv(env); err != nil {
		return err
	}
	cp := env.clone()
	m.mu.Lock()
	m.backendEnvs[accountID] = cp
	m.mu.Unlock()
	m.registerSecrets(cp.Secrets())
	return nil
}

// Register validates provider capability, symlink safety, native single-slot
// exclusion, and transactional path overlap before persisting the account.
// In native mode it performs zero filesystem writes, mkdirs, or chmods.
func (m *Manager) Register(ctx context.Context, req RegisterRequest) (Account, error) {
	if err := validateRegisterRequest(req); err != nil {
		return Account{}, err
	}
	if capEntry := LookupModeCapability(req.Provider, m.cfg.GOOS, req.Mode); capEntry.Status == StatusUnsupported {
		return Account{}, fmt.Errorf("%w: %s/%s (%s)", ErrUnsupportedCapability, req.Provider, m.cfg.GOOS, capEntry.Notes)
	}
	if req.Mode == state.IsolationNative && req.AuthState != state.AuthLoggedOut {
		taken, err := m.store.HasActiveNativeSlot(ctx, req.Provider, req.AccountID)
		if err != nil {
			return Account{}, err
		}
		if taken {
			return Account{}, fmt.Errorf("%w: provider=%s", state.ErrSingleSlotNativeConflict, req.Provider)
		}
	}

	rootBase, profileDir, err := m.prepareRegisterProfileDir(req)
	if err != nil {
		return Account{}, err
	}
	req.ProfileDir = profileDir

	var createdDirs []string
	checkOverlap := func(existingDirs []string) error {
		for _, dir := range existingDirs {
			overlap, err := PathsOverlapOrNest(profileDir, dir)
			if err != nil {
				return err
			}
			if overlap {
				return fmt.Errorf("%w: %q overlaps %q", state.ErrPathOverlap, profileDir, dir)
			}
		}
		if req.Mode == state.IsolationIsolated {
			var err error
			_, createdDirs, err = ensureIsolatedDirsTracked(rootBase, profileDir, req.Provider)
			if err != nil {
				return err
			}
		}
		return nil
	}

	acct, err := m.store.RegisterAccountTx(ctx, req, checkOverlap)
	if err != nil {
		removeCreatedDirs(createdDirs)
		return Account{}, err
	}
	return acct, nil
}

// Resolve admits accountID against quarantine, expectedGen, auth state, path
// overlap, and single_slot_native constraints, then builds its execution layout.
// In native mode it performs zero filesystem mutations and returns Env: nil.
func (m *Manager) Resolve(ctx context.Context, accountID string, expectedGen int64) (ResolvedProfile, error) {
	if err := validateAccountID(accountID); err != nil {
		return ResolvedProfile{}, err
	}
	acct, err := m.store.GetAccount(ctx, accountID)
	if err != nil {
		return ResolvedProfile{}, err
	}
	if err := m.admitAccount(ctx, acct, expectedGen); err != nil {
		return ResolvedProfile{}, err
	}

	be, hasBE, err := m.resolveBackendEnv(acct)
	if err != nil {
		return ResolvedProfile{}, err
	}

	if acct.Mode == state.IsolationNative {
		canonicalDir, err := canonicalPath(acct.ProfileDir)
		if err != nil {
			return ResolvedProfile{}, err
		}
		return ResolvedProfile{
			Account:        acct,
			IsolationScope: "native:" + string(acct.Provider),
			VendorHome:     canonicalDir,
		}, nil
	}

	return m.resolveIsolated(acct, be, hasBE)
}

func (m *Manager) resolveBackendEnv(acct Account) (BackendEnv, bool, error) {
	be, hasBE := m.lookupBackendEnv(acct.AccountID)
	if !hasBE {
		return BackendEnv{}, false, nil
	}
	if acct.Mode == state.IsolationNative {
		return BackendEnv{}, false, fmt.Errorf("%w: account=%s", ErrBackendEnvNativeForbidden, acct.AccountID)
	}
	if acct.Provider != ProviderClaude {
		return BackendEnv{}, false, fmt.Errorf("%w: account=%s provider=%s", ErrBackendEnvProvider, acct.AccountID, acct.Provider)
	}
	if acct.BackendEnvRef != "" && be.Ref != acct.BackendEnvRef {
		return BackendEnv{}, false, fmt.Errorf("%w: account=%s ref=%q want=%q", ErrIdentityMismatch, acct.AccountID, be.Ref, acct.BackendEnvRef)
	}
	m.registerSecrets(be.Secrets())
	return be, true, nil
}

// VerifyOwnership confirms accountID is admitted at expectedGen with an exact
// identity digest match (when either side carries a digest).
func (m *Manager) VerifyOwnership(ctx context.Context, accountID string, expectedGen int64, expectedIdentityDigest string) (Account, error) {
	if err := validateAccountID(accountID); err != nil {
		return Account{}, err
	}
	if expectedGen <= 0 {
		return Account{}, fmt.Errorf("%w: expected generation must be positive", state.ErrGenerationMismatch)
	}
	acct, err := m.store.GetAccount(ctx, accountID)
	if err != nil {
		return Account{}, err
	}
	if err := m.admitAccount(ctx, acct, expectedGen); err != nil {
		return Account{}, err
	}
	if acct.IdentityDigest != "" && acct.IdentityDigest != expectedIdentityDigest {
		return Account{}, fmt.Errorf("%w: account=%s digest mismatch", ErrIdentityMismatch, accountID)
	}
	if expectedIdentityDigest != "" && acct.IdentityDigest != expectedIdentityDigest {
		return Account{}, fmt.Errorf("%w: account=%s missing bound identity", ErrIdentityMismatch, accountID)
	}
	return acct, nil
}

// Logout atomically bumps generation, sets AuthLoggedOut, fences active
// sessions, and drops any active in-memory BackendEnv (keeping secrets
// registered in the redactor so trailing diagnostics stay scrubbed).
func (m *Manager) Logout(ctx context.Context, accountID string) (Account, int, error) {
	if err := validateAccountID(accountID); err != nil {
		return Account{}, 0, err
	}
	acct, fenced, err := m.store.LogoutAtomic(ctx, accountID)
	if err != nil {
		return Account{}, 0, err
	}
	m.clearBackendEnv(accountID)
	return acct, fenced, nil
}

// Quarantine stickily quarantines accountID, bumps generation, fences active
// sessions, and drops any active in-memory BackendEnv (keeping secrets
// registered in the redactor).
func (m *Manager) Quarantine(ctx context.Context, accountID, note string) (Account, int, error) {
	if err := validateAccountID(accountID); err != nil {
		return Account{}, 0, err
	}
	acct, fenced, err := m.store.QuarantineAtomic(ctx, accountID, note)
	if err != nil {
		return Account{}, 0, err
	}
	m.clearBackendEnv(accountID)
	return acct, fenced, nil
}

func (m *Manager) admitAccount(ctx context.Context, acct Account, expectedGen int64) error {
	if !acct.Provider.Valid() {
		return fmt.Errorf("%w: %q", ErrUnsupportedProvider, acct.Provider)
	}
	if capEntry := LookupModeCapability(acct.Provider, m.cfg.GOOS, acct.Mode); capEntry.Status == StatusUnsupported {
		return fmt.Errorf("%w: %s/%s (%s)", ErrUnsupportedCapability, acct.Provider, m.cfg.GOOS, capEntry.Notes)
	}
	genMatch := expectedGen == 0 || (expectedGen > 0 && acct.Generation == expectedGen)

	all, err := m.store.ListAccounts(ctx, "")
	if err != nil {
		return err
	}
	pathOverlap := false
	for _, other := range all {
		if other.AccountID == acct.AccountID {
			continue
		}
		overlap, err := PathsOverlapOrNest(acct.ProfileDir, other.ProfileDir)
		if err != nil {
			return err
		}
		if overlap {
			pathOverlap = true
			break
		}
	}
	nativeTaken := false
	if acct.Mode == state.IsolationNative {
		nativeTaken, err = m.store.HasActiveNativeSlot(ctx, acct.Provider, acct.AccountID)
		if err != nil {
			return err
		}
	}

	dec := state.AdmitAccount(state.AccountAdmitInput{
		Mode:            acct.Mode,
		AuthState:       acct.AuthState,
		Quarantined:     acct.Quarantined,
		GenMatch:        genMatch,
		PathOverlap:     pathOverlap,
		NativeSlotTaken: nativeTaken,
	})
	if dec.Allowed {
		return nil
	}
	return mapAdmitError(dec.Reason, acct.AccountID)
}

func (m *Manager) lookupBackendEnv(accountID string) (BackendEnv, bool) {
	m.mu.RLock()
	env, ok := m.backendEnvs[accountID]
	m.mu.RUnlock()
	if !ok {
		return BackendEnv{}, false
	}
	return env.clone(), true
}

func (m *Manager) clearBackendEnv(accountID string) {
	m.mu.Lock()
	delete(m.backendEnvs, accountID)
	m.mu.Unlock()
}

func (m *Manager) registerSecrets(secrets []string) {
	if m.redactor == nil {
		return
	}
	for _, s := range secrets {
		if s != "" {
			m.redactor.RegisterSecret(s)
		}
	}
}

func validateRegisterRequest(req RegisterRequest) error {
	if err := validateAccountID(req.AccountID); err != nil {
		return err
	}
	if !req.Provider.Valid() {
		return fmt.Errorf("%w: %q", ErrUnsupportedProvider, req.Provider)
	}
	if req.Mode > state.IsolationNative {
		return fmt.Errorf("%w: invalid isolation mode %d", ErrInvalidInput, req.Mode)
	}
	if req.AuthState > state.AuthLoggedOut {
		return fmt.Errorf("%w: invalid auth state %d", ErrInvalidInput, req.AuthState)
	}
	return nil
}

func mapAdmitError(reason state.AdmitReason, accountID string) error {
	switch reason {
	case state.AdmitOK:
		return nil
	case state.AdmitInvalidInput:
		return fmt.Errorf("%w: account=%s", ErrInvalidInput, accountID)
	case state.AdmitQuarantined:
		return fmt.Errorf("%w: account=%s", state.ErrAccountQuarantined, accountID)
	case state.AdmitGenMismatch:
		return fmt.Errorf("%w: account=%s", state.ErrGenerationMismatch, accountID)
	case state.AdmitNotLoggedIn:
		return fmt.Errorf("%w: account=%s", state.ErrAccountUnauthenticated, accountID)
	case state.AdmitPathOverlap:
		return fmt.Errorf("%w: account=%s", state.ErrPathOverlap, accountID)
	case state.AdmitSingleSlotNativeTaken:
		return fmt.Errorf("%w: account=%s", state.ErrSingleSlotNativeConflict, accountID)
	default:
		return fmt.Errorf("%w: account=%s", ErrInvalidInput, accountID)
	}
}
