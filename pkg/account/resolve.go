package account

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/state"
)

// ResolveReadOnly builds the validated execution layout and minimal environment
// for acct without creating, chmodding, or otherwise mutating any directories
// on disk.
func (m *Manager) ResolveReadOnly(ctx context.Context, acct Account) (ResolvedProfile, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ResolvedProfile{}, err
		}
	}
	if err := validateAccountID(acct.AccountID); err != nil {
		return ResolvedProfile{}, err
	}
	if !acct.Provider.Valid() {
		return ResolvedProfile{}, fmt.Errorf("%w: %q", ErrUnsupportedProvider, acct.Provider)
	}
	if acct.Mode > state.IsolationNative {
		return ResolvedProfile{}, fmt.Errorf("%w: invalid isolation mode %d", ErrInvalidInput, acct.Mode)
	}
	if capEntry := LookupModeCapability(acct.Provider, m.cfg.GOOS, acct.Mode); capEntry.Status == StatusUnsupported {
		return ResolvedProfile{}, fmt.Errorf("%w: %s/%s (%s)", ErrUnsupportedCapability, acct.Provider, m.cfg.GOOS, capEntry.Notes)
	}

	be, hasBE, err := m.resolveBackendEnv(acct)
	if err != nil {
		return ResolvedProfile{}, err
	}

	if acct.Mode == state.IsolationNative {
		raw := acct.ProfileDir
		if raw == "" {
			rel, relErr := nativeRelDir(acct.Provider)
			if relErr != nil {
				return ResolvedProfile{}, relErr
			}
			home, homeErr := os.UserHomeDir()
			if homeErr != nil {
				return ResolvedProfile{}, fmt.Errorf("account: resolve home dir: %w", homeErr)
			}
			raw = filepath.Join(home, rel)
		}
		canonicalDir, err := canonicalPath(raw)
		if err != nil {
			return ResolvedProfile{}, err
		}
		if acct.ProfileDir == "" {
			acct.ProfileDir = canonicalDir
		}
		return ResolvedProfile{
			Account:        acct,
			IsolationScope: "native:" + string(acct.Provider),
			VendorHome:     canonicalDir,
		}, nil
	}

	if acct.ProfileDir == "" {
		root, err := resolveHomeRoot(m.cfg.HomeRoot)
		if err != nil {
			return ResolvedProfile{}, err
		}
		acct.ProfileDir = filepath.Join(root, "engines", string(acct.Provider), acct.AccountID)
	}
	return m.resolveIsolatedWithMode(acct, be, hasBE, false)
}

func (m *Manager) resolveIsolated(acct Account, be BackendEnv, hasBE bool) (ResolvedProfile, error) {
	return m.resolveIsolatedWithMode(acct, be, hasBE, true)
}

func (m *Manager) resolveIsolatedWithMode(acct Account, be BackendEnv, hasBE bool, createDirs bool) (ResolvedProfile, error) {
	proxyEnv, proxySecrets, err := ResolveProxyEnv(m.cfg.Proxy, os.Environ())
	if err != nil {
		return ResolvedProfile{}, err
	}
	if acct.Provider == ProviderAgy {
		if err := ValidateAgyAppDataRel(m.cfg.AgyAppDataRel); err != nil {
			return ResolvedProfile{}, err
		}
	}
	if err := rejectLeafSymlink(acct.ProfileDir); err != nil {
		return ResolvedProfile{}, err
	}
	profileDir, err := canonicalPath(acct.ProfileDir)
	if err != nil {
		return ResolvedProfile{}, err
	}
	rootBase := profileDir
	if root, rErr := resolveHomeRoot(m.cfg.HomeRoot); rErr == nil {
		if rel, relErr := filepath.Rel(root, profileDir); relErr == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			rootBase = root
		}
	}
	if err := checkIsolatedLayoutNoSymlinks(rootBase, profileDir, acct.Provider); err != nil {
		return ResolvedProfile{}, err
	}
	var layout isolatedLayout
	if createDirs {
		layout, err = ensureIsolatedDirs(rootBase, profileDir, acct.Provider)
	} else {
		layout, err = computeIsolatedLayout(profileDir, acct.Provider)
	}
	if err != nil {
		return ResolvedProfile{}, err
	}

	var grokSock, grokSockDir string
	if acct.Provider == ProviderGrok {
		grokSock, grokSockDir, err = resolveGrokLeaderSock(profileDir, layout.tmpDir, createDirs)
		if err != nil {
			return ResolvedProfile{}, err
		}
	}

	pathEnv := m.cfg.PathEnv
	if pathEnv == "" {
		pathEnv = os.Getenv("PATH")
	}
	var bePtr *BackendEnv
	if hasBE {
		bePtr = &be
	}
	env, secrets := buildIsolatedEnv(acct.Provider, layout, pathEnv, bePtr)
	if len(proxyEnv) > 0 {
		env = append(env, proxyEnv...)
	}
	if len(proxySecrets) > 0 {
		secrets = append(secrets, proxySecrets...)
		m.registerSecrets(proxySecrets)
	}
	rp := ResolvedProfile{
		Account:           acct,
		IsolationScope:    "isolated:" + acct.AccountID,
		VendorHome:        layout.vendorHome,
		HomeDir:           layout.homeDir,
		XDGConfigDir:      layout.xdgConfig,
		XDGDataDir:        layout.xdgData,
		XDGCacheDir:       layout.xdgCache,
		XDGStateDir:       layout.xdgState,
		TmpDir:            layout.tmpDir,
		GrokLeaderSock:    grokSock,
		GrokLeaderSockDir: grokSockDir,
		Env:               env,
		secrets:           secrets,
	}
	if acct.Provider == ProviderAgy {
		rp.AgyAppDataRel = m.cfg.AgyAppDataRel
	}
	return rp, nil
}

func (m *Manager) prepareRegisterProfileDir(req RegisterRequest) (string, string, error) {
	if req.Mode == state.IsolationNative {
		raw := req.ProfileDir
		if raw == "" {
			rel, err := nativeRelDir(req.Provider)
			if err != nil {
				return "", "", err
			}
			home, err := os.UserHomeDir()
			if err != nil {
				return "", "", fmt.Errorf("account: resolve home dir: %w", err)
			}
			raw = filepath.Join(home, rel)
		}
		dir, err := canonicalPath(raw)
		if err != nil {
			return "", "", err
		}
		return dir, dir, nil
	}

	root, err := resolveHomeRoot(m.cfg.HomeRoot)
	if err != nil {
		return "", "", err
	}
	raw := req.ProfileDir
	if raw == "" {
		raw = filepath.Join(root, "engines", string(req.Provider), req.AccountID)
	}
	if err := rejectLeafSymlink(raw); err != nil {
		return "", "", err
	}
	if err := checkNoSymlinkSubtree(root, filepath.Clean(raw)); err != nil {
		return "", "", err
	}
	if m.cfg.HomeRoot != "" {
		if err := checkNoSymlinkSubtree(filepath.Clean(m.cfg.HomeRoot), filepath.Clean(raw)); err != nil {
			return "", "", err
		}
	}
	dir, err := canonicalPath(raw)
	if err != nil {
		return "", "", err
	}
	if err := checkIsolatedLayoutNoSymlinks(root, dir, req.Provider); err != nil {
		return "", "", err
	}
	if home, hErr := os.UserHomeDir(); hErr == nil {
		if rel, rErr := nativeRelDir(req.Provider); rErr == nil {
			nativeDir := filepath.Join(home, rel)
			overlap, oErr := PathsOverlapOrNest(dir, nativeDir)
			if oErr != nil {
				return "", "", oErr
			}
			if overlap {
				return "", "", fmt.Errorf("%w: isolated dir %q overlaps native dir %q", state.ErrPathOverlap, dir, nativeDir)
			}
		}
	}
	return root, dir, nil
}
