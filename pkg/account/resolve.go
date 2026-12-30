package account

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/state"
)

func (m *Manager) resolveIsolated(acct Account, be BackendEnv, hasBE bool) (ResolvedProfile, error) {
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
	layout, err := ensureIsolatedDirs(rootBase, profileDir, acct.Provider)
	if err != nil {
		return ResolvedProfile{}, err
	}

	var grokSock, grokSockDir string
	if acct.Provider == ProviderGrok {
		grokSock, grokSockDir, err = resolveGrokLeaderSock(profileDir, layout.tmpDir)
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
