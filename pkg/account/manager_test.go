package account_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/journal"
	"github.com/xiaolai/ianus-go/pkg/state"
)

type dirEntrySnap struct {
	rel     string
	mode    fs.FileMode
	size    int64
	modTime time.Time
	body    string
}

func snapshotDir(t *testing.T, root string) []dirEntrySnap {
	t.Helper()
	var snaps []dirEntrySnap
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		fi, err := os.Lstat(path)
		if err != nil {
			return err
		}
		var body string
		if !fi.IsDir() {
			b, err := os.ReadFile(path) //nolint:gosec // G304: reading temp test fixture tree
			if err != nil {
				return err
			}
			body = string(b)
		}
		snaps = append(snaps, dirEntrySnap{
			rel:     rel,
			mode:    fi.Mode(),
			size:    fi.Size(),
			modTime: fi.ModTime(),
			body:    body,
		})
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", root, err)
	}
	return snaps
}

func TestNativeZeroMutation(t *testing.T) {
	ctx := context.Background()
	_, adapter := openTestStore(t)

	fakeHome := t.TempDir()
	mockNative := filepath.Join(fakeHome, ".codex")
	if err := os.MkdirAll(mockNative, 0o755); err != nil { //nolint:gosec // G301: intentional permissive mock native dir
		t.Fatalf("mkdir mock native: %v", err)
	}
	if err := os.Chmod(mockNative, 0o755); err != nil { //nolint:gosec // G302: verify native mode never chmods 0o755
		t.Fatalf("chmod mock native: %v", err)
	}
	marker := filepath.Join(mockNative, "auth.json")
	if err := os.WriteFile(marker, []byte(`{"marker":true}`), 0o644); err != nil { //nolint:gosec // G306: intentional 0o644 fixture file
		t.Fatalf("write marker: %v", err)
	}
	if err := os.Chmod(marker, 0o644); err != nil { //nolint:gosec // G302: verify native mode never chmods marker file
		t.Fatalf("chmod marker: %v", err)
	}
	before := snapshotDir(t, mockNative)

	t.Setenv("HOME", fakeHome)
	t.Setenv("USERPROFILE", fakeHome)
	mgr := account.NewManager(account.Config{HomeRoot: filepath.Join(t.TempDir(), "codices"), GOOS: "darwin"}, adapter, nil)
	acct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID: "codex-native",
		Provider:  account.ProviderCodex,
		Mode:      state.IsolationNative,
		AuthState: state.AuthLoggedIn,
	})
	if err != nil {
		t.Fatalf("register native: %v", err)
	}
	rp, err := mgr.Resolve(ctx, acct.AccountID, acct.Generation)
	if err != nil {
		t.Fatalf("resolve native: %v", err)
	}
	if rp.IsolationScope != "native:codex" {
		t.Fatalf("IsolationScope = %q, want native:codex", rp.IsolationScope)
	}
	if rp.Env != nil || rp.HomeDir != "" || rp.XDGConfigDir != "" || rp.XDGDataDir != "" || rp.XDGCacheDir != "" || rp.XDGStateDir != "" || rp.TmpDir != "" {
		t.Fatalf("native profile must not spoof HOME/XDG/TMPDIR/Env: %+v", rp)
	}
	if _, err := rp.LaunchArgs(); err != nil {
		t.Fatalf("LaunchArgs: %v", err)
	}

	after := snapshotDir(t, mockNative)
	if !slices.Equal(before, after) {
		t.Fatalf("native directory mutated!\nbefore=%+v\nafter=%+v", before, after)
	}

	// Non-existent native dir must never be created by Register or Resolve.
	missingNative := filepath.Join(fakeHome, ".claude")
	mgr2 := account.NewManager(account.Config{HomeRoot: filepath.Join(t.TempDir(), "codices2"), GOOS: "darwin"}, adapter, nil)
	cAcct, err := mgr2.Register(ctx, account.RegisterRequest{
		AccountID: "claude-native-missing",
		Provider:  account.ProviderClaude,
		Mode:      state.IsolationNative,
		AuthState: state.AuthLoggedIn,
	})
	if err != nil {
		t.Fatalf("register missing native: %v", err)
	}
	if _, err := mgr2.Resolve(ctx, cAcct.AccountID, cAcct.Generation); err != nil {
		t.Fatalf("resolve missing native: %v", err)
	}
	if _, err := os.Lstat(missingNative); !os.IsNotExist(err) {
		t.Fatalf("native mode must never mkdir missing dir %s, err=%v", missingNative, err)
	}
}

func TestIsolatedScrubsParentEnvAndUsesIANUSHome(t *testing.T) {
	ctx := context.Background()
	_, adapter := openTestStore(t)

	ianusHome := filepath.Join(t.TempDir(), "ianus-root")
	t.Setenv("IANUS_HOME", ianusHome)
	t.Setenv("OPENAI_API_KEY", "sk-parent-leak-1234567890")
	t.Setenv("GOOGLE_API_KEY", "AIzaSyParentLeak123456789012345")
	t.Setenv("GOOGLE_GEMINI_BASE_URL", "https://evil.invalid")
	t.Setenv("XAI_API_KEY", "xai-parent-leak")

	mgr := account.NewManager(account.Config{GOOS: "darwin"}, adapter, nil)
	acct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID: "codex-env",
		Provider:  account.ProviderCodex,
		Mode:      state.IsolationIsolated,
		AuthState: state.AuthLoggedIn,
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	rp, err := mgr.Resolve(ctx, acct.AccountID, acct.Generation)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if !filepath.IsAbs(rp.VendorHome) || filepath.Base(rp.VendorHome) != "codex_home" {
		t.Fatalf("unexpected VendorHome: %q", rp.VendorHome)
	}
	wantPrefix, _ := filepath.EvalSymlinks(filepath.Dir(ianusHome))
	wantPrefix = filepath.Join(wantPrefix, "ianus-root")
	if len(rp.Account.ProfileDir) < len(wantPrefix) || rp.Account.ProfileDir[:len(wantPrefix)] != wantPrefix {
		t.Fatalf("ProfileDir %q did not use IANUS_HOME %q", rp.Account.ProfileDir, wantPrefix)
	}
	kv := envToMap(rp.Env)
	if kv["CODEX_HOME"] != rp.VendorHome || kv["HOME"] != rp.HomeDir || kv["XDG_STATE_HOME"] != rp.XDGStateDir {
		t.Fatalf("unexpected isolated env: %+v", kv)
	}
	for _, key := range []string{"OPENAI_API_KEY", "GOOGLE_API_KEY", "GOOGLE_GEMINI_BASE_URL", "XAI_API_KEY"} {
		if _, leaked := kv[key]; leaked {
			t.Fatalf("parent env key %s leaked", key)
		}
	}
}

func TestSingleSlotNativeExclusionAndConcurrentRegister(t *testing.T) {
	ctx := context.Background()
	_, adapter := openTestStore(t)
	mgr := account.NewManager(account.Config{HomeRoot: t.TempDir(), GOOS: "darwin"}, adapter, nil)

	const workers = 6
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		winners []account.Account
		errs    []error
	)
	for i := range workers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			acct, err := mgr.Register(ctx, account.RegisterRequest{
				AccountID:  fmt.Sprintf("native-%d", i),
				Provider:   account.ProviderCodex,
				Mode:       state.IsolationNative,
				ProfileDir: filepath.Join(t.TempDir(), fmt.Sprintf("n%d", i)),
				AuthState:  state.AuthLoggedIn,
			})
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				winners = append(winners, acct)
			} else {
				errs = append(errs, err)
			}
		}(i)
	}
	wg.Wait()
	if len(winners) != 1 {
		t.Fatalf("expected exactly 1 native slot winner, got %d (errs=%v)", len(winners), errs)
	}
	for _, err := range errs {
		if !errors.Is(err, state.ErrSingleSlotNativeConflict) && !errors.Is(err, journal.ErrSingleSlotNativeConflict) {
			t.Fatalf("unexpected loser error: %v", err)
		}
	}

	// After logout, another native account may acquire the single slot.
	if _, _, err := mgr.Logout(ctx, winners[0].AccountID); err != nil {
		t.Fatalf("logout winner: %v", err)
	}
	replacement, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID:  "native-replacement",
		Provider:   account.ProviderCodex,
		Mode:       state.IsolationNative,
		ProfileDir: filepath.Join(t.TempDir(), "replacement"),
		AuthState:  state.AuthLoggedIn,
	})
	if err != nil {
		t.Fatalf("register replacement after logout: %v", err)
	}
	if _, err := mgr.Resolve(ctx, replacement.AccountID, replacement.Generation); err != nil {
		t.Fatalf("resolve replacement: %v", err)
	}
}

func TestRegisterOverlapTxAndConcurrent(t *testing.T) {
	ctx := context.Background()
	_, adapter := openTestStore(t)
	homeRoot := t.TempDir()
	mgr := account.NewManager(account.Config{HomeRoot: homeRoot, GOOS: "darwin"}, adapter, nil)

	shared := filepath.Join(homeRoot, "shared-root")
	const workers = 4
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		wins    int
		overlap int
	)
	for i := range workers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			dir := shared
			if i%2 == 1 {
				dir = filepath.Join(shared, "nested")
			}
			_, err := mgr.Register(ctx, account.RegisterRequest{
				AccountID:  fmt.Sprintf("acct-%d", i),
				Provider:   account.ProviderCodex,
				Mode:       state.IsolationIsolated,
				ProfileDir: dir,
				AuthState:  state.AuthLoggedIn,
			})
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				wins++
			} else if errors.Is(err, state.ErrPathOverlap) {
				overlap++
			} else {
				t.Errorf("unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if wins != 1 || overlap != workers-1 {
		t.Fatalf("wins=%d overlap=%d, want 1 and %d", wins, overlap, workers-1)
	}

	// Reject isolated profile overlapping provider's native dir.
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	t.Setenv("USERPROFILE", fakeHome)
	_, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID:  "bad-native-clash",
		Provider:   account.ProviderCodex,
		Mode:       state.IsolationIsolated,
		ProfileDir: filepath.Join(fakeHome, ".codex"),
		AuthState:  state.AuthLoggedIn,
	})
	if !errors.Is(err, state.ErrPathOverlap) {
		t.Fatalf("expected ErrPathOverlap against native dir, got %v", err)
	}
}

func TestRegisterIsolatedDirFailureRollsBackAndAllowsRetry(t *testing.T) {
	ctx := context.Background()
	_, adapter := openTestStore(t)
	homeRoot := t.TempDir()
	mgr := account.NewManager(account.Config{HomeRoot: homeRoot, GOOS: "darwin"}, adapter, nil)

	// Case 1: regular file blocks required "home" subdir.
	profileDir := filepath.Join(homeRoot, "acct-blocked")
	if err := os.MkdirAll(profileDir, 0o700); err != nil {
		t.Fatalf("mkdir profileDir: %v", err)
	}
	blocker := filepath.Join(profileDir, "home")
	if err := os.WriteFile(blocker, []byte("block"), 0o600); err != nil {
		t.Fatalf("write blocker: %v", err)
	}
	req := account.RegisterRequest{
		AccountID:  "acct-blocked",
		Provider:   account.ProviderCodex,
		Mode:       state.IsolationIsolated,
		ProfileDir: profileDir,
		AuthState:  state.AuthLoggedIn,
	}
	if _, err := mgr.Register(ctx, req); !errors.Is(err, account.ErrInvalidInput) {
		t.Fatalf("register with blocking file err = %v, want ErrInvalidInput", err)
	}
	if _, err := adapter.GetAccount(ctx, req.AccountID); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("account must not persist on dir failure, got err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(profileDir, "codex_home")); !os.IsNotExist(err) {
		t.Fatalf("created sibling codex_home must be rolled back, err=%v", err)
	}
	if _, err := os.Lstat(blocker); err != nil {
		t.Fatalf("pre-existing blocking file must remain intact: %v", err)
	}

	// Removing the blocker allows a clean retry without self-overlap.
	if err := os.Remove(blocker); err != nil {
		t.Fatalf("remove blocker: %v", err)
	}
	acct, err := mgr.Register(ctx, req)
	if err != nil {
		t.Fatalf("retry register after removing blocker: %v", err)
	}
	if _, err := adapter.GetAccount(ctx, acct.AccountID); err != nil {
		t.Fatalf("persisted account missing after retry: %v", err)
	}
	for _, sub := range []string{"codex_home", "home", "xdg/config", "xdg/data", "xdg/cache", "xdg/state", "tmp"} {
		fi, err := os.Lstat(filepath.Join(profileDir, sub))
		if err != nil {
			t.Fatalf("expected dir %s: %v", sub, err)
		}
		if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o700 {
			t.Fatalf("dir %s perm = %o, want 0700", sub, fi.Mode().Perm())
		}
	}

	// Case 2: duplicate account_id with fresh non-overlapping dir cleans up newly created dirs.
	dupDir := filepath.Join(homeRoot, "acct-dup-dir")
	if _, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID:  req.AccountID,
		Provider:   account.ProviderCodex,
		Mode:       state.IsolationIsolated,
		ProfileDir: dupDir,
		AuthState:  state.AuthLoggedIn,
	}); !errors.Is(err, journal.ErrConflict) {
		t.Fatalf("duplicate account_id err = %v, want ErrConflict", err)
	}
	if _, err := os.Lstat(dupDir); !os.IsNotExist(err) {
		t.Fatalf("newly created dupDir must be removed on commit failure, err=%v", err)
	}

	// Case 3: read-only HomeRoot refuses mkdir (non-root POSIX) without persisting row.
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		roRoot := filepath.Join(t.TempDir(), "ro-root")
		if err := os.MkdirAll(roRoot, 0o700); err != nil {
			t.Fatalf("mkdir roRoot: %v", err)
		}
		if err := os.Chmod(roRoot, 0o500); err != nil { //nolint:gosec // G302: test read-only parent failure
			t.Fatalf("chmod roRoot 0500: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(roRoot, 0o700) }) //nolint:gosec // G302: restore perms for TempDir cleanup

		roMgr := account.NewManager(account.Config{HomeRoot: roRoot, GOOS: "darwin"}, adapter, nil)
		roReq := account.RegisterRequest{
			AccountID: "acct-ro",
			Provider:  account.ProviderCodex,
			Mode:      state.IsolationIsolated,
			AuthState: state.AuthLoggedIn,
		}
		if _, err := roMgr.Register(ctx, roReq); err == nil {
			t.Fatalf("expected error registering under read-only HomeRoot")
		}
		if _, err := adapter.GetAccount(ctx, roReq.AccountID); !errors.Is(err, journal.ErrNotFound) {
			t.Fatalf("account must not persist on read-only HomeRoot failure, got err=%v", err)
		}
		if err := os.Chmod(roRoot, 0o700); err != nil { //nolint:gosec // G302: restore writable 0700 directory perm for retry
			t.Fatalf("restore roRoot 0700: %v", err)
		}
		if _, err := roMgr.Register(ctx, roReq); err != nil {
			t.Fatalf("retry register after restoring roRoot perms: %v", err)
		}
	}
}
