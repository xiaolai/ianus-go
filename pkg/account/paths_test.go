package account_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func TestPathsOverlapOrNest(t *testing.T) {
	base := t.TempDir()
	acctA := filepath.Join(base, "acct")
	acctB := filepath.Join(base, "acct2")
	acctChild := filepath.Join(acctA, "sub", "leaf")
	if err := os.MkdirAll(acctChild, 0o700); err != nil {
		t.Fatalf("mkdir child: %v", err)
	}
	if err := os.MkdirAll(acctB, 0o700); err != nil {
		t.Fatalf("mkdir sibling: %v", err)
	}

	symToA := filepath.Join(base, "sym-to-a")
	if err := os.Symlink(acctA, symToA); err != nil {
		t.Fatalf("symlink to a: %v", err)
	}
	dangling := filepath.Join(base, "dangling-into-a")
	if err := os.Symlink(filepath.Join(acctA, "future"), dangling); err != nil {
		t.Fatalf("dangling symlink: %v", err)
	}
	loopA := filepath.Join(base, "loop-a")
	loopB := filepath.Join(base, "loop-b")
	if err := os.Symlink(loopB, loopA); err != nil {
		t.Fatalf("loopA: %v", err)
	}
	if err := os.Symlink(loopA, loopB); err != nil {
		t.Fatalf("loopB: %v", err)
	}

	cases := []struct {
		name string
		a    string
		b    string
		want bool
	}{
		{"exact", acctA, acctA, true},
		{"case-insensitive", acctA, strings.ToUpper(acctA), true},
		{"child-of-a", acctA, acctChild, true},
		{"parent-of-a", acctChild, acctA, true},
		{"nonexistent-nested", acctA, filepath.Join(acctA, "new", "dir"), true},
		{"sibling-boundary", acctA, acctB, false},
		{"sibling-prefix-case", acctA, strings.ToUpper(acctB), false},
		{"symlink-exact", acctA, symToA, true},
		{"symlink-parent-nested", acctA, filepath.Join(symToA, "child"), true},
		{"dangling-symlink-into-a", acctA, dangling, true},
		{"dot-traversal", acctA, filepath.Join(acctB, "..", "acct"), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := account.PathsOverlapOrNest(tc.a, tc.b)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("PathsOverlapOrNest(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}

	if _, err := account.PathsOverlapOrNest(loopA, acctA); !errors.Is(err, account.ErrSymlinkRefused) {
		t.Fatalf("expected ErrSymlinkRefused for symlink loop, got %v", err)
	}
	if _, err := account.PathsOverlapOrNest("", acctA); !errors.Is(err, account.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for empty path, got %v", err)
	}
}

func TestIsolatedCreates0700AndRefusesSymlinks(t *testing.T) {
	ctx := context.Background()
	_, adapter := openTestStore(t)

	// Keep parent mode 0o755 to verify Manager does NOT chmod pre-existing HomeRoot.
	homeRoot := filepath.Join(t.TempDir(), "codices")
	if err := os.MkdirAll(homeRoot, 0o755); err != nil { //nolint:gosec // G301: intentional 0o755 parent to prove no parent chmod
		t.Fatalf("mkdir homeRoot: %v", err)
	}
	if err := os.Chmod(homeRoot, 0o755); err != nil { //nolint:gosec // G302: intentional 0o755 parent to prove no parent chmod
		t.Fatalf("chmod homeRoot: %v", err)
	}
	mgr := account.NewManager(account.Config{HomeRoot: homeRoot, GOOS: "darwin"}, adapter, nil)

	acct, err := mgr.Register(ctx, account.RegisterRequest{
		AccountID: "codex-01",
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

	for _, dir := range []string{
		rp.Account.ProfileDir,
		rp.VendorHome,
		rp.HomeDir,
		rp.XDGConfigDir,
		rp.XDGDataDir,
		rp.XDGCacheDir,
		rp.XDGStateDir,
		rp.TmpDir,
	} {
		fi, err := os.Lstat(dir)
		if err != nil {
			t.Fatalf("lstat %s: %v", dir, err)
		}
		if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o700 {
			t.Fatalf("dir %s perm = %#o, want 0o700", dir, fi.Mode().Perm())
		}
	}
	rootFI, err := os.Lstat(homeRoot)
	if err != nil {
		t.Fatalf("lstat homeRoot: %v", err)
	}
	if runtime.GOOS != "windows" && rootFI.Mode().Perm() != 0o755 {
		t.Fatalf("pre-existing HomeRoot perm mutated to %#o, want 0o755", rootFI.Mode().Perm())
	}

	// Refuse leaf symlink as explicit ProfileDir.
	outside := t.TempDir()
	symLeaf := filepath.Join(t.TempDir(), "sym-acct")
	if err := os.Symlink(outside, symLeaf); err != nil {
		t.Fatalf("symlink leaf: %v", err)
	}
	_, err = mgr.Register(ctx, account.RegisterRequest{
		AccountID:  "sym-leaf",
		Provider:   account.ProviderCodex,
		Mode:       state.IsolationIsolated,
		ProfileDir: symLeaf,
		AuthState:  state.AuthLoggedIn,
	})
	if !errors.Is(err, account.ErrSymlinkRefused) {
		t.Fatalf("expected ErrSymlinkRefused for symlink ProfileDir, got %v", err)
	}

	// Refuse subdir symlink swapped inside an existing isolated account.
	symTarget := t.TempDir()
	if err := os.RemoveAll(rp.TmpDir); err != nil {
		t.Fatalf("remove tmpDir: %v", err)
	}
	if err := os.Symlink(symTarget, rp.TmpDir); err != nil {
		t.Fatalf("symlink tmpDir: %v", err)
	}
	if _, err := mgr.Resolve(ctx, acct.AccountID, acct.Generation); !errors.Is(err, account.ErrSymlinkRefused) {
		t.Fatalf("expected ErrSymlinkRefused for symlinked tmp dir, got %v", err)
	}

	// Refuse symlinked HomeRoot itself.
	symRoot := filepath.Join(t.TempDir(), "sym-root")
	if err := os.Symlink(t.TempDir(), symRoot); err != nil {
		t.Fatalf("symlink homeRoot: %v", err)
	}
	symMgr := account.NewManager(account.Config{HomeRoot: symRoot, GOOS: "darwin"}, adapter, nil)
	_, err = symMgr.Register(ctx, account.RegisterRequest{
		AccountID: "codex-02",
		Provider:  account.ProviderCodex,
		Mode:      state.IsolationIsolated,
		AuthState: state.AuthLoggedIn,
	})
	if !errors.Is(err, account.ErrSymlinkRefused) {
		t.Fatalf("expected ErrSymlinkRefused for symlinked HomeRoot, got %v", err)
	}
}
