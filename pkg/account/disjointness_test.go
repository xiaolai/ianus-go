package account

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/state"
)

func makeIsolatedSpec(root, id string, p Provider, goos string) NamespaceSpec {
	base := filepath.Join(root, string(p), id)
	return NamespaceSpec{
		AccountID:    id,
		Provider:     p,
		Mode:         state.IsolationIsolated,
		GOOS:         goos,
		ProfileDir:   base,
		VendorHome:   filepath.Join(base, "vendor"),
		HomeDir:      filepath.Join(base, "home"),
		XDGConfigDir: filepath.Join(base, "xdg", "config"),
		XDGDataDir:   filepath.Join(base, "xdg", "data"),
		XDGCacheDir:  filepath.Join(base, "xdg", "cache"),
		XDGStateDir:  filepath.Join(base, "xdg", "state"),
		TmpDir:       filepath.Join(base, "tmp"),
		LockPath:     filepath.Join(root, "locks", id+".lock"),
	}
}

func TestCheckNamespaceDisjointnessIsolatedAndKeychainHonesty(t *testing.T) {
	root := t.TempDir()
	a := makeIsolatedSpec(root, "a", ProviderCodex, "darwin")
	b := makeIsolatedSpec(root, "b", ProviderCodex, "darwin")

	report, err := CheckNamespaceDisjointness(a, b)
	if err != nil {
		t.Fatalf("CheckNamespaceDisjointness: %v", err)
	}
	if !report.Disjoint || !report.PathsDisjoint {
		t.Fatalf("expected paths disjoint, got %+v", report)
	}
	// Must NOT claim OS Keychain isolation unless proven.
	if report.KeychainIsolated || report.SharedKeychainRisk != KeychainRiskUnproven {
		t.Fatalf("expected unproven keychain risk, got %+v", report)
	}
	if !strings.Contains(report.Reason, "unproven") {
		t.Fatalf("reason should honestly note unproven keychain, got %q", report.Reason)
	}

	// Proven distinct Keychain namespaces report isolated_proven.
	a.KeychainNamespace = "keychain-a"
	a.KeychainProven = true
	b.KeychainNamespace = "keychain-b"
	b.KeychainProven = true
	report, err = CheckNamespaceDisjointness(a, b)
	if err != nil {
		t.Fatalf("proven disjoint: %v", err)
	}
	if !report.Disjoint || !report.KeychainIsolated || report.SharedKeychainRisk != KeychainRiskIsolatedProven {
		t.Fatalf("expected isolated_proven, got %+v", report)
	}

	// Same explicit KeychainNamespace fails closed as shared.
	b.KeychainNamespace = "KEYCHAIN-A"
	report, err = CheckNamespaceDisjointness(a, b)
	if err != nil {
		t.Fatalf("shared keychain: %v", err)
	}
	if report.Disjoint || !report.PathsDisjoint || report.SharedKeychainRisk != KeychainRiskShared {
		t.Fatalf("expected Disjoint=false shared keychain, got %+v", report)
	}

	// Native mode for same provider flags shared host Keychain.
	nA := makeIsolatedSpec(root, "na", ProviderGrok, "darwin")
	nB := makeIsolatedSpec(root, "nb", ProviderGrok, "darwin")
	nB.Mode = state.IsolationNative
	report, err = CheckNamespaceDisjointness(nA, nB)
	if err != nil {
		t.Fatalf("native shared keychain: %v", err)
	}
	if report.Disjoint || report.SharedKeychainRisk != KeychainRiskShared {
		t.Fatalf("expected shared keychain for native mode, got %+v", report)
	}
}

func TestCheckNamespaceDisjointnessOverlapNestSymlinkAndLock(t *testing.T) {
	root := t.TempDir()
	a := makeIsolatedSpec(root, "a", ProviderAgy, "darwin")
	b := makeIsolatedSpec(root, "b", ProviderAgy, "darwin")

	// Nested lock path inside account A's profile dir.
	b.LockPath = filepath.Join(a.ProfileDir, "b.lock")
	report, err := CheckNamespaceDisjointness(a, b)
	if err != nil {
		t.Fatalf("nested lock: %v", err)
	}
	if report.Disjoint || report.PathsDisjoint || len(report.Conflicts) == 0 {
		t.Fatalf("expected nested lock conflict, got %+v", report)
	}

	// Reset lock and test symlink alias on TmpDir.
	b.LockPath = filepath.Join(root, "locks", "b.lock")
	if err := os.MkdirAll(a.TmpDir, 0o700); err != nil {
		t.Fatalf("mkdir a.TmpDir: %v", err)
	}
	symTmp := filepath.Join(root, "b-tmp-alias")
	if err := os.Symlink(a.TmpDir, symTmp); err != nil {
		t.Fatalf("symlink tmp: %v", err)
	}
	b.TmpDir = symTmp
	report, err = CheckNamespaceDisjointness(a, b)
	if err != nil {
		t.Fatalf("symlink alias: %v", err)
	}
	if report.Disjoint || report.PathsDisjoint || len(report.Conflicts) == 0 {
		t.Fatalf("expected symlink alias conflict, got %+v", report)
	}
	if report.Conflicts[0].Reason != "symlink_alias" {
		t.Fatalf("expected symlink_alias reason, got %+v", report.Conflicts[0])
	}

	// Shared Grok leader socket collision.
	gA := makeIsolatedSpec(root, "ga", ProviderGrok, "darwin")
	gB := makeIsolatedSpec(root, "gb", ProviderGrok, "darwin")
	sharedSock := filepath.Join(root, "shared.sock")
	gA.GrokLeaderSock = sharedSock
	gB.GrokLeaderSock = sharedSock
	report, err = CheckNamespaceDisjointness(gA, gB)
	if err != nil {
		t.Fatalf("shared sock: %v", err)
	}
	if report.Disjoint || report.PathsDisjoint {
		t.Fatalf("expected shared sock conflict, got %+v", report)
	}

	// Empty spec rejected fail-closed.
	if _, err := CheckNamespaceDisjointness(NamespaceSpec{}, gB); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty spec err = %v, want ErrInvalidInput", err)
	}

	// CheckProfileDisjointness convenience wrapper.
	rpA := ResolvedProfile{
		Account:    Account{AccountID: "pa", Provider: ProviderClaude, Mode: state.IsolationIsolated, ProfileDir: filepath.Join(root, "pa")},
		VendorHome: filepath.Join(root, "pa", "claude_config"),
		HomeDir:    filepath.Join(root, "pa", "home"),
		TmpDir:     filepath.Join(root, "pa", "tmp"),
	}
	rpB := ResolvedProfile{
		Account:    Account{AccountID: "pb", Provider: ProviderClaude, Mode: state.IsolationIsolated, ProfileDir: filepath.Join(root, "pb")},
		VendorHome: filepath.Join(root, "pb", "claude_config"),
		HomeDir:    filepath.Join(root, "pb", "home"),
		TmpDir:     filepath.Join(root, "pb", "tmp"),
	}
	report, err = CheckProfileDisjointness(rpA, rpB, filepath.Join(root, "la.lock"), filepath.Join(root, "lb.lock"), "linux")
	if err != nil {
		t.Fatalf("CheckProfileDisjointness: %v", err)
	}
	if !report.Disjoint || !report.PathsDisjoint || report.SharedKeychainRisk != KeychainRiskUnproven {
		t.Fatalf("unexpected profile disjointness report: %+v", report)
	}
}
