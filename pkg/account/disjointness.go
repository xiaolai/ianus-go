package account

import (
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/state"
)

// KeychainRisk classifies OS Keychain namespace isolation honestly without
// claiming full OS Keychain isolation unless proven.
type KeychainRisk string

const (
	// KeychainRiskShared means both namespaces provably share an OS Keychain.
	KeychainRiskShared KeychainRisk = "shared"
	// KeychainRiskUnproven means filesystem paths may be disjoint, but OS
	// Keychain isolation has not been independently proven.
	KeychainRiskUnproven KeychainRisk = "unproven"
	// KeychainRiskIsolatedProven means both sides carry distinct proven
	// Keychain namespaces.
	KeychainRiskIsolatedProven KeychainRisk = "isolated_proven"
)

// NamespaceSpec captures all filesystem, lock, socket, and OS Keychain
// namespace coordinates bound to one account execution context.
type NamespaceSpec struct {
	AccountID         string
	Provider          Provider
	Mode              state.IsolationMode
	GOOS              string
	ProfileDir        string
	VendorHome        string
	HomeDir           string
	XDGConfigDir      string
	XDGDataDir        string
	XDGCacheDir       string
	XDGStateDir       string
	TmpDir            string
	LockPath          string
	GrokLeaderSock    string
	KeychainNamespace string
	KeychainProven    bool
}

// NamespaceSpecFromProfile builds a NamespaceSpec from a ResolvedProfile,
// optional lockPath, and goos (defaults to runtime.GOOS when empty).
func NamespaceSpecFromProfile(rp ResolvedProfile, lockPath, goos string) NamespaceSpec {
	if goos == "" {
		goos = runtime.GOOS
	}
	return NamespaceSpec{
		AccountID:      rp.Account.AccountID,
		Provider:       rp.Account.Provider,
		Mode:           rp.Account.Mode,
		GOOS:           goos,
		ProfileDir:     rp.Account.ProfileDir,
		VendorHome:     rp.VendorHome,
		HomeDir:        rp.HomeDir,
		XDGConfigDir:   rp.XDGConfigDir,
		XDGDataDir:     rp.XDGDataDir,
		XDGCacheDir:    rp.XDGCacheDir,
		XDGStateDir:    rp.XDGStateDir,
		TmpDir:         rp.TmpDir,
		LockPath:       lockPath,
		GrokLeaderSock: rp.GrokLeaderSock,
	}
}

// DisjointnessConflict reports one detected path overlap, nesting, or symlink alias.
type DisjointnessConflict struct {
	FieldA string `json:"field_a"`
	PathA  string `json:"path_a"`
	FieldB string `json:"field_b"`
	PathB  string `json:"path_b"`
	Reason string `json:"reason"`
}

// DisjointnessReport describes the outcome of CheckNamespaceDisjointness.
// PathsDisjoint reports filesystem/lock/socket disjointness only;
// KeychainIsolated is true ONLY when both sides prove distinct OS Keychain
// namespaces.
type DisjointnessReport struct {
	Disjoint           bool                   `json:"disjoint"`
	PathsDisjoint      bool                   `json:"paths_disjoint"`
	KeychainIsolated   bool                   `json:"keychain_isolated"`
	SharedKeychainRisk KeychainRisk           `json:"shared_keychain_risk"`
	Reason             string                 `json:"reason"`
	Conflicts          []DisjointnessConflict `json:"conflicts,omitempty"`
}

type namedPath struct {
	field string
	raw   string
	clean string
	canon string
}

// CheckProfileDisjointness compares two ResolvedProfiles (plus optional lock paths).
func CheckProfileDisjointness(a, b ResolvedProfile, lockA, lockB, goos string) (DisjointnessReport, error) {
	return CheckNamespaceDisjointness(
		NamespaceSpecFromProfile(a, lockA, goos),
		NamespaceSpecFromProfile(b, lockB, goos),
	)
}

// CheckNamespaceDisjointness verifies that canonicalized profile, vendor home,
// home, tmp, XDG, socket, and lock paths for a and b do not overlap, nest, or
// symlink-alias, and evaluates OS Keychain sharing honestly.
func CheckNamespaceDisjointness(a, b NamespaceSpec) (DisjointnessReport, error) {
	pathsA, err := collectCanonicalPaths(a)
	if err != nil {
		return DisjointnessReport{}, fmt.Errorf("account: namespace A: %w", err)
	}
	pathsB, err := collectCanonicalPaths(b)
	if err != nil {
		return DisjointnessReport{}, fmt.Errorf("account: namespace B: %w", err)
	}
	if len(pathsA) == 0 || len(pathsB) == 0 {
		return DisjointnessReport{}, fmt.Errorf("%w: both namespace specs must specify at least one path", ErrInvalidInput)
	}

	var conflicts []DisjointnessConflict
	for _, pa := range pathsA {
		for _, pb := range pathsB {
			if !pathsOverlapCanonical(pa.canon, pb.canon) {
				continue
			}
			reason := "overlap_or_nest"
			if !pathsOverlapCanonical(pa.clean, pb.clean) {
				reason = "symlink_alias"
			}
			conflicts = append(conflicts, DisjointnessConflict{
				FieldA: pa.field,
				PathA:  pa.raw,
				FieldB: pb.field,
				PathB:  pb.raw,
				Reason: reason,
			})
		}
	}

	kcRisk, kcIsolated, kcReason := evaluateKeychainRisk(a, b)
	pathsDisjoint := len(conflicts) == 0
	report := DisjointnessReport{
		Disjoint:           pathsDisjoint && kcRisk != KeychainRiskShared,
		PathsDisjoint:      pathsDisjoint,
		KeychainIsolated:   kcIsolated,
		SharedKeychainRisk: kcRisk,
		Conflicts:          conflicts,
	}

	switch {
	case !pathsDisjoint:
		first := conflicts[0]
		report.Reason = fmt.Sprintf(
			"path conflict (%s): %s (%q) vs %s (%q) (%d total conflict(s)); keychain_risk=%s",
			first.Reason, first.FieldA, first.PathA, first.FieldB, first.PathB, len(conflicts), kcRisk,
		)
	case kcRisk == KeychainRiskShared:
		report.Reason = fmt.Sprintf("paths disjoint, but %s", kcReason)
	case kcRisk == KeychainRiskIsolatedProven:
		report.Reason = "paths and proven OS Keychain namespaces are disjoint"
	default:
		report.Reason = fmt.Sprintf("paths disjoint; %s", kcReason)
	}
	return report, nil
}

func collectCanonicalPaths(spec NamespaceSpec) ([]namedPath, error) {
	fields := []struct {
		name string
		val  string
	}{
		{"profile_dir", spec.ProfileDir},
		{"vendor_home", spec.VendorHome},
		{"home_dir", spec.HomeDir},
		{"xdg_config_dir", spec.XDGConfigDir},
		{"xdg_data_dir", spec.XDGDataDir},
		{"xdg_cache_dir", spec.XDGCacheDir},
		{"xdg_state_dir", spec.XDGStateDir},
		{"tmp_dir", spec.TmpDir},
		{"lock_path", spec.LockPath},
		{"grok_leader_sock", spec.GrokLeaderSock},
	}
	out := make([]namedPath, 0, len(fields))
	for _, f := range fields {
		if f.val == "" {
			continue
		}
		canon, err := canonicalPath(f.val)
		if err != nil {
			return nil, fmt.Errorf("%s %q: %w", f.name, f.val, err)
		}
		clean := filepath.Clean(f.val)
		if !filepath.IsAbs(clean) {
			if abs, aErr := filepath.Abs(clean); aErr == nil {
				clean = abs
			}
		}
		out = append(out, namedPath{
			field: f.name,
			raw:   f.val,
			clean: clean,
			canon: canon,
		})
	}
	return out, nil
}

func evaluateKeychainRisk(a, b NamespaceSpec) (KeychainRisk, bool, string) {
	nsA := strings.ToLower(strings.TrimSpace(a.KeychainNamespace))
	nsB := strings.ToLower(strings.TrimSpace(b.KeychainNamespace))

	if nsA != "" && nsB != "" && nsA == nsB {
		return KeychainRiskShared, false, fmt.Sprintf("shared OS Keychain namespace %q", a.KeychainNamespace)
	}
	if a.KeychainProven && b.KeychainProven && nsA != "" && nsB != "" && nsA != nsB {
		return KeychainRiskIsolatedProven, true, "distinct proven OS Keychain namespaces"
	}
	if a.Provider != "" && a.Provider == b.Provider &&
		(a.Mode == state.IsolationNative || b.Mode == state.IsolationNative) {
		return KeychainRiskShared, false, fmt.Sprintf("native mode for %s shares host OS Keychain namespace", a.Provider)
	}

	goosA := a.GOOS
	if goosA == "" {
		goosA = runtime.GOOS
	}
	goosB := b.GOOS
	if goosB == "" {
		goosB = runtime.GOOS
	}
	if a.Provider != "" && a.Provider == b.Provider {
		capsA := AllCapabilitiesFor(a.Provider, goosA)
		capsB := AllCapabilitiesFor(b.Provider, goosB)
		if slices.Contains(capsA, CapOSKeychainShared) || slices.Contains(capsB, CapOSKeychainShared) {
			return KeychainRiskUnproven, false, fmt.Sprintf("OS Keychain isolation is unproven for %s on %s/%s (shared keychain risk remains)", a.Provider, goosA, goosB)
		}
	}
	return KeychainRiskUnproven, false, "OS Keychain isolation is not proven offline"
}
