package account

import "github.com/xiaolai/ianus-go/pkg/state"

var capabilityMatrix = []CapabilityEntry{
	{
		Provider:   ProviderCodex,
		GOOS:       "darwin",
		Capability: CapDirIsolated,
		Status:     StatusSupported,
		Notes:      "CODEX_HOME + HOME isolated (codex 0.180.0); file auth store verified; keyring override triggers shared OS keychain caveat; native mode is single_slot_native.",
	},
	{
		Provider:   ProviderAgy,
		GOOS:       "darwin",
		Capability: CapDirIsolated,
		Status:     StatusSupported,
		Notes:      "verified live: HOME+XDG isolates agy usage/login --status with zero host Keychain leak; acp uses --gemini-dir + relative --app-data-dir; native mode is single_slot_native.",
	},
	{
		Provider:   ProviderGrok,
		GOOS:       "darwin",
		Capability: CapDirIsolated,
		Status:     StatusSupported,
		Notes:      "verified live: GROK_HOME + HOME isolation with isolated & native profiles; --no-leader --leader-socket <=103B; native mode is single_slot_native.",
	},
	{
		Provider:   ProviderClaude,
		GOOS:       "darwin",
		Capability: CapDirIsolated,
		Status:     StatusSupported,
		Notes:      "CLAUDE_CONFIG_DIR + HOME + --bare --no-session-persistence skips Keychain and /tmp/cc-socks/ (claude 2.1.358); native mode is single_slot_native.",
	},
	{
		Provider:   ProviderGemini,
		GOOS:       "darwin",
		Capability: CapDirIsolated,
		Status:     StatusUnverifiedOffline,
		Notes:      "GEMINI_CLI_HOME=<profile_dir>/gemini_home + HOME isolated; not yet probed against a live gemini binary on macOS for Keychain leakage.",
	},
	{
		Provider:   ProviderCodex,
		GOOS:       "linux",
		Capability: CapDirIsolated,
		Status:     StatusUnverifiedOffline,
		Notes:      "Not probed on Linux in Wave 0 macOS recon; verify zero DBus secret-service leakage before promoting to Supported.",
	},
	{
		Provider:   ProviderAgy,
		GOOS:       "linux",
		Capability: CapDirIsolated,
		Status:     StatusUnverifiedOffline,
		Notes:      "Not probed on Linux in Wave 0 macOS recon; verify zero DBus secret-service leakage before promoting to Supported.",
	},
	{
		Provider:   ProviderGrok,
		GOOS:       "linux",
		Capability: CapDirIsolated,
		Status:     StatusUnverifiedOffline,
		Notes:      "Not probed on Linux in Wave 0 macOS recon; verify dual GROK_HOME+HOME isolation and zero DBus secret-service leakage.",
	},
	{
		Provider:   ProviderClaude,
		GOOS:       "linux",
		Capability: CapDirIsolated,
		Status:     StatusUnverifiedOffline,
		Notes:      "Not probed on Linux in Wave 0 macOS recon; verify --bare isolation and zero DBus secret-service leakage.",
	},
	{
		Provider:   ProviderGemini,
		GOOS:       "linux",
		Capability: CapDirIsolated,
		Status:     StatusUnverifiedOffline,
		Notes:      "Not probed on Linux; verify GEMINI_CLI_HOME+HOME isolation and zero DBus secret-service leakage before promoting to Supported.",
	},
}

// CapabilityMatrix returns a copy of the per-(provider, GOOS) isolation matrix.
func CapabilityMatrix() []CapabilityEntry {
	out := make([]CapabilityEntry, len(capabilityMatrix))
	copy(out, capabilityMatrix)
	return out
}

// LookupCapability returns the isolation capability entry for (p, goos).
// Unknown provider/OS pairs fail closed with StatusUnsupported.
func LookupCapability(p Provider, goos string) CapabilityEntry {
	for _, entry := range capabilityMatrix {
		if entry.Provider == p && entry.GOOS == goos {
			return entry
		}
	}
	return CapabilityEntry{
		Provider:   p,
		GOOS:       goos,
		Capability: CapDirIsolated,
		Status:     StatusUnsupported,
		Notes:      "unsupported provider/os combination",
	}
}

// LookupModeCapability reports the effective capability entry for a specific
// isolation mode on (p, goos). Native mode always maps to CapSingleSlotNative.
func LookupModeCapability(p Provider, goos string, mode state.IsolationMode) CapabilityEntry {
	entry := LookupCapability(p, goos)
	if entry.Status == StatusUnsupported {
		return entry
	}
	switch mode {
	case state.IsolationIsolated:
		return entry
	case state.IsolationNative:
		entry.Capability = CapSingleSlotNative
		return entry
	default:
		entry.Status = StatusUnsupported
		entry.Notes = "invalid isolation mode"
		return entry
	}
}

// AllCapabilitiesFor returns all isolation properties relevant to (p, goos),
// including CapOSKeychainShared when authenticated OS keychain fallback has not
// been ruled out offline.
func AllCapabilitiesFor(p Provider, goos string) []IsolationCapability {
	entry := LookupCapability(p, goos)
	if entry.Status == StatusUnsupported {
		return nil
	}
	caps := []IsolationCapability{CapDirIsolated}
	switch p {
	case ProviderCodex, ProviderAgy, ProviderGrok, ProviderGemini:
		caps = append(caps, CapOSKeychainShared)
	case ProviderClaude:
		// --bare explicitly skips Keychain reads in isolated mode.
	}
	return append(caps, CapSingleSlotNative)
}

// DialectForProvider maps a stable Provider identifier to its versioned wire
// dialect ID without creating a package dependency on pkg/dialect.
func DialectForProvider(p Provider) (string, bool) {
	switch p {
	case ProviderCodex:
		return "codexapp-v1", true
	case ProviderAgy, ProviderGrok, ProviderGemini:
		return "acp-v1", true
	case ProviderClaude:
		return "claudestream-v1", true
	default:
		return "", false
	}
}
