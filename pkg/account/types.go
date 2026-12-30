// Package account manages provider identity, isolated vs. zero-mutation native
// profile layout, path-overlap refusal, in-memory BackendEnv injection, and the
// per-(provider, os) isolation capability matrix.
package account

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/state"
)

// Provider identifies a stable AI CLI provider family (decoupled from versioned
// wire dialect identifiers).
type Provider string

const (
	ProviderCodex  Provider = "codex"
	ProviderAgy    Provider = "agy"
	ProviderGrok   Provider = "grok"
	ProviderClaude Provider = "claude"
	ProviderGemini Provider = "gemini"
)

// Valid reports whether p is one of the five supported provider identifiers.
func (p Provider) Valid() bool {
	switch p {
	case ProviderCodex, ProviderAgy, ProviderGrok, ProviderClaude, ProviderGemini:
		return true
	default:
		return false
	}
}

// IsolationCapability classifies how a provider isolates account state on an OS.
type IsolationCapability uint8

const (
	// CapDirIsolated isolates state in a private 0o700 directory with minimal env.
	CapDirIsolated IsolationCapability = iota
	// CapOSKeychainShared warns that OS keychain storage may be shared across accounts.
	CapOSKeychainShared
	// CapSingleSlotNative binds to the vendor's native directory with zero mutation.
	CapSingleSlotNative
)

// String returns the canonical snake_case name of c.
func (c IsolationCapability) String() string {
	switch c {
	case CapDirIsolated:
		return "dir_isolated"
	case CapOSKeychainShared:
		return "os_keychain_shared"
	case CapSingleSlotNative:
		return "single_slot_native"
	default:
		return fmt.Sprintf("IsolationCapability(%d)", c)
	}
}

// MarshalText implements encoding.TextMarshaler.
func (c IsolationCapability) MarshalText() ([]byte, error) {
	switch c {
	case CapDirIsolated, CapOSKeychainShared, CapSingleSlotNative:
		return []byte(c.String()), nil
	default:
		return nil, fmt.Errorf("account: invalid IsolationCapability(%d)", c)
	}
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (c *IsolationCapability) UnmarshalText(text []byte) error {
	v, err := parseIsolationCapability(string(text))
	if err != nil {
		return err
	}
	*c = v
	return nil
}

// UnmarshalJSON accepts both canonical JSON strings and legacy integer values 0..2.
func (c *IsolationCapability) UnmarshalJSON(data []byte) error {
	return unmarshalAccountEnumJSON(data, CapSingleSlotNative, parseIsolationCapability, "IsolationCapability", c)
}

func parseIsolationCapability(s string) (IsolationCapability, error) {
	switch s {
	case "dir_isolated":
		return CapDirIsolated, nil
	case "os_keychain_shared":
		return CapOSKeychainShared, nil
	case "single_slot_native":
		return CapSingleSlotNative, nil
	default:
		return 0, fmt.Errorf("account: invalid IsolationCapability %q", s)
	}
}

// SupportStatus reports verification status for a capability entry.
type SupportStatus uint8

const (
	// StatusSupported means verified with a live offline/hermetic receipt.
	StatusSupported SupportStatus = iota
	// StatusUnverifiedOffline means not yet probed on this target OS.
	StatusUnverifiedOffline
	// StatusUnsupported fails closed.
	StatusUnsupported
)

// String returns the canonical snake_case name of s.
func (s SupportStatus) String() string {
	switch s {
	case StatusSupported:
		return "supported"
	case StatusUnverifiedOffline:
		return "unverified_offline"
	case StatusUnsupported:
		return "unsupported"
	default:
		return fmt.Sprintf("SupportStatus(%d)", s)
	}
}

// MarshalText implements encoding.TextMarshaler.
func (s SupportStatus) MarshalText() ([]byte, error) {
	switch s {
	case StatusSupported, StatusUnverifiedOffline, StatusUnsupported:
		return []byte(s.String()), nil
	default:
		return nil, fmt.Errorf("account: invalid SupportStatus(%d)", s)
	}
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (s *SupportStatus) UnmarshalText(text []byte) error {
	v, err := parseSupportStatus(string(text))
	if err != nil {
		return err
	}
	*s = v
	return nil
}

// UnmarshalJSON accepts both canonical JSON strings and legacy integer values 0..2.
func (s *SupportStatus) UnmarshalJSON(data []byte) error {
	return unmarshalAccountEnumJSON(data, StatusUnsupported, parseSupportStatus, "SupportStatus", s)
}

func parseSupportStatus(s string) (SupportStatus, error) {
	switch s {
	case "supported":
		return StatusSupported, nil
	case "unverified_offline":
		return StatusUnverifiedOffline, nil
	case "unsupported":
		return StatusUnsupported, nil
	default:
		return 0, fmt.Errorf("account: invalid SupportStatus %q", s)
	}
}

func unmarshalAccountEnumJSON[T ~uint8](data []byte, maxVal T, parse func(string) (T, error), typeName string, dst *T) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return fmt.Errorf("account: empty %s JSON", typeName)
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return fmt.Errorf("account: invalid %s JSON string: %w", typeName, err)
		}
		v, err := parse(s)
		if err != nil {
			return err
		}
		*dst = v
		return nil
	}
	n, err := strconv.ParseUint(string(trimmed), 10, 8)
	if err != nil || n > uint64(maxVal) {
		return fmt.Errorf("account: invalid %s JSON value %s", typeName, string(trimmed))
	}
	*dst = T(n)
	return nil
}

// CapabilityEntry describes isolation support for a (provider, GOOS) pair.
type CapabilityEntry struct {
	Provider   Provider            `json:"provider"`
	GOOS       string              `json:"goos"`
	Capability IsolationCapability `json:"capability"`
	Status     SupportStatus       `json:"status"`
	Notes      string              `json:"notes"`
}

// BackendEnv carries operator-supplied endpoint/auth overrides (e.g., DeepSeek
// Anthropic-compatible API for Claude). Strictly in-memory: never read from
// .env, never inherited from parent process env, never persisted to SQLite, and
// never logged.
type BackendEnv struct {
	Ref        string            // non-secret operator label stored in accounts.backend_env_ref
	BaseURL    string            // e.g., ANTHROPIC_BASE_URL
	AuthToken  string            // registered in SecretRegistrar immediately
	APIKey     string            // registered in SecretRegistrar immediately
	Model      string            // ANTHROPIC_MODEL
	SmallModel string            // ANTHROPIC_SMALL_FAST_MODEL
	Extra      map[string]string // allowlisted non-secret overrides only
}

// Secrets returns all non-empty credential literals carried by b for
// registration with activity.Redactor.RegisterSecret.
func (b BackendEnv) Secrets() []string {
	var out []string
	if b.AuthToken != "" {
		out = append(out, b.AuthToken)
	}
	if b.APIKey != "" {
		out = append(out, b.APIKey)
	}
	return out
}

func (b BackendEnv) clone() BackendEnv {
	cp := b
	if b.Extra != nil {
		cp.Extra = make(map[string]string, len(b.Extra))
		for k, v := range b.Extra {
			cp.Extra[k] = v
		}
	}
	return cp
}

// Account mirrors the persisted accounts table row without secret material.
type Account struct {
	AccountID      string              `json:"account_id"`
	Provider       Provider            `json:"provider"`
	Mode           state.IsolationMode `json:"mode"`
	ProfileDir     string              `json:"profile_dir"`
	Generation     int64               `json:"generation"`
	AuthState      state.AuthState     `json:"auth_state"`
	IdentityDigest string              `json:"identity_digest"`
	Quarantined    bool                `json:"quarantined"`
	BackendEnvRef  string              `json:"backend_env_ref"`
}

// RegisterRequest registers a new account profile. ProfileDir is optional;
// Manager resolves the canonical default before passing the request to Store.
type RegisterRequest struct {
	AccountID      string
	Provider       Provider
	Mode           state.IsolationMode
	ProfileDir     string
	AuthState      state.AuthState
	IdentityDigest string
	BackendEnvRef  string
}

// ResolvedProfile is the validated execution layout and minimal environment
// returned by Manager.Resolve.
type ResolvedProfile struct {
	Account           Account
	IsolationScope    string // "isolated:<account_id>" or "native:<provider>"
	VendorHome        string // CODEX_HOME | agy_gemini | GROK_HOME | CLAUDE_CONFIG_DIR
	HomeDir           string // isolated <root>/home (empty in native mode)
	XDGConfigDir      string
	XDGDataDir        string
	XDGCacheDir       string
	XDGStateDir       string
	TmpDir            string
	AgyAppDataRel     string   // mandatory relative name (default "antigravity-cli")
	GrokLeaderSock    string   // validated <= MaxUnixSocketPathLen (103 bytes)
	GrokLeaderSockDir string   // non-empty only when a short 0o700 fallback dir was created
	Env               []string // strict minimal allowlist; nil in native mode
	secrets           []string
}

// Secrets returns exact-literal credential values injected into Env so callers
// can register them with activity.Redactor.RegisterSecret.
func (rp ResolvedProfile) Secrets() []string {
	if len(rp.secrets) == 0 {
		return nil
	}
	out := make([]string, len(rp.secrets))
	copy(out, rp.secrets)
	return out
}

// SecretRegistrar registers exact-literal secret values with a redactor.
// *activity.Redactor satisfies this interface directly.
type SecretRegistrar interface {
	RegisterSecret(secret string)
}

// Store is the persistence contract implemented by *journal.Store via a thin
// adapter in pkg/runtime.
type Store interface {
	RegisterAccountTx(ctx context.Context, req RegisterRequest, checkOverlap func(existingDirs []string) error) (Account, error)
	GetAccount(ctx context.Context, accountID string) (Account, error)
	ListAccounts(ctx context.Context, provider Provider) ([]Account, error)
	UpdateAuthState(ctx context.Context, accountID string, auth state.AuthState, identityDigest string) (Account, error)
	LogoutAtomic(ctx context.Context, accountID string) (Account, int, error)
	QuarantineAtomic(ctx context.Context, accountID string, note string) (Account, int, error)
	HasActiveNativeSlot(ctx context.Context, provider Provider, excludeAccountID string) (bool, error)
}

// ProxyConfig configures explicit outbound proxy variables for isolated
// accounts. A zero ProxyConfig preserves the hermetic isolated default (no
// proxy variables injected or inherited).
type ProxyConfig struct {
	InheritHost bool
	HTTPProxy   string
	HTTPSProxy  string
	ALLProxy    string
	NoProxy     string
}

// Config configures Manager.
type Config struct {
	HomeRoot      string // default filepath.Join(userHome, ".codices"); t.TempDir() in tests
	GOOS          string // default runtime.GOOS
	AgyAppDataRel string // optional relative dir name for agy (default "antigravity-cli")
	PathEnv       string // optional PATH override for isolated child Env
	Proxy         ProxyConfig
}

var (
	ErrInvalidInput              = errors.New("account: invalid input")
	ErrUnsupportedProvider       = errors.New("account: unsupported provider")
	ErrUnsupportedCapability     = errors.New("account: unsupported provider/os capability")
	ErrSymlinkRefused            = errors.New("account: symlink path refused")
	ErrInvalidAgyAppDataDir      = errors.New("account: agy --app-data-dir must be a clean relative path")
	ErrSocketPathTooLong         = errors.New("account: unix socket path exceeds 103-byte sun_path limit")
	ErrInvalidBackendEnv         = errors.New("account: invalid backend env configuration")
	ErrInvalidProxyConfig        = errors.New("account: invalid proxy configuration")
	ErrBackendEnvNativeForbidden = errors.New("account: backend env overrides are forbidden in native mode")
	ErrBackendEnvProvider        = errors.New("account: backend env overrides are supported only for claude")
	ErrIdentityMismatch          = errors.New("account: identity or backend_env_ref mismatch")
)

const maxAccountIDLen = 128

var validAccountIDRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

func validateAccountID(id string) error {
	if id == "" || len(id) > maxAccountIDLen {
		return fmt.Errorf("%w: account_id length must be 1..%d", ErrInvalidInput, maxAccountIDLen)
	}
	if id == "." || id == ".." || !validAccountIDRe.MatchString(id) {
		return fmt.Errorf("%w: invalid account_id %q", ErrInvalidInput, id)
	}
	return nil
}

// IdentityDigest computes lowercase hex sha256(provider + ":" + canonicalSubject).
func IdentityDigest(p Provider, canonicalSubject string) string {
	sum := sha256.Sum256([]byte(string(p) + ":" + strings.TrimSpace(canonicalSubject)))
	return hex.EncodeToString(sum[:])
}
