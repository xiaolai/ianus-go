package account

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/state"
)

const (
	// DefaultAgyAppDataRel is the mandatory relative --app-data-dir name for agy.
	DefaultAgyAppDataRel = "antigravity-cli"
	// MaxUnixSocketPathLen is macOS sockaddr_un.sun_path length minus NUL byte.
	MaxUnixSocketPathLen = 103
)

// allowedExtraEnvKeys restricts BackendEnv.Extra to non-secret toggles.
var allowedExtraEnvKeys = map[string]struct{}{
	"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": {},
	"DISABLE_TELEMETRY":                        {},
	"DO_NOT_TRACK":                             {},
	"NO_COLOR":                                 {},
	"TERM":                                     {},
	"ANTHROPIC_DEFAULT_SONNET_MODEL":           {},
	"ANTHROPIC_DEFAULT_OPUS_MODEL":             {},
	"ANTHROPIC_DEFAULT_HAIKU_MODEL":            {},
}

// scrubbedNativeEnvKeys lists exact case-sensitive POSIX env keys stripped in
// native mode to prevent conflicting vendor overrides across accounts.
var scrubbedNativeEnvKeys = map[string]struct{}{
	"CLAUDECODE":        {},
	"OPENAI_API_KEY":    {},
	"OPENAI_BASE_URL":   {},
	"CODEX_HOME":        {},
	"CLAUDE_CONFIG_DIR": {},
	"GROK_HOME":         {},
	"GEMINI_CLI_HOME":   {},
	"GEMINI_API_KEY":    {},
	"GOOGLE_API_KEY":    {},
	"XAI_API_KEY":       {},
}

// ScrubNativeEnv returns a cloned copy of environ with conflicting vendor
// override variables removed while preserving host variables (HOME, PATH,
// USER, LANG, TMPDIR, XDG_*, SSH_AUTH_SOCK, proxy, and Keychain settings).
// Matching is case-sensitive per POSIX environment variable rules.
func ScrubNativeEnv(environ []string) []string {
	out := make([]string, 0, len(environ))
	for _, entry := range environ {
		key, _, _ := strings.Cut(entry, "=")
		if isScrubbedNativeEnvKey(key) {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func isScrubbedNativeEnvKey(key string) bool {
	if strings.HasPrefix(key, "ANTHROPIC_") || strings.HasPrefix(key, "CLAUDE_CODE_") {
		return true
	}
	_, blocked := scrubbedNativeEnvKeys[key]
	return blocked
}

// ValidateAgyAppDataRel rejects empty, absolute, separator, control-char, or
// dot/parent paths for agy --app-data-dir so it matches pkg/dialect/acp
// (single clean relative subdir name; passing an absolute path breaks
// session/new with JSON-RPC -32603).
func ValidateAgyAppDataRel(rel string) error {
	if rel == "" {
		return fmt.Errorf("%w: empty value", ErrInvalidAgyAppDataDir)
	}
	if hasUnsafeChars(rel) {
		return fmt.Errorf("%w: unsafe characters in %q", ErrInvalidAgyAppDataDir, rel)
	}
	if filepath.IsAbs(rel) || strings.HasPrefix(rel, "/") || strings.HasPrefix(rel, `\`) {
		return fmt.Errorf("%w: %q", ErrInvalidAgyAppDataDir, rel)
	}
	if strings.ContainsRune(rel, '/') || strings.ContainsRune(rel, '\\') {
		return fmt.Errorf("%w: must be a relative subdirectory name without separators: %q", ErrInvalidAgyAppDataDir, rel)
	}
	if rel == "." || rel == ".." {
		return fmt.Errorf("%w: invalid name %q", ErrInvalidAgyAppDataDir, rel)
	}
	return nil
}

// ValidateGrokSocketPath fails closed if sock is empty or exceeds the 103-byte
// macOS sun_path limit.
func ValidateGrokSocketPath(sock string) error {
	if sock == "" || hasUnsafeChars(sock) {
		return fmt.Errorf("%w: empty or invalid socket path", ErrSocketPathTooLong)
	}
	if len(sock) > MaxUnixSocketPathLen {
		return fmt.Errorf("%w: len=%d > %d (%q)", ErrSocketPathTooLong, len(sock), MaxUnixSocketPathLen, sock)
	}
	return nil
}

// resolveGrokLeaderSock returns a validated <=103-byte Unix socket path for
// grok. When <tmpDir>/grok_leader.sock exceeds MaxUnixSocketPathLen, it resolves
// a short fallback path under os.TempDir() (or /tmp if needed). When createDir
// is true, it creates the short 0o700 fallback dir and returns fallbackDir so
// callers can remove it on shutdown.
func resolveGrokLeaderSock(profileDir, tmpDir string, createDir bool) (sockPath string, fallbackDir string, err error) {
	preferred := filepath.Join(tmpDir, "grok_leader.sock")
	if len(preferred) <= MaxUnixSocketPathLen {
		return preferred, "", nil
	}
	sum := sha256.Sum256([]byte(profileDir))
	shortTag := "ig-" + hex.EncodeToString(sum[:4])

	bases := []string{os.TempDir(), "/tmp"}
	for _, rawBase := range bases {
		base, cErr := canonicalPath(rawBase)
		if cErr != nil {
			continue
		}
		dir := filepath.Join(base, shortTag)
		sock := filepath.Join(dir, "g.sock")
		if len(sock) <= MaxUnixSocketPathLen {
			if !createDir {
				if lErr := rejectLeafSymlink(dir); lErr != nil {
					return "", "", lErr
				}
				return sock, "", nil
			}
			if mkErr := ensureDirNoFollow(dir); mkErr != nil {
				return "", "", mkErr
			}
			return sock, dir, nil
		}
	}
	return "", "", fmt.Errorf("%w: no <=%d-byte fallback available for %q", ErrSocketPathTooLong, MaxUnixSocketPathLen, preferred)
}

// CleanupGrokSock removes the temporary fallback socket directory created for
// long grok profile paths. It never deletes <profile>/tmp.
func (rp ResolvedProfile) CleanupGrokSock() error {
	if rp.GrokLeaderSockDir == "" {
		return nil
	}
	return os.RemoveAll(rp.GrokLeaderSockDir)
}

func validateBackendEnv(env BackendEnv) error {
	fields := []struct {
		name string
		val  string
	}{
		{"Ref", env.Ref},
		{"BaseURL", env.BaseURL},
		{"AuthToken", env.AuthToken},
		{"APIKey", env.APIKey},
		{"Model", env.Model},
		{"SmallModel", env.SmallModel},
	}
	for _, f := range fields {
		if hasUnsafeChars(f.val) {
			return fmt.Errorf("%w: unsafe control character in %s", ErrInvalidBackendEnv, f.name)
		}
	}
	if env.BaseURL != "" {
		u, err := url.Parse(env.BaseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("%w: BaseURL must be an http(s) URL with host", ErrInvalidBackendEnv)
		}
	}
	for k, v := range env.Extra {
		if _, ok := allowedExtraEnvKeys[k]; !ok {
			return fmt.Errorf("%w: Extra key %q is not allowlisted", ErrInvalidBackendEnv, k)
		}
		if hasUnsafeChars(v) {
			return fmt.Errorf("%w: unsafe control character in Extra[%q]", ErrInvalidBackendEnv, k)
		}
	}
	return nil
}

func buildIsolatedEnv(p Provider, layout isolatedLayout, pathEnv string, be *BackendEnv) ([]string, []string) {
	env := []string{
		"HOME=" + layout.homeDir,
		"XDG_CONFIG_HOME=" + layout.xdgConfig,
		"XDG_DATA_HOME=" + layout.xdgData,
		"XDG_CACHE_HOME=" + layout.xdgCache,
		"XDG_STATE_HOME=" + layout.xdgState,
		"TMPDIR=" + layout.tmpDir,
		"PATH=" + pathEnv,
		"LANG=C.UTF-8",
	}
	var secrets []string

	switch p {
	case ProviderCodex:
		env = append(env, "CODEX_HOME="+layout.vendorHome)
	case ProviderAgy:
		// agy receives --gemini-dir and relative --app-data-dir via CLI flags.
	case ProviderGrok:
		// Dual isolation: grok unpacks ~113MB into $HOME/.grok/runtime even when GROK_HOME is set.
		env = append(env, "GROK_HOME="+layout.vendorHome)
	case ProviderGemini:
		env = append(env, "GEMINI_CLI_HOME="+layout.vendorHome)
	case ProviderClaude:
		env = append(env, "CLAUDE_CONFIG_DIR="+layout.vendorHome)
		if be != nil {
			if be.BaseURL != "" {
				env = append(env, "ANTHROPIC_BASE_URL="+be.BaseURL)
			}
			if be.AuthToken != "" {
				env = append(env, "ANTHROPIC_AUTH_TOKEN="+be.AuthToken)
				secrets = append(secrets, be.AuthToken)
			}
			if be.APIKey != "" {
				env = append(env, "ANTHROPIC_API_KEY="+be.APIKey)
				secrets = append(secrets, be.APIKey)
			}
			if be.Model != "" {
				env = append(env, "ANTHROPIC_MODEL="+be.Model)
			}
			if be.SmallModel != "" {
				env = append(env, "ANTHROPIC_SMALL_FAST_MODEL="+be.SmallModel)
			}
			_, hasDisable := be.Extra["CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC"]
			if be.BaseURL != "" && !hasDisable {
				env = append(env, "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1")
			}
			if len(be.Extra) > 0 {
				keys := make([]string, 0, len(be.Extra))
				for k := range be.Extra {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				for _, k := range keys {
					env = append(env, k+"="+be.Extra[k])
				}
			}
		}
	}
	return env, secrets
}

// LaunchArgs returns the verified canonical CLI arguments for rp's provider and
// isolation mode, failing closed on invalid agy --app-data-dir or oversized
// grok socket paths.
func (rp ResolvedProfile) LaunchArgs() ([]string, error) {
	switch rp.Account.Provider {
	case ProviderCodex:
		return []string{"app-server", "--listen", "stdio://"}, nil
	case ProviderAgy:
		if rp.Account.Mode == state.IsolationNative {
			return []string{"acp", "--stdio", "--disable-telemetry"}, nil
		}
		if err := ValidateAgyAppDataRel(rp.AgyAppDataRel); err != nil {
			return nil, err
		}
		return []string{
			"acp", "--stdio",
			"--gemini-dir", rp.VendorHome,
			"--app-data-dir", rp.AgyAppDataRel,
			"--disable-telemetry",
		}, nil
	case ProviderGrok:
		if rp.Account.Mode == state.IsolationNative {
			return []string{"agent", "stdio"}, nil
		}
		if err := ValidateGrokSocketPath(rp.GrokLeaderSock); err != nil {
			return nil, err
		}
		return []string{"agent", "--no-leader", "--leader-socket", rp.GrokLeaderSock, "stdio"}, nil
	case ProviderClaude:
		args := []string{
			"--print",
			"--input-format", "stream-json",
			"--output-format", "stream-json",
			"--verbose",
			"--permission-prompt-tool", "stdio",
		}
		if rp.Account.Mode == state.IsolationIsolated {
			args = append(args, "--no-session-persistence", "--bare")
		}
		return args, nil
	case ProviderGemini:
		return []string{"--acp"}, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedProvider, rp.Account.Provider)
	}
}

func hasUnsafeChars(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == 0x7f {
			return true
		}
	}
	return false
}
