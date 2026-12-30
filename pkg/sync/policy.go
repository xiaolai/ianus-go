package sync

import (
	"bytes"
	"path"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
)

type providerPolicy struct {
	allowFiles map[string]struct{}
	allowDirs  []string // slash-terminated relative prefixes
}

var providerPolicies = map[account.Provider]providerPolicy{
	account.ProviderCodex: {
		allowFiles: toSet(
			"config.toml",
			"config.json",
			"settings.json",
			"instructions.md",
			"AGENTS.md",
			"models_cache.json",
			"version.json",
			"history.jsonl",
		),
		allowDirs: []string{
			"sessions/",
			"archived_sessions/",
			"skills/",
			"memories/",
			"artifacts/",
			"transcripts/",
			"prompts/",
			"rules/",
		},
	},
	account.ProviderAgy: {
		allowFiles: toSet(
			"settings.json",
			"config.json",
			"config.yaml",
			"config.toml",
			"GEMINI.md",
			"AGENTS.md",
			"preferences.json",
			"antigravity-cli/settings.json",
			"antigravity-cli/config.json",
			"antigravity-cli/preferences.json",
			"antigravity-cli/GEMINI.md",
			"antigravity-cli/AGENTS.md",
		),
		allowDirs: []string{
			"sessions/",
			"transcripts/",
			"artifacts/",
			"skills/",
			"knowledge/",
			"scratch/",
			"antigravity-cli/sessions/",
			"antigravity-cli/transcripts/",
			"antigravity-cli/artifacts/",
			"antigravity-cli/skills/",
			"antigravity-cli/brain/",
		},
	},
	account.ProviderGrok: {
		allowFiles: toSet(
			"config.toml",
			"config.json",
			"settings.json",
			"preferences.json",
			"GROK.md",
			"AGENTS.md",
			"history.jsonl",
		),
		allowDirs: []string{
			"sessions/",
			"transcripts/",
			"artifacts/",
			"skills/",
			"memories/",
			"prompts/",
		},
	},
	account.ProviderClaude: {
		allowFiles: toSet(
			"settings.json",
			"config.json",
			"CLAUDE.md",
			"AGENTS.md",
			"history.jsonl",
		),
		allowDirs: []string{
			"projects/",
			"sessions/",
			"transcripts/",
			"artifacts/",
			"skills/",
			"commands/",
			"agents/",
			"plans/",
			"todos/",
		},
	},
	account.ProviderGemini: {
		allowFiles: toSet(
			"settings.json",
			"GEMINI.md",
		),
		allowDirs: []string{
			"skills/",
			"commands/",
		},
	},
}

var deniedSecretTokens = map[string]struct{}{
	"auth":        {},
	"oauth":       {},
	"token":       {},
	"tokens":      {},
	"credential":  {},
	"credentials": {},
	"keychain":    {},
	"keyring":     {},
	"secret":      {},
	"secrets":     {},
	"cookie":      {},
	"cookies":     {},
	"env":         {},
	"dotenv":      {},
	"netrc":       {},
	"npmrc":       {},
	"pypirc":      {},
	"pgpass":      {},
	"password":    {},
	"passwd":      {},
	"apikey":      {},
	"jwt":         {},
	"privkey":     {},
	"pem":         {},
	"p12":         {},
	"pfx":         {},
	"jks":         {},
	"keystore":    {},
	"kdbx":        {},
	"login":       {},
	"accounts":    {},
}

var deniedSecretExts = map[string]struct{}{
	".env":      {},
	".pem":      {},
	".key":      {},
	".p12":      {},
	".pfx":      {},
	".jks":      {},
	".keystore": {},
	".kdbx":     {},
	".netrc":    {},
	".npmrc":    {},
	".pypirc":   {},
	".pgpass":   {},
}

var (
	segmentTokenSplitRe = regexp.MustCompile(`[^a-z0-9]+`)
	pemHeaderRe         = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`)
	xAPIKeyRe           = regexp.MustCompile(`(?i)\bx-api-key\b["']?\s*[:=]\s*["']?[^\s"'\\,;]+`)
	sessionIDPairRe     = regexp.MustCompile(`(?i)(?:"session_id"|'session_id'|\bsession_id\b)(\s*[:=]\s*)(?:"([^"\r\n\\]*)"|'([^'\r\n\\]*)'|([^\s"'&\\,;{}\[\]]+))`)
)

// IsSecretPath reports whether any segment or extension of relSlash matches
// the hard secret denylist.
func IsSecretPath(relSlash string) bool {
	cleaned := path.Clean(strings.TrimPrefix(relSlash, "/"))
	if cleaned == "." || cleaned == "" {
		return false
	}
	parts := strings.Split(cleaned, "/")
	for _, seg := range parts {
		lower := strings.ToLower(seg)
		if lower == ".env" || strings.HasPrefix(lower, ".env.") || strings.HasSuffix(lower, ".env") {
			return true
		}
		norm := strings.ReplaceAll(lower, "-", "_")
		if strings.Contains(norm, "api_key") || strings.Contains(norm, "access_token") ||
			strings.Contains(norm, "refresh_token") || strings.Contains(norm, "id_token") ||
			strings.Contains(norm, "oauth_creds") || strings.Contains(norm, "private_key") ||
			strings.Contains(norm, "session_token") || strings.HasPrefix(norm, "id_rsa") ||
			strings.HasPrefix(norm, "id_ed25519") || strings.HasPrefix(norm, "id_ecdsa") {
			return true
		}
		if ext := path.Ext(lower); ext != "" {
			if _, denied := deniedSecretExts[ext]; denied {
				return true
			}
		}
		for _, tok := range segmentTokenSplitRe.Split(lower, -1) {
			if tok == "" {
				continue
			}
			if _, denied := deniedSecretTokens[tok]; denied {
				return true
			}
		}
	}
	return false
}

// ClassifyPath evaluates hard secret denylist first, then the explicit
// per-provider non-secret allowlist.
func ClassifyPath(p account.Provider, relSlash string) (allowed bool, reason Reason) {
	if IsSecretPath(relSlash) {
		return false, ReasonSecretPath
	}
	pol, ok := providerPolicies[p]
	if !ok {
		return false, ReasonNotAllowlisted
	}
	if _, ok := pol.allowFiles[relSlash]; ok {
		return true, ""
	}
	for _, prefix := range pol.allowDirs {
		if strings.HasPrefix(relSlash, prefix) {
			return true, ""
		}
	}
	return false, ReasonNotAllowlisted
}

// shouldEnterDir reports whether dirRelSlash (without trailing slash) is an
// allowlisted dir, inside an allowlisted dir, or a strict ancestor of an
// allowlisted file/dir.
func shouldEnterDir(p account.Provider, dirRelSlash string) bool {
	if dirRelSlash == "" || dirRelSlash == "." {
		return true
	}
	if IsSecretPath(dirRelSlash) {
		return false
	}
	pol, ok := providerPolicies[p]
	if !ok {
		return false
	}
	withSlash := dirRelSlash + "/"
	for _, prefix := range pol.allowDirs {
		if strings.HasPrefix(withSlash, prefix) || strings.HasPrefix(prefix, withSlash) {
			return true
		}
	}
	for f := range pol.allowFiles {
		if strings.HasPrefix(f, withSlash) {
			return true
		}
	}
	return false
}

// ScanContent rejects binary/non-UTF-8 content, PEM private keys, x-api-key
// fields, and any content altered by redactor.RedactText (static secret patterns
// or registered exact literals), while allowing harmless non-secret
// "session_id" metadata keys in transcripts and configs.
func ScanContent(data []byte, redactor *activity.Redactor) (ok bool, reason Reason, detail string) {
	if bytes.IndexByte(data, 0) >= 0 || !utf8.Valid(data) {
		return false, ReasonBinaryOrOversize, "binary or invalid UTF-8 content refused"
	}
	text := string(data)
	if pemHeaderRe.MatchString(text) {
		return false, ReasonSecretCanary, "PEM private key header detected"
	}
	baseline := normalizeControlChars(text)
	if xAPIKeyRe.MatchString(baseline) {
		return false, ReasonSecretCanary, "x-api-key header or field detected"
	}
	if redactor == nil {
		redactor = activity.NewRedactor()
	}
	redacted := redactor.RedactText(text)
	if redacted == baseline {
		return true, "", ""
	}
	if masked, ok := maskHarmlessSessionIDs(baseline, redactor); ok && redactor.RedactText(masked) == masked {
		return true, "", ""
	}
	return false, ReasonSecretCanary, "activity.Redactor canary detected secret material"
}

func maskHarmlessSessionIDs(baseline string, redactor *activity.Redactor) (string, bool) {
	locs := sessionIDPairRe.FindAllStringSubmatchIndex(baseline, -1)
	if len(locs) == 0 {
		return "", false
	}
	var b strings.Builder
	b.Grow(len(baseline))
	cursor := 0
	for _, loc := range locs {
		fullMatch := baseline[loc[0]:loc[1]]
		sepStart := loc[2]
		keyPart := baseline[loc[0]:sepStart]
		rawKey := strings.Trim(keyPart, `"'`)
		if redactor.RedactText(rawKey) != rawKey {
			return "", false
		}
		if fullRedacted := redactor.RedactText(fullMatch); !strings.Contains(strings.ToLower(fullRedacted), "session_id") {
			return "", false
		}
		val := extractSessionIDValue(baseline, loc)
		if val != "" && redactor.RedactText(val) != val {
			return "", false
		}
		b.WriteString(baseline[cursor:loc[0]])
		if strings.HasPrefix(keyPart, `"`) {
			b.WriteString(`"sync_sess_id"`)
		} else if strings.HasPrefix(keyPart, `'`) {
			b.WriteString(`'sync_sess_id'`)
		} else {
			b.WriteString(`sync_sess_id`)
		}
		b.WriteString(baseline[sepStart:loc[1]])
		cursor = loc[1]
	}
	b.WriteString(baseline[cursor:])
	return b.String(), true
}

func extractSessionIDValue(s string, loc []int) string {
	for _, pairIdx := range [3]int{4, 6, 8} {
		if loc[pairIdx] >= 0 && loc[pairIdx+1] >= 0 {
			return s[loc[pairIdx]:loc[pairIdx+1]]
		}
	}
	return ""
}

func normalizeControlChars(s string) string {
	hasCtrl := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == 0x7f {
			hasCtrl = true
			break
		}
	}
	if !hasCtrl {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			b.WriteByte(' ')
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func toSet(items ...string) map[string]struct{} {
	m := make(map[string]struct{}, len(items))
	for _, item := range items {
		m[item] = struct{}{}
	}
	return m
}
