// Package activity provides the Activity Stream redaction boundary,
// typed L0/L1/L2 envelopes, and non-blocking fan-out bus.
package activity

import (
	"encoding/json"
	"regexp"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"
)

const (
	// RedactedPlaceholder replaces scrubbed secret values.
	RedactedPlaceholder = "[REDACTED]"
	// scanAheadRunes mirrors CLIProxyAPI SafeDiagnosticForLog: scan beyond the
	// final truncation cutoff before redacting so secret prefixes cannot leak.
	scanAheadRunes = 256
)

var (
	authHeaderRe   = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[^\s"',;\\]+`)
	cookieHeaderRe = regexp.MustCompile(`(?i)\b((?:set-)?cookie)(["']?\s*:\s*["']?)([^"'\r\n\\]+)`)
	kvSecretRe     = regexp.MustCompile(`(?i)\b(access_token|refresh_token|id_token|x[-_]api[-_]key|api[-_]key|apikey|authorization|password|secret|token|cookie|session_id|session_token|lgm_[a-z0-9_]*)\b(["']?\s*[:=]\s*["']?)(\[REDACTED\]|[^"'&\s\\,;]+)`)
	// Covers JSON-escaped delimiters (\u0026 = '&', \u003f = '?'), common token prefixes, and 3-part JWTs.
	prefixedTokenRe = regexp.MustCompile(`(?:ya29\.[A-Za-z0-9._-]+|1//[A-Za-z0-9._-]+|sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|AIza[0-9A-Za-z_-]{20,}|AKIA[0-9A-Z]{16}|lgm_[A-Za-z0-9_-]+|eyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+)`)
	jsonDelimRe     = regexp.MustCompile(`(?i)(\\u0026|\\u003f)`)
)

// Redactor applies RedactText/SafeDiagnostic plus dynamic exact-literal secret
// scrubbing (e.g., operator-supplied BackendEnv tokens that bypass static
// regexes). Safe for concurrent use and idempotent on already-redacted input.
type Redactor struct {
	mu       sync.RWMutex
	secrets  map[string]struct{}
	replacer *strings.Replacer
}

// NewRedactor constructs a Redactor preloaded with optional exact-literal secrets.
func NewRedactor(literals ...string) *Redactor {
	r := &Redactor{
		secrets: make(map[string]struct{}, len(literals)),
	}
	for _, lit := range literals {
		r.addSecretLocked(lit)
	}
	r.rebuildLocked()
	return r
}

// RegisterSecret registers an exact-literal secret for scrubbing.
// Empty strings are ignored. Thread-safe and idempotent.
func (r *Redactor) RegisterSecret(secret string) {
	if r == nil || secret == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.secrets == nil {
		r.secrets = make(map[string]struct{})
	}
	if r.addSecretLocked(secret) {
		r.rebuildLocked()
	}
}

func (r *Redactor) addSecretLocked(secret string) bool {
	if secret == "" || secret == RedactedPlaceholder {
		return false
	}
	added := false
	if _, exists := r.secrets[secret]; !exists {
		r.secrets[secret] = struct{}{}
		added = true
	}
	if esc := jsonEscapedString(secret); esc != "" && esc != secret && esc != RedactedPlaceholder {
		if _, exists := r.secrets[esc]; !exists {
			r.secrets[esc] = struct{}{}
			added = true
		}
	}
	return added
}

func (r *Redactor) rebuildLocked() {
	if len(r.secrets) == 0 {
		r.replacer = nil
		return
	}
	keys := make([]string, 0, len(r.secrets))
	for k := range r.secrets {
		keys = append(keys, k)
	}
	// Longest-first order ensures longer secrets take precedence over shorter substrings.
	sort.Slice(keys, func(i, j int) bool {
		if len(keys[i]) != len(keys[j]) {
			return len(keys[i]) > len(keys[j])
		}
		return keys[i] < keys[j]
	})
	pairs := make([]string, 0, len(keys)*2)
	for _, k := range keys {
		pairs = append(pairs, k, RedactedPlaceholder)
	}
	r.replacer = strings.NewReplacer(pairs...)
}

func (r *Redactor) currentReplacer() *strings.Replacer {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	rep := r.replacer
	r.mu.RUnlock()
	return rep
}

// RedactText scrubs registered exact-literal secrets and static patterns, and
// strips ASCII control characters. Idempotent on already-redacted input.
func (r *Redactor) RedactText(s string) string {
	if s == "" {
		return ""
	}
	out := stripControlChars(s)
	if rep := r.currentReplacer(); rep != nil {
		out = replaceOutsidePlaceholders(out, rep)
	}
	return redactPatterns(out)
}

// RedactBytes scrubs secrets from a byte slice, returning a newly allocated slice.
func (r *Redactor) RedactBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	if len(b) == 0 {
		return []byte{}
	}
	return []byte(r.RedactText(string(b)))
}

// SafeDiagnostic scans beyond maxRunes before redacting and truncating so
// secret prefixes straddling the truncation boundary are never exposed.
// Registered exact-literal secrets are scrubbed before truncation so literals
// longer than scanAheadRunes cannot leak a prefix.
func (r *Redactor) SafeDiagnostic(s string, maxRunes int) string {
	if maxRunes <= 0 || s == "" {
		return ""
	}
	out := stripControlChars(s)
	if rep := r.currentReplacer(); rep != nil {
		out = replaceOutsidePlaceholders(out, rep)
	}
	scanned := truncateRunes(out, maxRunes+scanAheadRunes)
	redacted := redactPatterns(scanned)
	return truncateRunes(redacted, maxRunes)
}

// RedactEnvelope scrubs all text, metadata, kind, payload, and raw fields of e
// and returns a copy with Redacted set to true.
func (r *Redactor) RedactEnvelope(e Envelope) Envelope {
	e.ServerID = r.RedactText(e.ServerID)
	e.SessionID = r.RedactText(e.SessionID)
	e.TurnID = r.RedactText(e.TurnID)
	e.AccountID = r.RedactText(e.AccountID)
	e.Provider = r.RedactText(e.Provider)
	e.Dialect = r.RedactText(e.Dialect)
	e.Kind = Kind(r.RedactText(string(e.Kind)))
	e.Payload = r.RedactJSON(e.Payload)
	e.Raw = r.RedactJSON(e.Raw)
	e.Redacted = true
	return e
}

// RedactText scrubs common API keys, bearer/basic auth headers, key=value
// credentials (including JSON-escaped query delimiters), and ASCII control
// characters. Safe and idempotent on already-redacted input.
func RedactText(s string) string {
	if s == "" {
		return ""
	}
	return redactPatterns(stripControlChars(s))
}

// SafeDiagnostic scans beyond maxRunes before redacting and truncating so
// secret prefixes straddling the truncation boundary are never exposed.
func SafeDiagnostic(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	scanned := truncateRunes(s, maxRunes+scanAheadRunes)
	redacted := RedactText(scanned)
	return truncateRunes(redacted, maxRunes)
}

func redactPatterns(s string) string {
	out := authHeaderRe.ReplaceAllString(s, "${1} "+RedactedPlaceholder)
	out = cookieHeaderRe.ReplaceAllStringFunc(out, func(m string) string {
		parts := cookieHeaderRe.FindStringSubmatch(m)
		if len(parts) != 4 {
			return RedactedPlaceholder
		}
		if parts[3] == RedactedPlaceholder {
			return m
		}
		return parts[1] + parts[2] + RedactedPlaceholder
	})
	out = redactWithJSONDelims(out)
	out = kvSecretRe.ReplaceAllStringFunc(out, func(m string) string {
		parts := kvSecretRe.FindStringSubmatch(m)
		if len(parts) != 4 {
			return RedactedPlaceholder
		}
		if parts[3] == RedactedPlaceholder {
			return m
		}
		return parts[1] + parts[2] + RedactedPlaceholder
	})
	out = prefixedTokenRe.ReplaceAllString(out, RedactedPlaceholder)
	return out
}

// replaceOutsidePlaceholders runs rep only on spans outside existing
// RedactedPlaceholder tokens so secrets like "REDACTED" remain idempotent.
func replaceOutsidePlaceholders(s string, rep *strings.Replacer) string {
	idx := strings.Index(s, RedactedPlaceholder)
	if idx < 0 {
		return rep.Replace(s)
	}
	var b strings.Builder
	b.Grow(len(s))
	rest := s
	for idx >= 0 {
		if idx > 0 {
			b.WriteString(rep.Replace(rest[:idx]))
		}
		b.WriteString(RedactedPlaceholder)
		rest = rest[idx+len(RedactedPlaceholder):]
		idx = strings.Index(rest, RedactedPlaceholder)
	}
	if rest != "" {
		b.WriteString(rep.Replace(rest))
	}
	return b.String()
}

func jsonEscapedString(s string) string {
	b, err := json.Marshal(s)
	if err != nil || len(b) < 2 {
		return ""
	}
	return string(b[1 : len(b)-1])
}

func redactWithJSONDelims(s string) string {
	if !jsonDelimRe.MatchString(s) {
		return s
	}
	// Split on JSON-escaped '&' / '?' so kvSecretRe doesn't consume across escaped params.
	indices := jsonDelimRe.FindAllStringIndex(s, -1)
	var b strings.Builder
	b.Grow(len(s))
	last := 0
	for _, idx := range indices {
		seg := s[last:idx[0]]
		b.WriteString(kvSecretRe.ReplaceAllString(seg, "${1}${2}"+RedactedPlaceholder))
		b.WriteString(s[idx[0]:idx[1]])
		last = idx[1]
	}
	b.WriteString(kvSecretRe.ReplaceAllString(s[last:], "${1}${2}"+RedactedPlaceholder))
	return b.String()
}

func stripControlChars(s string) string {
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

func truncateRunes(s string, maxRunes int) string {
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}
