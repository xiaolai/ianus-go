// Package activity provides the Activity Stream redaction boundary and
// (in Phase 1) the typed L0/L1/L2 envelope and non-blocking fan-out bus.
package activity

import (
	"regexp"
	"strings"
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
	authHeaderRe = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[^\s"',;\\]+`)
	kvSecretRe   = regexp.MustCompile(`(?i)\b(access_token|refresh_token|id_token|api_key|apikey|authorization|password|secret|token|cookie|session_id|lgm_[a-z0-9_]*)\b(\s*[:=]\s*["']?)([^"'&\s\\,;]+)`)
	// Covers JSON-escaped delimiters (\u0026 = '&', \u003f = '?') and common token prefixes.
	prefixedTokenRe = regexp.MustCompile(`(?:ya29\.[A-Za-z0-9._-]+|1//[A-Za-z0-9._-]+|sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|AIza[0-9A-Za-z_-]{20,}|AKIA[0-9A-Z]{16}|lgm_[A-Za-z0-9_-]+)`)
	jsonDelimRe     = regexp.MustCompile(`(?i)(\\u0026|\\u003f)`)
)

// RedactText scrubs common API keys, bearer/basic auth headers, key=value
// credentials (including JSON-escaped query delimiters), and ASCII control
// characters. Safe and idempotent on already-redacted input.
func RedactText(s string) string {
	if s == "" {
		return ""
	}
	// Strip ASCII control characters (prevents CR/LF log injection).
	out := stripControlChars(s)

	// Normalize JSON-escaped delimiters into plain separators only for matching.
	out = redactWithJSONDelims(out)
	out = authHeaderRe.ReplaceAllString(out, "${1} "+RedactedPlaceholder)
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
