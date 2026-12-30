package cliproxy

import (
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"
)

const (
	redactedPlaceholder = "[REDACTED]"
	maxErrorRunes       = 512
	scanAheadRunes      = 256
)

var (
	authHeaderRe    = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[^\s"',;\\]+`)
	kvSecretRe      = regexp.MustCompile(`(?i)\b(access_token|refresh_token|id_token|api_key|apikey|authorization|password|secret|token|cookie|session_id|lgm_[a-z0-9_]*)\b(["']?\s*[:=]\s*["']?)(\[REDACTED\]|[^"'&\s\\,;]+)`)
	prefixedTokenRe = regexp.MustCompile(`(?:ya29\.[A-Za-z0-9._-]+|1//[A-Za-z0-9._-]+|\bsk-[A-Za-z0-9_-]{8,}|gh[pousr]_[A-Za-z0-9]{20,}|AIza[0-9A-Za-z_-]{20,}|AKIA[0-9A-Z]{16}|lgm_[A-Za-z0-9_-]+)`)
	htmlPrefixRe    = regexp.MustCompile(`(?is)^\s*(?:<!doctype\s+html|<html\b|<head\b|<body\b)`)
)

type errorRedactor struct {
	replacer *strings.Replacer
}

func newErrorRedactor(literals ...string) *errorRedactor {
	seen := make(map[string]struct{}, len(literals))
	keys := make([]string, 0, len(literals))
	for _, s := range literals {
		if s == "" || s == redactedPlaceholder {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		keys = append(keys, s)
	}
	if len(keys) == 0 {
		return &errorRedactor{}
	}
	sort.Slice(keys, func(i, j int) bool {
		if len(keys[i]) != len(keys[j]) {
			return len(keys[i]) > len(keys[j])
		}
		return keys[i] < keys[j]
	})
	pairs := make([]string, 0, len(keys)*2)
	for _, k := range keys {
		pairs = append(pairs, k, redactedPlaceholder)
	}
	return &errorRedactor{replacer: strings.NewReplacer(pairs...)}
}

func (r *errorRedactor) sanitizeErrorBody(raw []byte, contentType string) string {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return ""
	}
	if strings.Contains(strings.ToLower(contentType), "text/html") || htmlPrefixRe.MatchString(s) {
		return "[HTML error body omitted]"
	}
	s = stripControlChars(s)
	if r != nil && r.replacer != nil {
		s = r.replacer.Replace(s)
	}
	scanned := truncateRunes(s, maxErrorRunes+scanAheadRunes)
	redacted := redactPatterns(scanned)
	return strings.TrimSpace(truncateRunes(redacted, maxErrorRunes))
}

func redactPatterns(s string) string {
	out := authHeaderRe.ReplaceAllString(s, "${1} "+redactedPlaceholder)
	out = kvSecretRe.ReplaceAllStringFunc(out, func(m string) string {
		parts := kvSecretRe.FindStringSubmatch(m)
		if len(parts) != 4 {
			return redactedPlaceholder
		}
		if parts[3] == redactedPlaceholder {
			return m
		}
		return parts[1] + parts[2] + redactedPlaceholder
	})
	out = prefixedTokenRe.ReplaceAllString(out, redactedPlaceholder)
	return out
}

func stripControlChars(s string) string {
	hasCtrl := false
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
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

func truncateRunes(s string, max int) string {
	if max <= 0 || utf8.RuneCountInString(s) <= max {
		return s
	}
	count := 0
	for i := range s {
		if count == max {
			return s[:i]
		}
		count++
	}
	return s
}
