// Package plugins provides opt-in, disabled-by-default Tier 4 HTTP quota
// plugins (DeepSeek balance, Claude OAuth usage/profile, and loopback-only
// Gravitas multi-account agy). All plugins refuse HTTP redirects, bound
// response bodies to 1 MiB, detect HTTP 200 in-band errors, and never read
// .env files or mutate tokens.
package plugins

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/quota"
)

const (
	// DefaultMaxResponseBytes caps plugin HTTP response bodies at 1 MiB.
	DefaultMaxResponseBytes int64 = 1 << 20
	// DefaultPluginTimeout is the default HTTP timeout for Tier 4 plugins.
	DefaultPluginTimeout = 10 * time.Second
)

var (
	// ErrRedirectRefused indicates an HTTP 3xx redirect was blocked to avoid credential leaks.
	ErrRedirectRefused = errors.New("quota/plugins: HTTP redirect refused")
	// ErrResponseTooLarge indicates an HTTP response body exceeded DefaultMaxResponseBytes.
	ErrResponseTooLarge = errors.New("quota/plugins: HTTP response exceeds size limit")
	// ErrInBandError indicates an HTTP 200 JSON payload contained an error envelope.
	ErrInBandError = errors.New("quota/plugins: upstream returned in-band error payload")
	// ErrNonLoopbackURL indicates a loopback-only plugin received a non-loopback host.
	ErrNonLoopbackURL = errors.New("quota/plugins: URL host must be loopback IP (127.0.0.1 or ::1)")
)

// NewSafeHTTPClient returns an http.Client that refuses all redirects so
// Authorization headers can never be forwarded across hosts.
func NewSafeHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = DefaultPluginTimeout
	}
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func safeClient(client *http.Client) *http.Client {
	if client == nil {
		return NewSafeHTTPClient(DefaultPluginTimeout)
	}
	cp := *client
	cp.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &cp
}

// ReadLimitedBody reads at most limit bytes from r, failing with
// ErrResponseTooLarge when the stream contains more data.
func ReadLimitedBody(r io.Reader, limit int64) ([]byte, error) {
	if limit <= 0 {
		limit = DefaultMaxResponseBytes
	}
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, ErrResponseTooLarge
	}
	return data, nil
}

// CheckInBandError rejects HTTP 200 JSON payloads containing a top-level
// {"error": ...} object or [{"error": ...}] array envelope.
func CheckInBandError(body []byte) error {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil
	}
	switch trimmed[0] {
	case '{':
		var obj map[string]json.RawMessage
		if json.Unmarshal(trimmed, &obj) == nil {
			if rawErr, ok := obj["error"]; ok && hasErrorValue(rawErr) {
				return fmt.Errorf("%w: %s", ErrInBandError, quota.SanitizeError(extractErrorText(rawErr)))
			}
		}
	case '[':
		var items []json.RawMessage
		if json.Unmarshal(trimmed, &items) == nil {
			for _, item := range items {
				it := bytes.TrimSpace(item)
				if len(it) == 0 || it[0] != '{' {
					continue
				}
				var obj map[string]json.RawMessage
				if json.Unmarshal(it, &obj) == nil {
					if rawErr, ok := obj["error"]; ok && hasErrorValue(rawErr) {
						return fmt.Errorf("%w: %s", ErrInBandError, quota.SanitizeError(extractErrorText(rawErr)))
					}
				}
			}
		}
	}
	return nil
}

func hasErrorValue(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("false")) || bytes.Equal(trimmed, []byte(`""`)) {
		return false
	}
	return true
}

func extractErrorText(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var e struct {
			Message json.RawMessage `json:"message"`
			Type    json.RawMessage `json:"type"`
		}
		if err := json.Unmarshal(trimmed, &e); err == nil {
			if m := quota.StrictString(e.Message); m != nil {
				return *m
			}
			if tp := quota.StrictString(e.Type); tp != nil {
				return *tp
			}
		}
	}
	if s := quota.StrictString(trimmed); s != nil {
		return *s
	}
	return string(trimmed)
}

// RequireLoopbackURL validates that rawURL uses http(s) and a literal loopback
// IP address (127.0.0.1 / ::1), rejecting hostnames and remote IPs fail-closed.
func RequireLoopbackURL(rawURL string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%w: invalid URL", ErrNonLoopbackURL)
	}
	host := u.Hostname()
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return nil, fmt.Errorf("%w: host %q", ErrNonLoopbackURL, host)
	}
	return u, nil
}

func doSafeGet(ctx context.Context, client *http.Client, endpoint string, headers map[string]string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := safeClient(client).Do(req) //nolint:gosec // G107: plugin endpoints are explicitly configured by callers or loopback-guarded
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return resp.StatusCode, nil, fmt.Errorf("%w (HTTP %d)", ErrRedirectRefused, resp.StatusCode)
	}
	body, err := ReadLimitedBody(resp.Body, DefaultMaxResponseBytes)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}

func scrubAndSanitize(s string, secret string, redactor func(string) string) string {
	if secret != "" {
		s = strings.ReplaceAll(s, secret, "[REDACTED]")
	}
	if redactor != nil {
		s = redactor(s)
	}
	return quota.SanitizeError(s)
}

func nowOrClock(reqNow time.Time, clock func() time.Time) time.Time {
	if !reqNow.IsZero() {
		return reqNow
	}
	if clock != nil {
		return clock().UTC()
	}
	return time.Now().UTC()
}

func basePluginObs(req quota.ProbeRequest, now time.Time) quota.Observation {
	ttl := req.TTL
	if ttl <= 0 {
		ttl = quota.DefaultTTL
	}
	return quota.Observation{
		AccountID:    req.Account.AccountID,
		Provider:     req.Account.Provider,
		Generation:   req.Account.Generation,
		Mode:         req.Account.Mode,
		Source:       quota.SourcePluginHTTP,
		Scope:        quota.ScopeAccount,
		ScopeKey:     "",
		Availability: quota.AvailabilityError,
		FetchedAt:    now,
		TTL:          ttl,
		TTLSeconds:   int64(ttl / time.Second),
		Windows:      []quota.QuotaWindow{},
	}
}
