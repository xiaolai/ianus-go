package account

import (
	"fmt"
	"net/url"
	"sort"
	"strings"
)

func isAllowedProxyScheme(scheme string) bool {
	switch scheme {
	case "http", "https", "socks5", "socks5h":
		return true
	}
	return false
}

func validateProxyURL(fieldName, raw string) error {
	if hasUnsafeChars(raw) {
		return fmt.Errorf("%w: unsafe control character in %s", ErrInvalidProxyConfig, fieldName)
	}
	rawScheme, _, hasColon := strings.Cut(raw, ":")
	if !hasColon || !isAllowedProxyScheme(rawScheme) {
		return fmt.Errorf("%w: %s scheme must be lowercase http, https, socks5, or socks5h", ErrInvalidProxyConfig, fieldName)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%w: invalid %s URL", ErrInvalidProxyConfig, fieldName)
	}
	if !isAllowedProxyScheme(u.Scheme) {
		return fmt.Errorf("%w: %s scheme must be lowercase http, https, socks5, or socks5h", ErrInvalidProxyConfig, fieldName)
	}
	if u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("%w: %s must include a non-empty host", ErrInvalidProxyConfig, fieldName)
	}
	return nil
}

// ValidateProxyConfig validates explicit outbound proxy settings without
// echoing URL credentials in returned errors.
func ValidateProxyConfig(cfg ProxyConfig) error {
	for _, f := range [3]struct{ name, val string }{
		{"HTTPProxy", cfg.HTTPProxy},
		{"HTTPSProxy", cfg.HTTPSProxy},
		{"ALLProxy", cfg.ALLProxy},
	} {
		if f.val != "" {
			if err := validateProxyURL(f.name, f.val); err != nil {
				return err
			}
		}
	}
	if cfg.NoProxy != "" && hasUnsafeChars(cfg.NoProxy) {
		return fmt.Errorf("%w: unsafe control character in NoProxy", ErrInvalidProxyConfig)
	}
	return nil
}

// ResolveProxyEnv computes deterministic uppercase+lowercase proxy env entries
// and deduplicated embedded URL credentials for isolated child processes.
// A zero ProxyConfig returns (nil, nil, nil).
func ResolveProxyEnv(cfg ProxyConfig, hostEnv []string) (env []string, secrets []string, err error) {
	if cfg == (ProxyConfig{}) {
		return nil, nil, nil
	}
	resolved := cfg
	if cfg.InheritHost {
		host := collectProxyEnv(hostEnv)
		pick := func(cur, upper, lower string) string {
			if cur != "" {
				return cur
			}
			if v := host[upper]; v != "" {
				return v
			}
			return host[lower]
		}
		resolved.HTTPProxy = pick(resolved.HTTPProxy, "HTTP_PROXY", "http_proxy")
		resolved.HTTPSProxy = pick(resolved.HTTPSProxy, "HTTPS_PROXY", "https_proxy")
		resolved.ALLProxy = pick(resolved.ALLProxy, "ALL_PROXY", "all_proxy")
		resolved.NoProxy = pick(resolved.NoProxy, "NO_PROXY", "no_proxy")
	}
	if err := ValidateProxyConfig(resolved); err != nil {
		return nil, nil, err
	}
	secrets = extractProxySecrets(resolved)
	for _, p := range [4]struct{ up, low, val string }{
		{"HTTP_PROXY", "http_proxy", resolved.HTTPProxy},
		{"HTTPS_PROXY", "https_proxy", resolved.HTTPSProxy},
		{"ALL_PROXY", "all_proxy", resolved.ALLProxy},
		{"NO_PROXY", "no_proxy", resolved.NoProxy},
	} {
		if p.val != "" {
			env = append(env, p.up+"="+p.val, p.low+"="+p.val)
		}
	}
	sort.Strings(env)
	return env, secrets, nil
}

func collectProxyEnv(hostEnv []string) map[string]string {
	var m map[string]string
	for _, entry := range hostEnv {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		switch k {
		case "HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy",
			"ALL_PROXY", "all_proxy", "NO_PROXY", "no_proxy":
			if m == nil {
				m = make(map[string]string, 8)
			}
			m[k] = v
		}
	}
	return m
}

func extractProxySecrets(cfg ProxyConfig) []string {
	var (
		out  []string
		seen map[string]struct{}
	)
	add := func(s string) {
		if s == "" {
			return
		}
		if seen == nil {
			seen = make(map[string]struct{}, 6)
		}
		if _, dup := seen[s]; !dup {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, raw := range [3]string{cfg.HTTPProxy, cfg.HTTPSProxy, cfg.ALLProxy} {
		if raw == "" {
			continue
		}
		if rawUser, rawPass, ok := rawURLUserinfo(raw); ok {
			add(rawUser)
			add(rawPass)
		}
		if u, err := url.Parse(raw); err == nil && u.User != nil {
			add(u.User.String())
			if p, ok := u.User.Password(); ok {
				add(p)
			}
		}
	}
	return out
}

func rawURLUserinfo(raw string) (userinfo, password string, ok bool) {
	_, rest, found := strings.Cut(raw, "://")
	if !found {
		return "", "", false
	}
	authority := rest
	if idx := strings.IndexAny(rest, "/?#"); idx >= 0 {
		authority = rest[:idx]
	}
	at := strings.LastIndexByte(authority, '@')
	if at <= 0 {
		return "", "", false
	}
	userinfo = authority[:at]
	if _, p, hasPass := strings.Cut(userinfo, ":"); hasPass {
		password = p
	}
	return userinfo, password, true
}
