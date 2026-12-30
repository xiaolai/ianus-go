package sync_test

import (
	"testing"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/sync"
)

func FuzzSyncPolicyAndScan(f *testing.F) {
	f.Add(string(account.ProviderCodex), "sessions/2026/chat.jsonl", `{"session_id":"sess-abc-123","text":"hi"}`)
	f.Add(string(account.ProviderAgy), "auth.json", `{"access_token":"ya29.secret"}`)
	f.Add(string(account.ProviderClaude), "plans/plan.md", "-----BEGIN "+"OPENSSH PRIVATE KEY-----\nabc")
	f.Add(string(account.ProviderGrok), "sessions/x.toml", "session_id = \"sess-1\"\nx-api-key = \"k\"")
	f.Add(string(account.ProviderGemini), "skills/a.md", "sk-proj-secret1234567890")
	f.Add("unknown", "../.env", "\x00\xff")

	red := activity.NewRedactor("registered-fuzz-literal-secret")
	f.Fuzz(func(t *testing.T, provRaw, relSlash, body string) {
		prov := account.Provider(provRaw)
		secret := sync.IsSecretPath(relSlash)
		allowed, reason := sync.ClassifyPath(prov, relSlash)
		if secret && allowed {
			t.Fatalf("secret path %q was allowlisted for %q", relSlash, prov)
		}
		if secret && reason != sync.ReasonSecretPath {
			t.Fatalf("secret path %q returned reason %q, want %q", relSlash, reason, sync.ReasonSecretPath)
		}
		ok, scanReason, _ := sync.ScanContent([]byte(body), red)
		if !ok && scanReason == "" {
			t.Fatalf("ScanContent rejected input with empty reason")
		}
	})
}
