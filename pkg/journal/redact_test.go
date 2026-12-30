package journal

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/activity"
)

func TestJournalRedactParityWithActivity(t *testing.T) {
	keys := []string{
		"access_token",
		"refresh_token",
		"id_token",
		"api_key",
		"apikey",
		"authorization",
		"password",
		"secret",
		"token",
		"cookie",
		"session_id",
		"SESSION-ID",
		"auth_token",
		"anthropic_auth_token",
		"x_api_key",
		"X-API-Key",
		"client_secret",
		"private_key",
		"bearer_token",
		"lgm_custom",
		"LGM-Token",
		"display_name",
		"token_count",
	}

	for _, k := range keys {
		raw := json.RawMessage(`{"` + k + `":"opaque-demo-val"}`)
		jOut := string(redactJSON(raw, nil))
		aOut := string(activity.NewRedactor().RedactJSON(raw))
		if jOut != aOut {
			t.Fatalf("key %q redaction diverged:\n journal:  %s\n activity: %s", k, jOut, aOut)
		}
		wantRedacted := activity.IsSensitiveJSONKey(k)
		if wantRedacted && strings.Contains(jOut, "opaque-demo-val") {
			t.Fatalf("key %q should be redacted by journal: %s", k, jOut)
		}
		if !wantRedacted && !strings.Contains(jOut, "opaque-demo-val") {
			t.Fatalf("non-sensitive key %q unexpectedly redacted: %s", k, jOut)
		}
	}

	// Custom redactor turning a key name into a sensitive key still triggers scrubbing.
	rec := redactActivity(ActivityRecord{
		Payload: json.RawMessage(`{"alias_key":"opaque-demo-val","keep":"ok"}`),
		Raw:     json.RawMessage(`{"session_id":"sess-secret","lgm_ephemeral":"lgm-secret"}`),
	}, func(s string) string {
		if s == "alias_key" {
			return "session_id"
		}
		return s
	})
	if strings.Contains(string(rec.Payload), "opaque-demo-val") || !strings.Contains(string(rec.Payload), `"keep":"ok"`) {
		t.Fatalf("unexpected payload redaction: %s", rec.Payload)
	}
	if strings.Contains(string(rec.Raw), "sess-secret") || strings.Contains(string(rec.Raw), "lgm-secret") {
		t.Fatalf("unexpected raw redaction: %s", rec.Raw)
	}
}
