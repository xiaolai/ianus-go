package activity_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/pkg/activity"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestRedactTextPatternsAndIdempotency(t *testing.T) {
	cases := []struct {
		name  string
		input string
		leak  string
	}{
		{"bearer", "Authorization: Bearer super-secret-jwt-value", "super-secret-jwt-value"},
		{"basic", "Authorization: Basic dXNlcjpwYXNz", "dXNlcjpwYXNz"},
		{"openai_sk", "key=sk-proj1234567890abcdefXYZ", "sk-proj1234567890abcdefXYZ"},
		{"google_ya29", "tok ya29.a0AfH6SMBxSecretValue", "a0AfH6SMBxSecretValue"},
		{"google_refresh", "1//0gAbCdEfGhIjKlMnOp", "0gAbCdEfGhIjKlMnOp"},
		{"github_pat", "ghp_12345678901234567890abcd", "12345678901234567890abcd"},
		{"gcp_key", "AIzaSyD1234567890123456789012345", "AIzaSyD1234567890123456789012345"},
		{"aws_key", "AKIAIOSFODNN7EXAMPLE", "AKIAIOSFODNN7EXAMPLE"},
		{"lgm_token", "got lgm_secret123456", "lgm_secret123456"},
		{"json_escaped_query", `{"url":"https://x.test/?a=1\u0026access_token=myRealTok999\u0026b=2"}`, "myRealTok999"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := activity.RedactText(tc.input)
			if strings.Contains(got, tc.leak) {
				t.Fatalf("secret leaked in %q", got)
			}
			if !strings.Contains(got, activity.RedactedPlaceholder) {
				t.Fatalf("expected placeholder in %q", got)
			}
			// Idempotency check.
			if twice := activity.RedactText(got); twice != got {
				t.Fatalf("not idempotent:\n once: %q\ntwice: %q", got, twice)
			}
		})
	}
}

func TestRedactTextStripsControlChars(t *testing.T) {
	got := activity.RedactText("ok\r\nX-Injected: 1\x00\x7f")
	if strings.ContainsAny(got, "\r\n\x00\x7f") {
		t.Fatalf("control chars remained in %q", got)
	}
}

func TestSafeDiagnosticTruncationBoundary(t *testing.T) {
	// Place a secret straddling the 40-rune truncation limit.
	prefix := strings.Repeat("a", 35)
	secret := "sk-" + "projSecretValue1234567890"
	got := activity.SafeDiagnostic(prefix+secret+" tail", 40)
	if strings.Contains(got, "sk-proj") || strings.Contains(got, "Secret") {
		t.Fatalf("truncation boundary leaked secret prefix: %q", got)
	}
	if !strings.Contains(got, "[RED") {
		t.Fatalf("expected redaction marker at truncation boundary: %q", got)
	}
}

func TestRedactorDynamicSecretsAndEnvelope(t *testing.T) {
	// Custom DeepSeek / BackendEnv token that does NOT match any static regex.
	customTok := "ds_custom_9f8e7d6c5b4a3210_opaque"
	r := activity.NewRedactor()
	r.RegisterSecret("") // ignored
	r.RegisterSecret(customTok)
	r.RegisterSecret(customTok) // idempotent duplicate

	if got := r.RedactText("x-custom-hdr=" + customTok + " ok"); strings.Contains(got, customTok) || !strings.Contains(got, activity.RedactedPlaceholder) {
		t.Fatalf("RedactText failed to scrub custom token: %q", got)
	}

	rawBytes := r.RedactBytes([]byte(`{"hdr":"` + customTok + `"}`))
	if strings.Contains(string(rawBytes), customTok) {
		t.Fatalf("RedactBytes leaked token: %s", rawBytes)
	}
	if r.RedactBytes(nil) != nil {
		t.Fatal("RedactBytes(nil) should return nil")
	}

	// Overlapping secrets registered short-first must still scrub longest first.
	r.RegisterSecret("tok-prefix")
	r.RegisterSecret("tok-prefix-extended-tail")
	gotOverlap := r.RedactText("val=tok-prefix-extended-tail!")
	if gotOverlap != "val=[REDACTED]!" {
		t.Fatalf("longest-first overlap failed: got %q", gotOverlap)
	}

	// Secrets resembling part of RedactedPlaceholder remain idempotent.
	r.RegisterSecret("REDACTED")
	onceSub := r.RedactText("word REDACTED here")
	if onceSub != "word [REDACTED] here" {
		t.Fatalf("expected clean redaction of REDACTED: %q", onceSub)
	}
	if twiceSub := r.RedactText(onceSub); twiceSub != onceSub {
		t.Fatalf("substring of placeholder broke idempotency: %q vs %q", onceSub, twiceSub)
	}

	// RedactEnvelope scrubs Raw, Payload, Kind, and metadata and sets Redacted=true.
	env := activity.Envelope{
		Seq:       7,
		TS:        time.Unix(1700000000, 0).UTC(),
		ServerID:  "srv-" + customTok,
		SessionID: "sess-1",
		TurnID:    "turn-1",
		AccountID: "acc-1",
		Provider:  "claude",
		Dialect:   "claudestream-v1",
		Level:     activity.LevelL2,
		Kind:      activity.Kind("custom." + customTok),
		Redacted:  false,
		Payload:   json.RawMessage(`{"msg":"hello ` + customTok + `"}`),
		Raw:       json.RawMessage(`{"env":{"ANTHROPIC_AUTH_TOKEN":"` + customTok + `"}}`),
	}
	redacted := r.RedactEnvelope(env)
	if !redacted.Redacted {
		t.Fatal("expected Redacted=true")
	}
	for _, field := range []string{
		redacted.ServerID,
		string(redacted.Kind),
		string(redacted.Payload),
		string(redacted.Raw),
	} {
		if strings.Contains(field, customTok) {
			t.Fatalf("RedactEnvelope leaked secret in %q", field)
		}
		if !strings.Contains(field, activity.RedactedPlaceholder) {
			t.Fatalf("expected placeholder in %q", field)
		}
	}
	// Idempotency on Envelope.
	twiceEnv := r.RedactEnvelope(redacted)
	if string(twiceEnv.Raw) != string(redacted.Raw) || twiceEnv.Kind != redacted.Kind {
		t.Fatalf("RedactEnvelope not idempotent")
	}
}

func TestRedactorJSONEscapedAndConcurrent(t *testing.T) {
	secret := "custom&tok=123456"
	r := activity.NewRedactor(secret)

	// JSON-escaped ampersand form produced by encoding/json.
	escapedRaw := json.RawMessage(`{"url":"https://api.test/?k=custom\u0026tok=123456"}`)
	out := string(r.RedactJSON(escapedRaw))
	if strings.Contains(out, "123456") || !strings.Contains(out, activity.RedactedPlaceholder) {
		t.Fatalf("RedactJSON missed JSON-escaped secret: %s", out)
	}

	// SafeDiagnostic truncation boundary with dynamic token.
	diag := r.SafeDiagnostic(strings.Repeat("x", 20)+secret+"-end", 24)
	if strings.Contains(diag, "custom&tok") || strings.Contains(diag, "123456") {
		t.Fatalf("Redactor.SafeDiagnostic leaked token across boundary: %q", diag)
	}

	// Concurrent RegisterSecret + RedactText + RedactEnvelope under -race.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tok := fmt.Sprintf("dyn_conc_%d_99887766", id)
			for j := range 50 {
				if j%10 == 0 {
					r.RegisterSecret(tok)
				}
				_ = r.RedactText("hdr=" + tok)
				_ = r.RedactEnvelope(activity.Envelope{
					Kind: activity.KindMessageDelta,
					Raw:  json.RawMessage(`{"t":"` + tok + `"}`),
				})
			}
		}(i)
	}
	wg.Wait()
}

func FuzzRedactText(f *testing.F) {
	f.Add("Bearer abcdefghijklmnop")
	f.Add(`{"access_token":"xyz\u0026next=1"}`)
	f.Add("sk-1234567890abcdef\r\nline2")
	f.Add("")

	f.Fuzz(func(t *testing.T, s string) {
		once := activity.RedactText(s)
		if strings.ContainsAny(once, "\r\n\x00\x7f") {
			t.Fatalf("control char survived redaction: %q", once)
		}
		twice := activity.RedactText(once)
		if twice != once {
			t.Fatalf("RedactText not idempotent:\n once=%q\ntwice=%q", once, twice)
		}
	})
}

func TestRedactJSONStructuralAndTextFallback(t *testing.T) {
	r := activity.NewRedactor("dyn-secret-xyz")

	// Exact reproduction of Audit Finding #1: closing quote around JSON key.
	in := json.RawMessage(`{"access_token":"opaqueCredential123"}`)
	got := r.RedactJSON(in)
	if !json.Valid(got) {
		t.Fatalf("RedactJSON produced invalid JSON: %s", got)
	}
	if strings.Contains(string(got), "opaqueCredential123") {
		t.Fatalf("access_token leaked in %s", got)
	}
	if !strings.Contains(string(got), `"access_token":"[REDACTED]"`) {
		t.Fatalf("expected redacted access_token field, got %s", got)
	}

	// Nested objects, arrays, non-string values under sensitive keys, and non-secret siblings.
	nested := json.RawMessage(`{
		"keep": "hello world",
		"token_count": 42,
		"nested": {
			"X-API-Key": "secret-header-key",
			"items": [
				{"password": "pw1", "label": "ok"},
				{"lgm_custom": "lgmval", "token": {"raw": "nested-tok", "nums": [1, 2]}}
			],
			"refresh_token": 98765,
			"session_id": null
		}
	}`)
	gotNested := r.RedactJSON(nested)
	if !json.Valid(gotNested) {
		t.Fatalf("nested RedactJSON produced invalid JSON: %s", gotNested)
	}
	for _, leak := range []string{"secret-header-key", "pw1", "lgmval", "nested-tok", "98765"} {
		if strings.Contains(string(gotNested), leak) {
			t.Fatalf("nested RedactJSON leaked %q in %s", leak, gotNested)
		}
	}
	var parsed map[string]any
	if err := json.Unmarshal(gotNested, &parsed); err != nil {
		t.Fatalf("unmarshal nested output: %v", err)
	}
	if parsed["keep"] != "hello world" {
		t.Fatalf("non-secret string altered: %v", parsed["keep"])
	}
	if num, ok := parsed["token_count"].(float64); !ok || num != 42 {
		t.Fatalf("non-secret token_count altered: %v", parsed["token_count"])
	}
	if twice := r.RedactJSON(gotNested); string(twice) != string(gotNested) {
		t.Fatalf("RedactJSON not idempotent:\n once=%s\ntwice=%s", gotNested, twice)
	}

	// Text regex fallback on quoted JSON key-value in RedactText and malformed JSON.
	for _, txt := range []string{
		`{"access_token":"opaqueCredential123"}`,
		`{"ok":true} {"access_token":"opaqueCredential123"}`,
		`truncated {"api_key":"opaqueKey456`,
	} {
		out := r.RedactText(txt)
		if strings.Contains(out, "opaqueCredential123") || strings.Contains(out, "opaqueKey456") {
			t.Fatalf("RedactText fallback leaked secret in %q -> %q", txt, out)
		}
		if !strings.Contains(out, activity.RedactedPlaceholder) {
			t.Fatalf("expected placeholder in %q", out)
		}
		if r.RedactText(out) != out {
			t.Fatalf("RedactText fallback not idempotent for %q", out)
		}
	}
}

func TestSafeDiagnosticLongRegisteredLiteralBeforeTruncation(t *testing.T) {
	// Audit Finding #2: registered secret longer than scanAheadRunes (256)
	// straddling maxRunes must be redacted before truncation.
	longSecret := "opaque_long_prefix_" + strings.Repeat("Z", 320) + "_tail"
	r := activity.NewRedactor(longSecret)

	input := strings.Repeat("a", 30) + longSecret + " trailing"
	diag := r.SafeDiagnostic(input, 40)
	if strings.Contains(diag, "opaque_long") || strings.Contains(diag, "ZZZZ") {
		t.Fatalf("SafeDiagnostic leaked long registered secret prefix: %q", diag)
	}
	if !strings.Contains(diag, "[RED") {
		t.Fatalf("expected redaction marker in %q", diag)
	}

	// Verify scan-ahead still covers long regex-matched secrets too.
	longSK := "sk-" + strings.Repeat("A", 320)
	diagSK := r.SafeDiagnostic(strings.Repeat("b", 30)+longSK+" end", 40)
	if strings.Contains(diagSK, "sk-AAA") || strings.Contains(diagSK, "AAAA") {
		t.Fatalf("SafeDiagnostic leaked long regex secret prefix: %q", diagSK)
	}
}

func TestPlaintextSecretStartingWithBracketOrBraceRedacted(t *testing.T) {
	for _, input := range []string{
		"password=]opaqueCredential123",
		"password=}opaqueCredential456",
		"secret=]mixed}tail",
	} {
		got := activity.RedactText(input)
		if strings.Contains(got, "opaqueCredential") || strings.Contains(got, "mixed}tail") {
			t.Fatalf("RedactText(%q) leaked secret: %q", input, got)
		}
		if !strings.Contains(got, activity.RedactedPlaceholder) {
			t.Fatalf("RedactText(%q) missing placeholder: %q", input, got)
		}
	}
}

func TestRedactAuthHeaderBeforeJSONDelimsAndCookieAndXAPIKey(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
		leaks []string
	}{
		{
			name:  "json_delim_with_bearer",
			input: `{"url":"/?a=1\u0026b=2","Authorization":"Bearer opaque-demo"}`,
			leaks: []string{"opaque-demo"},
		},
		{
			name:  "cookie_header_multiple_pairs",
			input: "Cookie: theme=dark; sid=opaque-demo",
			want:  "Cookie: [REDACTED]",
			leaks: []string{"theme=dark", "opaque-demo"},
		},
		{
			name:  "set_cookie_header",
			input: "Set-Cookie: sid=opaque-demo; Path=/; HttpOnly",
			want:  "Set-Cookie: [REDACTED]",
			leaks: []string{"opaque-demo", "HttpOnly"},
		},
		{
			name:  "cookie_with_comma_and_semicolon",
			input: "Cookie: prefs=a,b; sid=opaque-demo",
			want:  "Cookie: [REDACTED]",
			leaks: []string{"prefs=a,b", "opaque-demo"},
		},
		{
			name:  "cookie_placeholder_plus_tail",
			input: "Cookie: [REDACTED]; sid=opaque-demo",
			want:  "Cookie: [REDACTED]",
			leaks: []string{"opaque-demo"},
		},
		{
			name:  "cookie_in_json_text",
			input: `{"Cookie":"theme=dark; sid=opaque-demo","ok":true}`,
			want:  `{"Cookie":"[REDACTED]","ok":true}`,
			leaks: []string{"theme=dark", "opaque-demo"},
		},
		{
			name:  "cookie_crlf_line",
			input: "Cookie: theme=dark; sid=opaque-demo\r\nX-Other: 1",
			leaks: []string{"theme=dark", "opaque-demo"},
		},
		{
			name:  "x_api_key_hyphenated",
			input: "X-API-Key: opaque-demo",
			want:  "X-API-Key: [REDACTED]",
			leaks: []string{"opaque-demo"},
		},
		{
			name:  "x_api_key_underscored",
			input: "x_api_key=opaque-demo",
			want:  "x_api_key=[REDACTED]",
			leaks: []string{"opaque-demo"},
		},
		{
			name:  "x_api_key_in_json_delim_url",
			input: `{"url":"/?a=1\u0026x-api-key=opaque-demo\u0026b=2"}`,
			leaks: []string{"opaque-demo"},
		},
		{
			name:  "api_key_hyphenated",
			input: "api-key: opaque-demo",
			want:  "api-key: [REDACTED]",
			leaks: []string{"opaque-demo"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := activity.RedactText(tc.input)
			for _, leak := range tc.leaks {
				if strings.Contains(got, leak) {
					t.Fatalf("RedactText(%q) leaked %q in %q", tc.input, leak, got)
				}
			}
			if !strings.Contains(got, activity.RedactedPlaceholder) {
				t.Fatalf("RedactText(%q) missing placeholder: %q", tc.input, got)
			}
			if tc.want != "" && got != tc.want {
				t.Fatalf("RedactText(%q) = %q, want %q", tc.input, got, tc.want)
			}
			if twice := activity.RedactText(got); twice != got {
				t.Fatalf("RedactText not idempotent:\n once: %q\ntwice: %q", got, twice)
			}
		})
	}
}

func TestRedactJWTAndSessionToken(t *testing.T) {
	const (
		dummyJWT   = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJ1c2VyLTEyMyIsInJvbGUiOiJkZW1vIn0.dummysignaturevalue123"
		dummyToken = "opaque-session-tok-987654" //nolint:gosec // G101: synthetic test canary
	)
	r := activity.NewRedactor()

	textCases := []struct {
		name  string
		input string
		leak  string
	}{
		{"jwt_standalone", "got " + dummyJWT + " end", dummyJWT},
		{"jwt_in_session_id_json", `{"session_id":"` + dummyJWT + `","ok":true}`, dummyJWT},
		{"session_token_eq", "session_token=" + dummyToken, dummyToken},
		{"session_token_json_text", `{"session_token":"` + dummyToken + `","ok":true}`, dummyToken},
	}
	for _, tc := range textCases {
		t.Run("text_"+tc.name, func(t *testing.T) {
			got := activity.RedactText(tc.input)
			if strings.Contains(got, tc.leak) {
				t.Fatalf("RedactText(%q) leaked %q in %q", tc.input, tc.leak, got)
			}
			if !strings.Contains(got, activity.RedactedPlaceholder) {
				t.Fatalf("RedactText(%q) missing placeholder in %q", tc.input, got)
			}
			if twice := activity.RedactText(got); twice != got {
				t.Fatalf("RedactText not idempotent:\n once: %q\ntwice: %q", got, twice)
			}
		})
	}

	jsonCases := []struct {
		name  string
		input string
		leak  string
		want  string
	}{
		{"jwt_in_session_id", `{"session_id":"` + dummyJWT + `","ok":true}`, dummyJWT, `"session_id":"[REDACTED]"`},
		{"session_token_key", `{"session_token":"` + dummyToken + `","ok":true}`, dummyToken, `"session_token":"[REDACTED]"`},
		{"session_token_hyphenated", `{"session-token":"` + dummyToken + `","ok":true}`, dummyToken, `"session-token":"[REDACTED]"`},
	}
	for _, tc := range jsonCases {
		t.Run("json_"+tc.name, func(t *testing.T) {
			got := r.RedactJSON(json.RawMessage(tc.input))
			if !json.Valid(got) {
				t.Fatalf("RedactJSON produced invalid JSON: %s", got)
			}
			if strings.Contains(string(got), tc.leak) {
				t.Fatalf("RedactJSON(%s) leaked %q in %s", tc.input, tc.leak, got)
			}
			if !strings.Contains(string(got), tc.want) {
				t.Fatalf("RedactJSON(%s) = %s, want substring %s", tc.input, got, tc.want)
			}
			if twice := r.RedactJSON(got); string(twice) != string(got) {
				t.Fatalf("RedactJSON not idempotent:\n once=%s\ntwice=%s", got, twice)
			}
		})
	}

	// Standalone harmless identifiers must remain untouched (no false positives from JWT regex).
	for _, safe := range []string{
		"abc-123-harmless",
		"550e8400-e29b-41d4-a716-446655440000",
	} {
		if got := activity.RedactText(safe); got != safe {
			t.Fatalf("unexpected redaction of harmless value: got %q, want %q", got, safe)
		}
	}
}
