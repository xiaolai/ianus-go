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
