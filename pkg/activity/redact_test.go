package activity_test

import (
	"strings"
	"testing"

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
