package dialect_test

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/xiaolai/ianus-go/pkg/dialect"
)

func TestBoundedUTF8_ChunkInvariance(t *testing.T) {
	prefix := strings.Repeat("x", dialect.MaxSummaryBytes-2)
	full := prefix + "不OK"
	if len(full) != dialect.MaxSummaryBytes+3 {
		t.Fatalf("fixture len = %d, want %d", len(full), dialect.MaxSummaryBytes+3)
	}

	var runeChunks []string
	for _, r := range full {
		runeChunks = append(runeChunks, string(r))
	}

	cases := []struct {
		name   string
		chunks []string
	}{
		{"one_chunk", []string{full}},
		{"two_chunks_split_after_rune", []string{prefix + "不", "OK"}},
		{"two_chunks_split_before_rune", []string{prefix, "不OK"}},
		{"three_chunks", []string{prefix, "不", "OK"}},
		{"rune_by_rune", runeChunks},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := dialect.NewBoundedUTF8(dialect.MaxSummaryBytes)
			for _, ch := range tc.chunks {
				b.WriteString(ch)
			}
			// Subsequent writes after truncation must be ignored forever even if shorter.
			b.WriteString("a")
			b.WriteString("OK")
			got := b.String()
			if len(got) != len(prefix) || got != prefix {
				t.Fatalf("got len=%d want=%d match=%v", len(got), len(prefix), got == prefix)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("got invalid UTF-8")
			}
			if !b.Truncated() {
				t.Fatalf("Truncated() = false, want true")
			}
		})
	}
}

func TestBoundedUTF8_ExactBoundaryAndReset(t *testing.T) {
	exact := strings.Repeat("a", dialect.MaxSummaryBytes)
	b := dialect.NewBoundedUTF8(dialect.MaxSummaryBytes)
	b.WriteString(exact)
	b.WriteString("")
	if b.Truncated() || b.String() != exact {
		t.Fatalf("exact boundary: truncated=%v len=%d", b.Truncated(), len(b.String()))
	}
	b.WriteString("z")
	if !b.Truncated() || b.String() != exact {
		t.Fatalf("overflow by 1 byte: truncated=%v len=%d", b.Truncated(), len(b.String()))
	}
	b.Reset()
	if b.Truncated() || b.String() != "" {
		t.Fatalf("after Reset: truncated=%v len=%d", b.Truncated(), len(b.String()))
	}
	b.WriteString("ok")
	if b.Truncated() || b.String() != "ok" {
		t.Fatalf("after Reset write: truncated=%v got=%q", b.Truncated(), b.String())
	}

	zero := dialect.NewBoundedUTF8(0)
	zero.WriteString("ignored")
	if zero.String() != "" || zero.Truncated() {
		t.Fatalf("maxBytes=0: got=%q truncated=%v", zero.String(), zero.Truncated())
	}
}

func TestTruncateUTF8Prefix(t *testing.T) {
	if got := dialect.TruncateUTF8Prefix("abc", 0); got != "" {
		t.Fatalf("max=0: %q", got)
	}
	if got := dialect.TruncateUTF8Prefix("abc", -3); got != "" {
		t.Fatalf("max=-3: %q", got)
	}
	if got := dialect.TruncateUTF8Prefix("abc", 10); got != "abc" {
		t.Fatalf("max=10: %q", got)
	}
	// 2-byte rune é (2 bytes), 3-byte rune 不 (3 bytes), 4-byte rune 😀 (4 bytes).
	s := "aé不😀"
	for max := 0; max <= len(s)+1; max++ {
		got := dialect.TruncateUTF8Prefix(s, max)
		if !utf8.ValidString(got) || !strings.HasPrefix(s, got) || len(got) > max {
			t.Fatalf("max=%d got=%q len=%d valid=%v", max, got, len(got), utf8.ValidString(got))
		}
	}
}
