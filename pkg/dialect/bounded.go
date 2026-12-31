package dialect

import "unicode/utf8"

const (
	// MaxSummaryBytes caps bounded turn summary previews on valid UTF-8 boundaries.
	MaxSummaryBytes = 64 * 1024
	// MaxOutputBytes caps bounded full turn output buffers on valid UTF-8 boundaries.
	MaxOutputBytes = 512 * 1024
)

// BoundedUTF8 accumulates a chunk-invariant UTF-8 prefix up to maxBytes.
// Once an append would exceed maxBytes, only the largest valid UTF-8 prefix
// that fits is retained, truncated latches true, and all subsequent writes are ignored.
type BoundedUTF8 struct {
	buf       []byte
	maxBytes  int
	truncated bool
}

// NewBoundedUTF8 constructs a BoundedUTF8 buffer capped at maxBytes bytes.
func NewBoundedUTF8(maxBytes int) BoundedUTF8 {
	return BoundedUTF8{maxBytes: maxBytes}
}

// WriteString appends s unless the buffer has already truncated or s would exceed maxBytes.
func (b *BoundedUTF8) WriteString(s string) {
	if s == "" || b.truncated || b.maxBytes <= 0 {
		return
	}
	rem := b.maxBytes - len(b.buf)
	if len(s) > rem {
		if rem > 0 {
			b.buf = append(b.buf, TruncateUTF8Prefix(s, rem)...)
		}
		b.truncated = true
		return
	}
	b.buf = append(b.buf, s...)
}

// String returns the accumulated valid UTF-8 prefix.
func (b *BoundedUTF8) String() string {
	return string(b.buf)
}

// Truncated reports whether any written bytes exceeded maxBytes.
func (b *BoundedUTF8) Truncated() bool {
	return b.truncated
}

// Reset clears the accumulated buffer and truncation latch while keeping maxBytes.
func (b *BoundedUTF8) Reset() {
	b.buf = b.buf[:0]
	b.truncated = false
}

// TruncateUTF8Prefix returns the longest prefix of s of at most maxBytes bytes
// that does not split a multi-byte UTF-8 rune.
func TruncateUTF8Prefix(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}
