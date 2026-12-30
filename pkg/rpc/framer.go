// Package rpc implements bounded full-duplex JSON-RPC 2.0 NDJSON framing.
package rpc

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

const (
	// DefaultMaxFrameBytes bounds a single NDJSON line (4 MiB).
	DefaultMaxFrameBytes = 4 << 20
	// DefaultMaxJSONDepth bounds JSON container nesting to avoid stack blowups.
	DefaultMaxJSONDepth = 64
	readBufSize         = 32 << 10
)

var (
	// ErrFrameTooLarge is returned when a line exceeds Framer.maxFrameBytes.
	// The remainder of the oversized line is drained so subsequent frames stay aligned.
	ErrFrameTooLarge = errors.New("rpc: frame exceeds maximum size")
	// ErrDepthExceeded is returned when JSON container nesting exceeds maxDepth.
	ErrDepthExceeded = errors.New("rpc: JSON nesting depth exceeded")
	// ErrInvalidJSON is returned when a frame is invalid UTF-8 or malformed JSON.
	ErrInvalidJSON = errors.New("rpc: invalid JSON frame")
)

// Framer reads bounded NDJSON frames from an io.Reader without bufio.Scanner's
// 64 KiB default cap.
type Framer struct {
	r             *bufio.Reader
	maxFrameBytes int
	maxDepth      int
}

// NewFramer creates a Framer using defaults for non-positive limits.
func NewFramer(r io.Reader, maxFrameBytes, maxDepth int) *Framer {
	if maxFrameBytes <= 0 {
		maxFrameBytes = DefaultMaxFrameBytes
	}
	if maxDepth <= 0 {
		maxDepth = DefaultMaxJSONDepth
	}
	return &Framer{
		r:             bufio.NewReaderSize(r, readBufSize),
		maxFrameBytes: maxFrameBytes,
		maxDepth:      maxDepth,
	}
}

// ReadFrame returns the next complete NDJSON frame (excluding trailing LF/CRLF).
// Blank lines are skipped. On ErrFrameTooLarge, the rest of the oversized line
// is consumed up to the next newline so callers can safely continue reading.
func (f *Framer) ReadFrame() ([]byte, error) {
	for {
		line, err := f.readLineBounded()
		if err != nil {
			return nil, err
		}
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		if !utf8.Valid(line) {
			return nil, ErrInvalidJSON
		}
		if err := checkJSONDepth(line, f.maxDepth); err != nil {
			return nil, err
		}
		if !json.Valid(line) {
			return nil, ErrInvalidJSON
		}
		return line, nil
	}
}

func (f *Framer) readLineBounded() ([]byte, error) {
	var out []byte
	for {
		chunk, err := f.r.ReadSlice('\n')
		if err == nil {
			// Exclude trailing '\n' from frame length accounting.
			payload := chunk[:len(chunk)-1]
			if len(payload) > 0 && payload[len(payload)-1] == '\r' && len(out)+len(payload) == f.maxFrameBytes+1 {
				payload = payload[:len(payload)-1]
			}
			if len(out)+len(payload) > f.maxFrameBytes {
				return nil, ErrFrameTooLarge
			}
			if len(out) == 0 {
				cp := make([]byte, len(payload))
				copy(cp, payload)
				return cp, nil
			}
			out = append(out, payload...)
			return out, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			if len(out)+len(chunk) > f.maxFrameBytes {
				// Drain remaining bytes of this line so the next ReadFrame stays synced.
				if derr := f.drainLine(); derr != nil && !errors.Is(derr, io.EOF) {
					return nil, derr
				}
				return nil, ErrFrameTooLarge
			}
			out = append(out, chunk...)
			continue
		}
		if errors.Is(err, io.EOF) {
			if len(chunk) == 0 && len(out) == 0 {
				return nil, io.EOF
			}
			if len(out)+len(chunk) > f.maxFrameBytes {
				return nil, ErrFrameTooLarge
			}
			out = append(out, chunk...)
			return out, nil
		}
		return nil, err
	}
}

func (f *Framer) drainLine() error {
	for {
		_, err := f.r.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return err
	}
}

// checkJSONDepth checks nesting depth iteratively while ignoring braces/brackets
// inside JSON string literals.
func checkJSONDepth(data []byte, maxDepth int) error {
	depth := 0
	inString := false
	escaped := false

	for _, b := range data {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch b {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
			if depth > maxDepth {
				return ErrDepthExceeded
			}
		case '}', ']':
			if depth > 0 {
				depth--
			}
		}
	}
	return nil
}
