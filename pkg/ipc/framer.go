package ipc

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

const readBufSize = 32 << 10

// Framer reads bounded, depth-checked NDJSON frames from an io.Reader.
type Framer struct {
	r             *bufio.Reader
	maxFrameBytes int
	maxDepth      int
}

// NewFramer constructs a Framer with defaults for non-positive limits.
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

// ReadFrame reads the next non-empty NDJSON frame within maxFrameBytes and maxDepth.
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

func marshalJSONNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func writeNDJSONFrame(w io.Writer, v any) error {
	raw, err := marshalJSONNoEscape(v)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	_, err = w.Write(raw)
	return err
}
