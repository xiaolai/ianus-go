package ipc

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func FuzzIPCFramer(f *testing.F) {
	seeds := []struct {
		data     []byte
		maxFrame int
		maxDepth int
	}{
		{[]byte(`{"id":"1","method":"runtime.ping"}` + "\n"), 1024, 16},
		{[]byte("  \r\n\n{\"ok\":true,\"nested\":{\"a\":[1,2,3]}}\r\n"), 256, 8},
		{[]byte(`{"s":"{{{{{[[[[[\"\\"}` + "\n"), 128, 2},
		{[]byte(`{"deep":[[[[[[[[[[1]]]]]]]]]]}` + "\n"), 128, 4},
		{[]byte(`{"unterminated":`), 64, 4},
		{[]byte{0xff, 0xfe, '\n'}, 64, 4},
		{[]byte(strings.Repeat("a", readBufSize+64) + "\n{\"ok\":true}\n"), 1024, 8},
		{[]byte(`{"id":"no-nl"}`), 0, 0},
		{[]byte(strings.Repeat("{", 80) + strings.Repeat("}", 80) + "\n"), -1, -1},
	}
	for _, s := range seeds {
		f.Add(s.data, s.maxFrame, s.maxDepth)
	}
	f.Fuzz(func(t *testing.T, data []byte, maxFrame, maxDepth int) {
		// Clamp positive bounds to avoid multi-gigabyte allocations while still
		// exercising <=0 defaults, tiny limits, and >readBufSize limits.
		if maxFrame > readBufSize*4 {
			maxFrame = readBufSize * 4
		}
		if maxFrame < -10 {
			maxFrame = -10
		}
		if maxDepth > 256 {
			maxDepth = 256
		}
		if maxDepth < -10 {
			maxDepth = -10
		}

		effFrame := maxFrame
		if effFrame <= 0 {
			effFrame = DefaultMaxFrameBytes
		}
		effDepth := maxDepth
		if effDepth <= 0 {
			effDepth = DefaultMaxJSONDepth
		}

		fr := NewFramer(bytes.NewReader(data), maxFrame, maxDepth)
		for range 64 {
			frame, err := fr.ReadFrame()
			if err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, ErrFrameTooLarge) || errors.Is(err, ErrDepthExceeded) || errors.Is(err, ErrInvalidJSON) {
					return
				}
				t.Fatalf("unexpected framer error: %v", err)
			}
			if len(frame) > effFrame {
				t.Fatalf("frame len %d exceeds max %d", len(frame), effFrame)
			}
			if len(bytes.TrimSpace(frame)) == 0 {
				t.Fatalf("ReadFrame returned blank frame")
			}
			if !utf8.Valid(frame) {
				t.Fatalf("ReadFrame returned invalid UTF-8 frame")
			}
			if !json.Valid(frame) {
				t.Fatalf("ReadFrame returned invalid JSON frame: %q", frame)
			}
			if err := checkJSONDepth(frame, effDepth); err != nil {
				t.Fatalf("ReadFrame exceeded maxDepth %d: %v", effDepth, err)
			}
		}
	})
}

func TestFramerBoundariesAndHelpers(t *testing.T) {
	// Defaults on non-positive limits.
	fr := NewFramer(strings.NewReader("\r\n   \n{\"ok\":true}\r\n"), 0, 0)
	got, err := fr.ReadFrame()
	if err != nil || string(got) != `{"ok":true}` {
		t.Fatalf("default ReadFrame = (%q, %v)", got, err)
	}
	if _, err := fr.ReadFrame(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}

	// Exact maxFrameBytes with CRLF accepted; +1 rejected.
	exact := `{"a":1}`
	frExact := NewFramer(strings.NewReader(exact+"\r\n"), len(exact), 4)
	if got, err := frExact.ReadFrame(); err != nil || string(got) != exact {
		t.Fatalf("exact CRLF ReadFrame = (%q, %v)", got, err)
	}

	// Multi-chunk frame > readBufSize accepted when within limit.
	bigVal := strings.Repeat("x", readBufSize+512)
	bigFrame := `{"v":"` + bigVal + `"}`
	frBig := NewFramer(strings.NewReader(bigFrame+"\n"), len(bigFrame)+10, 4)
	if got, err := frBig.ReadFrame(); err != nil || string(got) != bigFrame {
		t.Fatalf("multi-chunk ReadFrame err=%v len=%d want=%d", err, len(got), len(bigFrame))
	}

	// Oversized multi-chunk frame drained cleanly so next frame succeeds.
	oversized := `{"v":"` + strings.Repeat("y", readBufSize*2+100) + `"}`
	stream := oversized + "\n{\"after\":true}\n"
	frDrain := NewFramer(strings.NewReader(stream), readBufSize, 4)
	if _, err := frDrain.ReadFrame(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}
	if got, err := frDrain.ReadFrame(); err != nil || string(got) != `{"after":true}` {
		t.Fatalf("post-drain ReadFrame = (%q, %v)", got, err)
	}

	// EOF without trailing newline: valid and oversized.
	frNoNL := NewFramer(strings.NewReader(`{"eof":1}`), 64, 4)
	if got, err := frNoNL.ReadFrame(); err != nil || string(got) != `{"eof":1}` {
		t.Fatalf("EOF without newline = (%q, %v)", got, err)
	}
	frNoNLBig := NewFramer(strings.NewReader(`{"eof":"0123456789"}`), 8, 4)
	if _, err := frNoNLBig.ReadFrame(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("oversized EOF without newline err = %v, want ErrFrameTooLarge", err)
	}

	// Invalid UTF-8, invalid JSON, and depth exceeded (with escaped braces in string).
	frUTF8 := NewFramer(bytes.NewReader([]byte{'"', 0xff, '"', '\n'}), 64, 4)
	if _, err := frUTF8.ReadFrame(); !errors.Is(err, ErrInvalidJSON) {
		t.Fatalf("invalid UTF-8 err = %v, want ErrInvalidJSON", err)
	}
	frBadJSON := NewFramer(strings.NewReader("{bad}\n"), 64, 4)
	if _, err := frBadJSON.ReadFrame(); !errors.Is(err, ErrInvalidJSON) {
		t.Fatalf("bad JSON err = %v, want ErrInvalidJSON", err)
	}
	frEscaped := NewFramer(strings.NewReader(`{"k":"\"{{{[[[}}}]\\"}`+"\n"), 64, 1)
	if _, err := frEscaped.ReadFrame(); err != nil {
		t.Fatalf("escaped string braces should not trip depth=1: %v", err)
	}
	frDeep := NewFramer(strings.NewReader(`{"a":{"b":1}}`+"\n"), 64, 1)
	if _, err := frDeep.ReadFrame(); !errors.Is(err, ErrDepthExceeded) {
		t.Fatalf("deep JSON err = %v, want ErrDepthExceeded", err)
	}

	// RPCError formatting.
	var nilErr *RPCError
	if nilErr.Error() != "" {
		t.Fatalf("nil RPCError = %q", nilErr.Error())
	}
	if got := (&RPCError{Message: "boom"}).Error(); got != "ipc: boom" {
		t.Fatalf("codeless RPCError = %q", got)
	}
	if got := (&RPCError{Code: "bad", Message: "boom"}).Error(); got != "ipc: bad: boom" {
		t.Fatalf("coded RPCError = %q", got)
	}

	// ClientOption wiring.
	var cfg clientConfig
	WithMaxFrameBytes(2048)(&cfg)
	WithMaxJSONDepth(12)(&cfg)
	WithDialTimeout(2 * time.Second)(&cfg)
	if cfg.maxFrameBytes != 2048 || cfg.maxJSONDepth != 12 || cfg.dialTimeout != 2*time.Second {
		t.Fatalf("unexpected clientConfig: %+v", cfg)
	}
	WithMaxFrameBytes(0)(&cfg)
	WithMaxJSONDepth(-1)(&cfg)
	WithDialTimeout(0)(&cfg)
	if cfg.maxFrameBytes != 2048 || cfg.maxJSONDepth != 12 || cfg.dialTimeout != 2*time.Second {
		t.Fatalf("non-positive options overwrote config: %+v", cfg)
	}
}
