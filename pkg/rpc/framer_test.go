package rpc_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"go.uber.org/goleak"

	"github.com/xiaolai/ianus-go/pkg/rpc"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestFramerMultiMBAndCRLF(t *testing.T) {
	largeVal := strings.Repeat("a", 128<<10) // > 64 KiB bufio.Scanner default cap
	line1 := `{"jsonrpc":"2.0","id":1,"result":{"data":"` + largeVal + `"}}` + "\r\n"
	line2 := `{"jsonrpc":"2.0","method":"session/update"}` + "\n"
	input := "\r\n" + line1 + "   \n" + line2

	fr := rpc.NewFramer(strings.NewReader(input), rpc.DefaultMaxFrameBytes, rpc.DefaultMaxJSONDepth)

	got1, err := fr.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame 1: %v", err)
	}
	if !json.Valid(got1) || len(got1) < 128<<10 {
		t.Fatalf("frame 1 invalid or truncated: len=%d", len(got1))
	}

	got2, err := fr.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame 2: %v", err)
	}
	if string(got2) != `{"jsonrpc":"2.0","method":"session/update"}` {
		t.Fatalf("frame 2 = %q", string(got2))
	}

	if _, err := fr.ReadFrame(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestFramerExactLimitWithCRLF(t *testing.T) {
	exact := `{"k":"` + strings.Repeat("x", 100-8) + `"}`
	if len(exact) != 100 {
		t.Fatalf("setup len=%d want 100", len(exact))
	}
	fr := rpc.NewFramer(strings.NewReader(exact+"\r\n"), 100, 16)
	got, err := fr.ReadFrame()
	if err != nil {
		t.Fatalf("exact CRLF frame rejected: %v", err)
	}
	if string(got) != exact {
		t.Fatalf("got %q, want %q", got, exact)
	}
}

func TestFramerOversizedRecoversForNextFrame(t *testing.T) {
	big := `{"blob":"` + strings.Repeat("z", 128<<10) + `"}` + "\n"
	small := `{"ok":true}` + "\n"
	fr := rpc.NewFramer(strings.NewReader(big+small), 1024, 16)

	if _, err := fr.ReadFrame(); !errors.Is(err, rpc.ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}
	got, err := fr.ReadFrame()
	if err != nil {
		t.Fatalf("expected recovery on next frame, got %v", err)
	}
	if string(got) != `{"ok":true}` {
		t.Fatalf("recovered frame = %q", string(got))
	}
}

func TestFramerDepthExceeded(t *testing.T) {
	deep := strings.Repeat("[", 65) + "0" + strings.Repeat("]", 65) + "\n"
	fr := rpc.NewFramer(strings.NewReader(deep), rpc.DefaultMaxFrameBytes, 64)
	if _, err := fr.ReadFrame(); !errors.Is(err, rpc.ErrDepthExceeded) {
		t.Fatalf("expected ErrDepthExceeded, got %v", err)
	}

	// Braces inside strings must not count toward nesting depth.
	inStr := `{"text":"` + strings.Repeat("{", 100) + `"}` + "\n"
	fr2 := rpc.NewFramer(strings.NewReader(inStr), rpc.DefaultMaxFrameBytes, 4)
	if _, err := fr2.ReadFrame(); err != nil {
		t.Fatalf("string braces tripped depth check: %v", err)
	}
}

func TestFramerInvalidUTF8AndJSON(t *testing.T) {
	badUTF8 := []byte{'{', '"', 'a', '"', ':', '"', 0xff, '"', '}', '\n'}
	fr := rpc.NewFramer(bytes.NewReader(badUTF8), 1024, 16)
	if _, err := fr.ReadFrame(); !errors.Is(err, rpc.ErrInvalidJSON) {
		t.Fatalf("bad utf8: expected ErrInvalidJSON, got %v", err)
	}

	badJSON := `{"truncated":`
	fr2 := rpc.NewFramer(strings.NewReader(badJSON), 1024, 16)
	if _, err := fr2.ReadFrame(); !errors.Is(err, rpc.ErrInvalidJSON) {
		t.Fatalf("bad json: expected ErrInvalidJSON, got %v", err)
	}
}

func FuzzFramer(f *testing.F) {
	f.Add([]byte("{\"ok\":true}\n"))
	f.Add([]byte("{\"a\":\"\\\\\\\"[{[[[\n"))
	f.Add([]byte(strings.Repeat("[", 70) + "\n"))
	f.Add([]byte{0xff, 0xfe, '\n'})
	f.Add([]byte(strings.Repeat("x", 4096) + "\n{\"after\":1}\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		const maxCap = 2048
		fr := rpc.NewFramer(bytes.NewReader(data), maxCap, 32)
		for i := 0; i < 64; i++ {
			frame, err := fr.ReadFrame()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				continue
			}
			if len(frame) > maxCap {
				t.Fatalf("frame length %d exceeded maxCap %d", len(frame), maxCap)
			}
			if !json.Valid(frame) {
				t.Fatalf("returned invalid JSON frame: %q", frame)
			}
		}
	})
}
