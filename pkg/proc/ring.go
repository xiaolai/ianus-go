package proc

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"sync"

	"github.com/xiaolai/ianus-go/pkg/activity"
)

const (
	stderrReadBufSize = 16 << 10
	stderrMinLineCap  = 4 << 10
)

// RingBuffer is a thread-safe fixed-capacity circular byte buffer.
// Writes exceeding capacity overwrite the oldest bytes without growing memory.
type RingBuffer struct {
	mu   sync.Mutex
	buf  []byte
	head int
	size int
}

// NewRingBuffer constructs a RingBuffer with capacity capBytes.
// Non-positive capacities default to DefaultStderrRingBytes (256 KiB).
func NewRingBuffer(capBytes int) *RingBuffer {
	if capBytes <= 0 {
		capBytes = DefaultStderrRingBytes
	}
	return &RingBuffer{buf: make([]byte, capBytes)}
}

// Write appends p to the ring buffer, retaining only the trailing Cap() bytes.
func (r *RingBuffer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	c := len(r.buf)
	data := p
	if len(data) >= c {
		copy(r.buf, data[len(data)-c:])
		r.head = 0
		r.size = c
		return len(p), nil
	}

	writePos := (r.head + r.size) % c
	first := min(len(data), c-writePos)
	copy(r.buf[writePos:], data[:first])
	if first < len(data) {
		copy(r.buf, data[first:])
	}
	overflow := r.size + len(data) - c
	if overflow > 0 {
		r.head = (r.head + overflow) % c
		r.size = c
	} else {
		r.size += len(data)
	}
	return len(p), nil
}

// Bytes returns a chronological copy of the buffered bytes (oldest to newest).
func (r *RingBuffer) Bytes() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.size == 0 {
		return nil
	}
	out := make([]byte, r.size)
	c := len(r.buf)
	first := min(r.size, c-r.head)
	copy(out, r.buf[r.head:r.head+first])
	if first < r.size {
		copy(out[first:], r.buf[:r.size-first])
	}
	return out
}

// Len returns the number of valid bytes currently stored.
func (r *RingBuffer) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.size
}

// Cap returns the fixed capacity in bytes.
func (r *RingBuffer) Cap() int {
	return len(r.buf)
}

func scrubStderrLine(s string, redactor *activity.Redactor, redactFn RedactFunc) string {
	if redactFn != nil {
		s = redactFn(s)
	}
	if redactor != nil {
		return redactor.RedactText(s)
	}
	return activity.RedactText(s)
}

func drainStderr(
	src io.ReadCloser,
	ring *RingBuffer,
	serverID string,
	redactor *activity.Redactor,
	redactFn RedactFunc,
	onStderr func(serverID, redactedLine string),
) {
	defer func() { _ = src.Close() }()

	maxLine := ring.Cap()
	if maxLine < stderrMinLineCap {
		maxLine = stderrMinLineCap
	}
	br := bufio.NewReaderSize(src, stderrReadBufSize)
	var lineBuf bytes.Buffer

	emit := func(hasNewline bool) {
		raw := lineBuf.String()
		lineBuf.Reset()
		raw = strings.TrimSuffix(raw, "\r")
		redacted := scrubStderrLine(raw, redactor, redactFn)
		if redacted != "" || hasNewline {
			if hasNewline {
				_, _ = ring.Write([]byte(redacted + "\n"))
			} else {
				_, _ = ring.Write([]byte(redacted))
			}
		}
		if onStderr != nil && redacted != "" {
			onStderr(serverID, redacted)
		}
	}

	for {
		frag, err := br.ReadSlice('\n')
		if len(frag) > 0 {
			hasNL := frag[len(frag)-1] == '\n'
			if hasNL {
				frag = frag[:len(frag)-1]
			}
			for len(frag) > 0 {
				avail := maxLine - lineBuf.Len()
				if avail <= 0 {
					emit(false)
					avail = maxLine
				}
				take := min(len(frag), avail)
				_, _ = lineBuf.Write(frag[:take])
				frag = frag[take:]
				if len(frag) > 0 {
					emit(false)
				}
			}
			if hasNL {
				emit(true)
			}
		}
		if err == nil {
			continue
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			if lineBuf.Len() >= maxLine {
				emit(false)
			}
			continue
		}
		if lineBuf.Len() > 0 {
			emit(false)
		}
		return
	}
}
