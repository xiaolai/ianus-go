//go:build unix

package pty

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestOpenResizeWaitAndClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	term, err := Open(ctx, Options{
		Binary: "/bin/sh",
		Args:   []string{"-c", "echo hi; exit 0"},
		Term:   "xterm-256color",
		Rows:   24,
		Cols:   80,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := term.Resize(40, 120); err != nil {
		_ = term.Close()
		t.Fatalf("Resize: %v", err)
	}
	rows, cols, err := term.Size()
	if err != nil {
		_ = term.Close()
		t.Fatalf("Size: %v", err)
	}
	if rows != 40 || cols != 120 {
		_ = term.Close()
		t.Fatalf("Size = %dx%d, want 40x120", rows, cols)
	}

	out, err := io.ReadAll(term)
	if err != nil {
		_ = term.Close()
		t.Fatalf("ReadAll: %v", err)
	}
	code, err := term.Wait()
	if err != nil || code != 0 {
		_ = term.Close()
		t.Fatalf("Wait = (%d, %v), want (0, nil)", code, err)
	}
	if !strings.Contains(string(out), "hi") {
		t.Fatalf("output %q does not contain %q", string(out), "hi")
	}

	if err := term.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Double Close is idempotent and Resize rejects closed terminal.
	if err := term.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := term.Resize(25, 80); !errors.Is(err, ErrTerminalClosed) {
		t.Fatalf("Resize after Close = %v, want ErrTerminalClosed", err)
	}
}

func TestLoginInteractiveSuccessNonZeroAndScrubbedEnv(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	t.Setenv("IANUS_PTY_SECRET_CANARY", "super-secret-value")

	var out bytes.Buffer
	res, err := LoginInteractive(ctx, LoginRequest{
		Binary: "/bin/sh",
		Args:   []string{"-c", "echo hi; printf 'SECRET=%s\\n' \"$IANUS_PTY_SECRET_CANARY\"; exit 0"},
		Term:   "xterm",
		Stdout: &out,
	})
	if err != nil || res.ExitCode != 0 || res.Cancelled {
		t.Fatalf("LoginInteractive ok = (%+v, %v)", res, err)
	}
	if !strings.Contains(out.String(), "hi") {
		t.Fatalf("stdout %q missing hi", out.String())
	}
	if strings.Contains(out.String(), "super-secret-value") {
		t.Fatalf("parent env leaked into PTY: %q", out.String())
	}

	res, err = LoginInteractive(ctx, LoginRequest{
		Binary: "/bin/sh",
		Args:   []string{"-c", "exit 7"},
	})
	if err == nil || res.ExitCode != 7 || res.Cancelled {
		t.Fatalf("LoginInteractive non-zero = (%+v, %v), want exit 7", res, err)
	}
}

func TestLoginInteractiveContextCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	start := time.Now()
	res, err := LoginInteractive(ctx, LoginRequest{
		Binary: "/bin/sh",
		Args:   []string{"-c", "sleep 30"},
	})
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) || !res.Cancelled {
		t.Fatalf("cancel result = (%+v, %v), want DeadlineExceeded + Cancelled=true", res, err)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("context cancel teardown took too long: %v", elapsed)
	}
}

func TestRunStdinAndInvalidCommand(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := Open(ctx, Options{}); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("empty Binary err = %v, want ErrInvalidCommand", err)
	}

	var out bytes.Buffer
	code, err := Run(ctx, Options{
		Binary: "/bin/sh",
		Args:   []string{"-c", "IFS= read -r line; printf 'ECHO:%s\\n' \"$line\""},
		Stdin:  strings.NewReader("alpha\n"),
		Stdout: &out,
	})
	if err != nil || code != 0 {
		t.Fatalf("Run with stdin = (%d, %v)", code, err)
	}
	if !strings.Contains(out.String(), "ECHO:alpha") {
		t.Fatalf("Run stdout %q missing ECHO:alpha", out.String())
	}
}
