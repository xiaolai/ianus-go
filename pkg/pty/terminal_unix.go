//go:build unix

package pty

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	creackpty "github.com/creack/pty"
)

const (
	defaultRows       uint16 = 24
	defaultCols       uint16 = 80
	stdoutDrainGrace         = 2 * time.Second
	stdinCopyBufBytes        = 4096
)

// Terminal wraps a Unix pseudo-terminal master file and its child process.
type Terminal struct {
	cmd       *exec.Cmd
	pid       int
	ptmx      *os.File
	stopAfter func() bool
	done      chan struct{}
	cancelled atomic.Bool

	waitOnce  sync.Once
	closeOnce sync.Once

	mu       sync.Mutex
	closed   bool
	reaped   bool
	exitCode int
	waitErr  error
}

// Open starts opts.Binary attached to a new pseudo-terminal and returns a
// handle for streaming raw bytes, resizing, waiting, and clean teardown.
func Open(ctx context.Context, opts Options) (*Terminal, error) {
	if strings.TrimSpace(opts.Binary) == "" {
		return nil, ErrInvalidCommand
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// #nosec G204 -- caller explicitly selects the binary for opt-in interactive PTY login.
	cmd := exec.Command(opts.Binary, opts.Args...)
	cmd.Dir = opts.Dir
	cmd.Env = buildScrubbedEnv(opts.Env, opts.Term)

	ws := buildWinsize(opts.Rows, opts.Cols)
	ptmx, err := creackpty.StartWithSize(cmd, ws)
	if err != nil {
		return nil, fmt.Errorf("pty: start %q: %w", opts.Binary, err)
	}

	t := &Terminal{
		cmd:  cmd,
		pid:  cmd.Process.Pid,
		ptmx: ptmx,
		done: make(chan struct{}),
	}
	t.stopAfter = context.AfterFunc(ctx, func() {
		t.cancelled.Store(true)
		t.terminate()
	})
	return t, nil
}

// Read reads raw terminal bytes from the PTY master, normalizing Linux EIO on
// slave close to io.EOF.
func (t *Terminal) Read(p []byte) (int, error) {
	n, err := t.ptmx.Read(p)
	if errors.Is(err, syscall.EIO) {
		return n, io.EOF
	}
	return n, err
}

// Write sends raw input bytes to the PTY master.
func (t *Terminal) Write(p []byte) (int, error) {
	return t.ptmx.Write(p)
}

// Resize updates the pseudo-terminal window dimensions.
func (t *Terminal) Resize(rows, cols uint16) error {
	if rows == 0 || cols == 0 {
		return fmt.Errorf("pty: invalid terminal size %dx%d", rows, cols)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ErrTerminalClosed
	}
	return creackpty.Setsize(t.ptmx, &creackpty.Winsize{Rows: rows, Cols: cols})
}

// Size returns the current pseudo-terminal window dimensions.
func (t *Terminal) Size() (rows, cols uint16, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return 0, 0, ErrTerminalClosed
	}
	r, c, err := creackpty.Getsize(t.ptmx)
	if err != nil {
		return 0, 0, err
	}
	return uint16(r), uint16(c), nil //nolint:gosec // tty winsize dimensions fit uint16.
}

// Wait waits for the child process to exit and returns its exit code and error.
// It is safe to call Wait multiple times.
func (t *Terminal) Wait() (int, error) {
	t.waitOnce.Do(func() {
		err := t.cmd.Wait()
		code := 0
		if t.cmd.ProcessState != nil {
			code = t.cmd.ProcessState.ExitCode()
		}
		t.mu.Lock()
		t.reaped = true
		t.exitCode = code
		t.waitErr = err
		t.mu.Unlock()
		if t.stopAfter != nil {
			t.stopAfter()
		}
		close(t.done)
	})
	<-t.done
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.exitCode, t.waitErr
}

// Close closes the PTY master file descriptor, kills the child process group
// if still running, and reaps the child process. Safe to call repeatedly.
func (t *Terminal) Close() error {
	var closeErr error
	t.closeOnce.Do(func() {
		if t.stopAfter != nil {
			t.stopAfter()
		}
		t.mu.Lock()
		t.closed = true
		t.mu.Unlock()

		closeErr = t.ptmx.Close()
		t.terminate()
		_, _ = t.Wait()
	})
	<-t.done
	return closeErr
}

func (t *Terminal) terminate() {
	t.mu.Lock()
	reaped := t.reaped
	pid := t.pid
	t.mu.Unlock()
	if reaped || pid <= 0 {
		return
	}
	// creack/pty launches the child with Setsid: true, making pid the process-group leader.
	_ = syscall.Kill(-pid, syscall.SIGKILL)
}

// Run executes opts.Binary inside a PTY side-channel, streaming output to
// opts.Stdout (or io.Discard when nil), honoring ctx cancellation, draining
// trailing PTY output, and tearing down cleanly.
func Run(ctx context.Context, opts Options) (int, error) {
	term, err := Open(ctx, opts)
	if err != nil {
		return -1, err
	}

	var (
		stdinWG   sync.WaitGroup
		wakeR     *os.File
		wakeW     *os.File
		closeWake sync.Once
	)
	stopStdin := func() {
		closeWake.Do(func() {
			if wakeW != nil {
				_ = wakeW.Close()
			}
		})
	}
	if srcFile, ok := opts.Stdin.(*os.File); ok && srcFile != nil {
		var pErr error
		wakeR, wakeW, pErr = os.Pipe()
		if pErr != nil {
			_ = term.Close()
			return -1, fmt.Errorf("pty: create stdin wake pipe: %w", pErr)
		}
		stdinWG.Add(1)
		go func() {
			defer stdinWG.Done()
			defer func() { _ = wakeR.Close() }()
			copyStdinFile(ctx, term, srcFile, wakeR)
		}()
	}

	stdout := opts.Stdout
	if stdout == nil {
		stdout = io.Discard
	}
	outDone := make(chan struct{})
	go func() {
		defer close(outDone)
		_, _ = io.Copy(stdout, term)
	}()

	if opts.Stdin != nil {
		if _, isFile := opts.Stdin.(*os.File); !isFile {
			go copyStdinReader(ctx, term, opts.Stdin)
		}
	}

	code, waitErr := term.Wait()
	stopStdin()
	stdinWG.Wait()
	drainTimer := time.NewTimer(stdoutDrainGrace)
	select {
	case <-outDone:
		drainTimer.Stop()
		_ = term.Close()
	case <-drainTimer.C:
		_ = term.Close()
		<-outDone
	}

	if term.cancelled.Load() {
		if cErr := ctx.Err(); cErr != nil {
			return code, cErr
		}
	}
	return code, waitErr
}

// LoginInteractive runs an interactive vendor login flow over an isolated PTY
// side-channel and reports exit code, cancellation state, and duration.
func LoginInteractive(ctx context.Context, req LoginRequest) (LoginResult, error) {
	start := time.Now()
	code, err := Run(ctx, Options(req))
	cancelled := errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	return LoginResult{
		ExitCode:  code,
		Cancelled: cancelled,
		Duration:  time.Since(start),
	}, err
}

func buildScrubbedEnv(env []string, term string) []string {
	var out []string
	if env != nil {
		out = slices.Clone(env)
	} else {
		out = []string{}
	}
	if term != "" {
		hasTerm := false
		for _, kv := range out {
			if strings.HasPrefix(kv, "TERM=") {
				hasTerm = true
				break
			}
		}
		if !hasTerm {
			out = append(out, "TERM="+term)
		}
	}
	return out
}

func buildWinsize(rows, cols uint16) *creackpty.Winsize {
	if rows == 0 && cols == 0 {
		return nil
	}
	if rows == 0 {
		rows = defaultRows
	}
	if cols == 0 {
		cols = defaultCols
	}
	return &creackpty.Winsize{Rows: rows, Cols: cols}
}
