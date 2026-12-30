package quota

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"time"
)

const (
	// DefaultMaxOutputBytes bounds stdout and stderr captured per subprocess (2 MiB).
	DefaultMaxOutputBytes = 2 << 20
	// DefaultKillGracePeriod waits between SIGTERM and SIGKILL on cancellation/timeout.
	DefaultKillGracePeriod = 2 * time.Second
)

// RunSpec describes one read-only subprocess execution.
type RunSpec struct {
	Binary    string
	Args      []string
	Env       []string // caller-supplied scrubbed env; nil becomes empty slice (never inherits os.Environ)
	Dir       string
	MaxOutput int           // defaults to DefaultMaxOutputBytes (2 MiB) when <= 0
	KillGrace time.Duration // defaults to DefaultKillGracePeriod when <= 0
}

// RunResult captures bounded output and exit status from a subprocess.
type RunResult struct {
	Stdout          []byte
	Stderr          []byte
	StdoutTruncated bool
	StderrTruncated bool
	ExitCode        int
}

// Runner executes read-only CLI probes.
type Runner interface {
	Run(ctx context.Context, spec RunSpec) (RunResult, error)
}

// ExecRunner is the default POSIX process-group Runner with bounded stream capture.
type ExecRunner struct{}

// Run executes spec in its own process group, enforces caller-provided env
// scrubbing, caps stdout/stderr at MaxOutput bytes, and returns ExitCode cleanly
// on normal exits (0..255) so callers like claude auth status --json can decode
// stdout even when exitCode == 1.
func (ExecRunner) Run(ctx context.Context, spec RunSpec) (RunResult, error) {
	if spec.Binary == "" {
		return RunResult{ExitCode: -1}, errors.New("quota: runner binary must not be empty")
	}
	if err := ctx.Err(); err != nil {
		return RunResult{ExitCode: -1}, err
	}

	maxOut := spec.MaxOutput
	if maxOut <= 0 {
		maxOut = DefaultMaxOutputBytes
	}
	grace := spec.KillGrace
	if grace <= 0 {
		grace = DefaultKillGracePeriod
	}

	cmd := exec.Command(spec.Binary, spec.Args...) //nolint:gosec // G204: caller supplies explicit provider CLI binary and static args
	// Never pass nil (which silently inherits parent os.Environ()).
	env := make([]string, len(spec.Env))
	copy(env, spec.Env)
	cmd.Env = env
	if spec.Dir != "" {
		cmd.Dir = spec.Dir
	}
	cmd.WaitDelay = grace
	configureProcGroup(cmd)

	stdoutBuf := &limitedBuffer{limit: maxOut}
	stderrBuf := &limitedBuffer{limit: maxOut}
	cmd.Stdout = stdoutBuf
	cmd.Stderr = stderrBuf

	if err := cmd.Start(); err != nil {
		return RunResult{ExitCode: -1}, fmt.Errorf("quota: start %q: %w", spec.Binary, err)
	}

	pid := cmd.Process.Pid
	doneCh := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-ctx.Done():
			terminateGroup(pid, grace, doneCh)
		case <-doneCh:
		}
	}()

	waitErr := cmd.Wait()
	close(doneCh)
	<-watchDone

	stdout, outTrunc := stdoutBuf.snapshot()
	stderr, errTrunc := stderrBuf.snapshot()
	res := RunResult{
		Stdout:          stdout,
		Stderr:          stderr,
		StdoutTruncated: outTrunc,
		StderrTruncated: errTrunc,
		ExitCode:        0,
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		res.ExitCode = -1
		if cmd.ProcessState != nil {
			res.ExitCode = cmd.ProcessState.ExitCode()
		}
		return res, ctxErr
	}
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) && exitErr.ExitCode() >= 0 {
			res.ExitCode = exitErr.ExitCode()
			return res, nil
		}
		res.ExitCode = -1
		return res, waitErr
	}
	return res, nil
}

// limitedBuffer captures at most limit bytes while silently draining the rest
// so child writes never block or trigger OOM/panic on unbounded single lines.
type limitedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rem := b.limit - b.buf.Len()
	if rem <= 0 {
		if len(p) > 0 {
			b.truncated = true
		}
		return len(p), nil
	}
	if len(p) > rem {
		_, _ = b.buf.Write(p[:rem])
		b.truncated = true
		return len(p), nil
	}
	_, _ = b.buf.Write(p)
	return len(p), nil
}

func (b *limitedBuffer) snapshot() ([]byte, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]byte, b.buf.Len())
	copy(out, b.buf.Bytes())
	return out, b.truncated
}
