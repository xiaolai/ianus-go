// Package testserver provides a self-reexec fake JSON-RPC 2.0 agent server
// for fault-injection testing without compiling separate helper binaries.
package testserver

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Env vars activating the self-reexec helper inside TestMain.
const (
	EnvMode     = "IANUS_TESTSERVER_MODE"
	EnvScenario = "IANUS_TESTSERVER_SCENARIO"
)

// Scenario selects the scripted fault-injection behavior.
type Scenario string

const (
	ScenarioEchoACP        Scenario = "echo-acp"
	ScenarioOversizedFrame Scenario = "oversized-frame"
	ScenarioIgnoreSIGTERM  Scenario = "ignore-sigterm"
	ScenarioCrashMidTurn   Scenario = "crash-mid-turn"
)

// Server wraps a running self-reexec fake agent server subprocess.
type Server struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser

	waitOnce sync.Once
	waitErr  error
	done     chan struct{}
}

// MaybeRunHelper executes the fake agent server when invoked via self-reexec.
// Call this at the very start of TestMain before goleak.VerifyTestMain.
func MaybeRunHelper() bool {
	if os.Getenv(EnvMode) != "1" {
		return false
	}
	scenario := Scenario(os.Getenv(EnvScenario))
	runHelper(scenario)
	return true
}

// Start spawns the current test binary as an isolated child process group
// running the requested scenario.
func Start(scenario Scenario, childEnv []string) (*Server, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("resolve executable: %w", err)
	}
	cmd := exec.Command(exe)
	configureProcGroup(cmd)
	env := make([]string, 0, len(childEnv)+2)
	env = append(env, childEnv...)
	env = append(env, EnvMode+"=1", EnvScenario+"="+string(scenario))
	cmd.Env = env

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}
	cmd.Stderr = io.Discard

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("start testserver (%s): %w", scenario, err)
	}

	s := &Server{
		cmd:    cmd,
		stdin:  stdin,
		stdout: stdout,
		done:   make(chan struct{}),
	}
	return s, nil
}

// Stdin returns the server's stdin writer.
func (s *Server) Stdin() io.Writer { return s.stdin }

// Stdout returns the server's stdout reader.
func (s *Server) Stdout() io.Reader { return s.stdout }

// Wait reaps the subprocess and returns its exit error.
func (s *Server) Wait() error {
	s.waitOnce.Do(func() {
		s.waitErr = s.cmd.Wait()
		close(s.done)
	})
	return s.waitErr
}

// Close closes pipes and tears down the entire process group using
// SIGTERM -> grace -> SIGKILL.
func (s *Server) Close(grace time.Duration) error {
	_ = s.stdin.Close()
	_ = s.stdout.Close()
	if s.cmd.Process == nil {
		return nil
	}
	if grace <= 0 {
		grace = 250 * time.Millisecond
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- s.Wait()
	}()

	_ = signalGroup(s.cmd.Process.Pid, sigTerm())
	select {
	case err := <-waitCh:
		return err
	case <-time.After(grace):
		_ = signalGroup(s.cmd.Process.Pid, sigKill())
		return <-waitCh
	}
}

func runHelper(scenario Scenario) {
	switch scenario {
	case ScenarioEchoACP:
		runEchoACP()
	case ScenarioOversizedFrame:
		big := `{"jsonrpc":"2.0","method":"session/update","params":{"blob":"` + strings.Repeat("x", 128<<10) + `"}}` + "\n"
		_, _ = io.WriteString(os.Stdout, big)
		_, _ = io.WriteString(os.Stdout, `{"jsonrpc":"2.0","method":"session/update","params":{"ok":true}}`+"\n")
	case ScenarioIgnoreSIGTERM:
		sigCh := make(chan os.Signal, 4)
		signal.Notify(sigCh, syscall.SIGTERM)
		_, _ = io.WriteString(os.Stdout, `{"jsonrpc":"2.0","method":"ready"}`+"\n")
		// Block until killed by SIGKILL.
		for {
			<-sigCh
		}
	case ScenarioCrashMidTurn:
		_, _ = io.WriteString(os.Stdout, `{"jsonrpc":"2.0","method":"session/update","params":{"delta":"partial"}}`+"\n")
		os.Exit(7)
	default:
		os.Exit(2)
	}
}

func runEchoACP() {
	r := bufio.NewReaderSize(os.Stdin, 32<<10)
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			var req struct {
				ID     any    `json:"id"`
				Method string `json:"method"`
			}
			if jerr := json.Unmarshal(line, &req); jerr == nil {
				switch req.Method {
				case "initialize":
					writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result":  map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{}},
					})
				case "session/new":
					writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result":  map[string]any{"sessionId": "sess-test-1"},
					})
				}
			}
		}
		if err != nil {
			return
		}
	}
}

func writeJSON(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	b = append(b, '\n')
	_, _ = os.Stdout.Write(b)
}
