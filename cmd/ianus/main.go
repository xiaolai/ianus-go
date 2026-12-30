// Command ianus is a thin CLI wrapper over github.com/xiaolai/ianus-go/pkg/runtime.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func main() {
	if err := runCLI(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "ianus: %v\n", err)
		var ec *exitCodeError
		if errors.As(err, &ec) {
			os.Exit(ec.code)
		}
		os.Exit(1)
	}
}

func runCLI(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printUsage(stderr)
		return fmt.Errorf("missing subcommand")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cmd, rest := args[0], args[1:]
	switch cmd {
	case "run":
		return cmdRun(ctx, rest, stdout, stderr)
	case "ps":
		return cmdPS(ctx, rest, stdout, stderr)
	case "tail":
		return cmdTail(ctx, rest, stdout, stderr)
	case "cancel":
		return cmdCancel(ctx, rest, stdout, stderr)
	case "replay":
		return cmdReplay(ctx, rest, stdout, stderr)
	case "doctor":
		return cmdDoctor(ctx, rest, stdout, stderr)
	case "account":
		return cmdAccount(ctx, rest, stdout, stderr)
	case "probe":
		return cmdProbe(ctx, rest, stdout, stderr)
	case "sync":
		return cmdSync(ctx, rest, stdout, stderr)
	case "daemon":
		return cmdDaemon(ctx, rest, stdout, stderr)
	case "journal":
		return cmdJournal(ctx, rest, stdout, stderr)
	case "version", "--version", "-v":
		_, _ = fmt.Fprintf(stdout, "ianus %s\n", runtime.Version)
		return nil
	case "-h", "--help", "help":
		printUsage(stdout)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown subcommand %q", cmd)
	}
}

func parseFlags(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) (bool, error) {
	fs.SetOutput(io.Discard)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.SetOutput(stdout)
			fs.Usage()
			return true, nil
		}
		fs.SetOutput(stderr)
		_, _ = fmt.Fprintln(stderr, err)
		fs.Usage()
		return false, &exitCodeError{code: 2, err: err}
	}
	fs.SetOutput(stderr)
	return false, nil
}

func closeRuntime(ctx context.Context, rt *runtime.Runtime) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_ = rt.Close(closeCtx)
}

func openRuntime(ctx context.Context, home string, readOnly bool) (*runtime.Runtime, error) {
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.SkipStartupReconcile = readOnly
	return runtime.Open(ctx, cfg)
}

func cmdRun(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	acctID := fs.String("account", "", "account ID (defaults to default-<provider>)")
	provider := fs.String("provider", "codex", "provider: codex|agy|grok|claude")
	mode := fs.String("mode", "isolated", "isolation mode: isolated|native")
	cwd := fs.String("cwd", "", "working directory")
	model := fs.String("model", "", "model override")
	binary := fs.String("binary", "", "binary path override")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	prompt := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if prompt == "" {
		return fmt.Errorf("run requires a prompt")
	}
	p := account.Provider(*provider)
	if !p.Valid() {
		return fmt.Errorf("unsupported provider %q", *provider)
	}
	var isoMode state.IsolationMode
	switch *mode {
	case "isolated":
		isoMode = state.IsolationIsolated
	case "native":
		isoMode = state.IsolationNative
	default:
		return fmt.Errorf("invalid mode %q (expected isolated|native)", *mode)
	}
	if *acctID == "" {
		*acctID = "default-" + string(p)
	}
	workDir := *cwd
	if workDir == "" {
		wd, err := os.Getwd()
		if err != nil {
			return err
		}
		workDir = wd
	}

	rt, err := openRuntime(ctx, *home, false)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	accts, err := rt.ListAccounts(ctx, p)
	if err != nil {
		return err
	}
	found := false
	for _, a := range accts {
		if a.AccountID == *acctID {
			if a.Mode != isoMode {
				return fmt.Errorf("account %q already registered with mode %s, requested %s", *acctID, a.Mode.String(), *mode)
			}
			found = true
			break
		}
	}
	if !found {
		if _, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
			RegisterRequest: account.RegisterRequest{
				AccountID: *acctID,
				Provider:  p,
				Mode:      isoMode,
				AuthState: state.AuthLoggedIn,
			},
		}); err != nil {
			return err
		}
	}

	sess, err := rt.OpenSession(ctx, runtime.OpenSessionRequest{
		AccountID: *acctID,
		CWD:       workDir,
		Model:     *model,
		ServerOpts: runtime.ServerOptions{
			CWD:        workDir,
			Model:      *model,
			BinaryPath: *binary,
		},
	})
	if err != nil {
		return err
	}
	res, err := rt.RunTurn(ctx, runtime.RunTurnRequest{
		SessionID: sess.SessionID,
		Prompt:    prompt,
		Model:     *model,
	})
	if *asJSON {
		if jErr := writeJSON(stdout, res); jErr != nil {
			return jErr
		}
	} else if err == nil {
		_, _ = fmt.Fprintf(stdout, "turn=%s session=%s state=%s stop=%s\n", res.TurnID, res.SessionID, res.State.String(), res.Result.StopReason)
		text := res.Result.Summary
		if text == "" {
			text = collectTurnDeltas(ctx, rt, sess.SessionID, res.TurnID)
		}
		if text != "" {
			_, _ = fmt.Fprintln(stdout, text)
		}
	}
	if err != nil {
		return err
	}
	if res.State != state.TurnCompleted {
		if res.Result.Error != "" {
			return fmt.Errorf("turn %s ended in state %s: %s", res.TurnID, res.State.String(), res.Result.Error)
		}
		return fmt.Errorf("turn %s ended in state %s", res.TurnID, res.State.String())
	}
	return nil
}
