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
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/ipc"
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
	return openRuntimeWithProxy(ctx, home, readOnly, account.ProxyConfig{})
}

func openRuntimeWithProxy(ctx context.Context, home string, readOnly bool, proxy account.ProxyConfig) (*runtime.Runtime, error) {
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.SkipStartupReconcile = readOnly
	cfg.Proxy = proxy
	return runtime.Open(ctx, cfg)
}

func cmdRun(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	socketFlag := fs.String("socket", "", "daemon IPC socket path (default <home>/run/ianus.sock if running)")
	acctID := fs.String("account", "", "account ID (defaults to default-<provider>)")
	provider := fs.String("provider", "codex", "provider: codex|agy|grok|claude")
	mode := fs.String("mode", "isolated", "isolation mode: isolated|native")
	cwd := fs.String("cwd", "", "working directory")
	model := fs.String("model", "", "model override")
	binary := fs.String("binary", "", "binary path override")
	asJSON := fs.Bool("json", false, "emit JSON output")
	var pf proxyFlags
	pf.register(fs)
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	proxyCfg, err := pf.validatedConfig()
	if err != nil {
		return &exitCodeError{code: 2, err: err}
	}
	if pf.enabled() && strings.TrimSpace(*socketFlag) != "" {
		return &exitCodeError{code: 2, err: fmt.Errorf("cannot combine --proxy/--inherit-proxy with --socket; configure proxy flags on ianus daemon")}
	}
	prompt := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if prompt == "" {
		return fmt.Errorf("run requires a prompt")
	}
	p := account.Provider(*provider)
	if !p.Valid() {
		return fmt.Errorf("unsupported provider %q", *provider)
	}
	isoMode, err := parseIsolationMode(*mode)
	if err != nil {
		return err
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
	workDir, err = filepath.Abs(filepath.Clean(workDir))
	if err != nil {
		return err
	}
	resolvedHome, err := resolveRuntimeHome(*home)
	if err != nil {
		return err
	}
	ipcReq := ipc.RunTurnRequest{
		AccountID:  *acctID,
		Provider:   string(p),
		Mode:       isoMode.String(),
		CWD:        workDir,
		Model:      *model,
		BinaryPath: *binary,
		Prompt:     prompt,
	}
	if strings.TrimSpace(*socketFlag) != "" {
		sockPath, sErr := resolveDaemonSocket(*socketFlag, resolvedHome)
		if sErr != nil {
			return sErr
		}
		cli, dErr := ipc.Dial(ctx, sockPath)
		if dErr != nil {
			return formatDaemonDialError("run turn", sockPath, dErr)
		}
		defer func() { _ = cli.Close() }()
		return runTurnViaDaemon(ctx, cli, ipcReq, *asJSON, stdout)
	}
	if !pf.enabled() {
		defSock := defaultDaemonSocket(resolvedHome)
		if len(defSock) <= ipc.MaxSocketPathBytes {
			if _, statErr := os.Lstat(defSock); statErr == nil {
				if cli, dErr := ipc.Dial(ctx, defSock, ipc.WithDialTimeout(500*time.Millisecond)); dErr == nil {
					pingCtx, pingCancel := context.WithTimeout(ctx, time.Second)
					_, pErr := cli.Ping(pingCtx)
					pingCancel()
					if pErr == nil {
						defer func() { _ = cli.Close() }()
						return runTurnViaDaemon(ctx, cli, ipcReq, *asJSON, stdout)
					}
					_ = cli.Close()
				}
			}
		}
	}

	rt, err := openRuntimeWithProxy(ctx, resolvedHome, false, proxyCfg)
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
		_, _ = fmt.Fprintln(stdout, formatTurnHeader(
			res.TurnID, res.SessionID, res.State.String(), res.Result.StopReason,
			string(res.Result.OutputSource), res.Result.ErrorCode,
			res.Result.OutputTruncated, res.Result.SummaryTruncated,
		))
		if text := resolveTurnDisplayText(ctx, rt, res); text != "" {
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

func runTurnViaDaemon(ctx context.Context, cli *ipc.Client, req ipc.RunTurnRequest, asJSON bool, stdout io.Writer) error {
	res, err := cli.RunTurn(ctx, req)
	if err != nil {
		return err
	}
	if asJSON {
		if jErr := writeJSON(stdout, res); jErr != nil {
			return jErr
		}
	} else {
		_, _ = fmt.Fprintln(stdout, formatTurnHeader(
			res.TurnID, res.SessionID, res.State, res.StopReason,
			res.OutputSource, res.ErrorCode,
			res.Result.OutputTruncated, res.Result.SummaryTruncated,
		))
		if res.State == state.TurnCompleted.String() &&
			res.OutputSource != string(dialect.OutputConflict) &&
			res.Result.OutputSource != string(dialect.OutputConflict) {
			text := ""
			if res.Result.Output != "" {
				text = res.Result.Output
			} else if res.OutputSource == "" {
				text = res.Summary
			}
			if text != "" {
				_, _ = fmt.Fprintln(stdout, text)
			}
		}
	}
	if res.State != state.TurnCompleted.String() {
		if res.Error != "" {
			return fmt.Errorf("turn %s ended in state %s: %s", res.TurnID, res.State, res.Error)
		}
		return fmt.Errorf("turn %s ended in state %s", res.TurnID, res.State)
	}
	return nil
}
