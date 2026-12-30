// Command ianus is a thin CLI wrapper over github.com/xiaolai/ianus-go/pkg/runtime.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	"github.com/xiaolai/ianus-go/pkg/state"
)

func main() {
	if err := runCLI(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "ianus: %v\n", err)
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
	case "-h", "--help", "help":
		printUsage(stdout)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown subcommand %q", cmd)
	}
}

func closeRuntime(ctx context.Context, rt *runtime.Runtime) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_ = rt.Close(closeCtx)
}

func openRuntime(ctx context.Context, home string) (*runtime.Runtime, error) {
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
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
	if err := fs.Parse(args); err != nil {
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

	rt, err := openRuntime(ctx, *home)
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
				return fmt.Errorf("account %q already registered with mode %s, requested %s", *acctID, modeName(a.Mode), *mode)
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
		_, _ = fmt.Fprintf(stdout, "turn=%s session=%s state=%d stop=%s\n", res.TurnID, res.SessionID, res.State, res.Result.StopReason)
		if res.Result.Summary != "" {
			_, _ = fmt.Fprintln(stdout, res.Result.Summary)
		}
	}
	if err != nil {
		return err
	}
	if res.State != state.TurnCompleted {
		if res.Result.Error != "" {
			return fmt.Errorf("turn %s ended in state %s: %s", res.TurnID, turnStateName(res.State), res.Result.Error)
		}
		return fmt.Errorf("turn %s ended in state %s", res.TurnID, turnStateName(res.State))
	}
	return nil
}

func cmdPS(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ps", flag.ContinueOnError)
	fs.SetOutput(stderr)
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("ps accepts no positional arguments")
	}
	rt, err := openRuntime(ctx, *home)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	doc, err := rt.Doctor(ctx)
	if err != nil {
		return err
	}
	out := struct {
		Accounts []account.Account    `json:"accounts"`
		Servers  []runtime.ServerInfo `json:"servers"`
		Leases   int                  `json:"active_leases"`
		Pending  int                  `json:"pending_approvals"`
	}{
		Accounts: doc.Accounts,
		Servers:  doc.ActiveServers,
		Leases:   len(doc.ActiveLeases),
		Pending:  doc.PendingApprovals,
	}
	if *asJSON {
		return writeJSON(stdout, out)
	}
	_, _ = fmt.Fprintf(stdout, "accounts=%d servers=%d active_leases=%d pending_approvals=%d\n",
		len(out.Accounts), len(out.Servers), out.Leases, out.Pending)
	for _, a := range out.Accounts {
		_, _ = fmt.Fprintf(stdout, "  account %-20s provider=%-6s gen=%d auth=%d mode=%d\n",
			a.AccountID, a.Provider, a.Generation, a.AuthState, a.Mode)
	}
	return nil
}

func cmdTail(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return streamActivities(ctx, "tail", args, stdout, stderr, true)
}

func cmdReplay(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return streamActivities(ctx, "replay", args, stdout, stderr, false)
}

func streamActivities(ctx context.Context, name string, args []string, stdout, stderr io.Writer, allowFollow bool) error {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	after := fs.Int64("after", 0, "emit envelopes with seq > after")
	session := fs.String("session", "", "filter by session ID")
	turn := fs.String("turn", "", "filter by turn ID")
	level := fs.Int("level", int(activity.LevelL2), "max level: 0|1|2")
	asJSON := fs.Bool("json", false, "emit newline-delimited JSON")
	follow := false
	if allowFollow {
		fs.BoolVar(&follow, "follow", false, "poll for new committed events until interrupted")
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%s accepts no positional arguments", name)
	}
	if *level < 0 || *level > int(activity.LevelL2) {
		return fmt.Errorf("invalid level %d (expected 0|1|2)", *level)
	}
	rt, err := openRuntime(ctx, *home)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	filter := activity.Filter{
		SessionID: *session,
		TurnID:    *turn,
		MaxLevel:  activity.Level(*level),
	}
	cursor := *after
	for {
		history, sub, err := rt.SubscribeFrom(ctx, cursor, filter)
		if err != nil {
			return err
		}
		sub.Close()
		for _, env := range history {
			if err := printEnvelope(stdout, env, *asJSON); err != nil {
				return err
			}
			cursor = env.Seq
		}
		if !follow {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func cmdCancel(_ context.Context, args []string, _ io.Writer, stderr io.Writer) error {
	fs := flag.NewFlagSet("cancel", flag.ContinueOnError)
	fs.SetOutput(stderr)
	_ = fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	turnID := fs.String("turn", "", "turn ID to cancel")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*turnID) == "" {
		return fmt.Errorf("cancel requires --turn <id>")
	}
	return fmt.Errorf("cross-process turn cancellation is unsupported (no daemon control socket for turn %q)", *turnID)
}

func modeName(m state.IsolationMode) string {
	switch m {
	case state.IsolationIsolated:
		return "isolated"
	case state.IsolationNative:
		return "native"
	default:
		return fmt.Sprintf("%d", m)
	}
}

func turnStateName(s state.TurnState) string {
	switch s {
	case state.TurnRunning:
		return "running"
	case state.TurnAwaitingApproval:
		return "awaiting_approval"
	case state.TurnInterrupting:
		return "interrupting"
	case state.TurnCompleted:
		return "completed"
	case state.TurnFailed:
		return "failed"
	case state.TurnCancelled:
		return "cancelled"
	case state.TurnLost:
		return "lost"
	default:
		return fmt.Sprintf("%d", s)
	}
}

func cmdDoctor(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	fs.SetOutput(stderr)
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("doctor accepts no positional arguments")
	}
	rt, err := openRuntime(ctx, *home)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	rep, err := rt.Doctor(ctx)
	if err != nil {
		return err
	}
	if *asJSON {
		return writeJSON(stdout, rep)
	}
	_, _ = fmt.Fprintf(stdout, "ianus-go %s goos=%s home=%s last_seq=%d accounts=%d leases=%d\n",
		rep.Version, rep.GOOS, rep.HomeDir, rep.LastSeq, len(rep.Accounts), len(rep.ActiveLeases))
	for _, p := range []string{"codex", "agy", "grok", "claude"} {
		path := rep.Binaries[p]
		if path == "" {
			path = "missing"
		}
		_, _ = fmt.Fprintf(stdout, "  %-6s %s\n", p, path)
	}
	return nil
}

func printEnvelope(w io.Writer, env activity.Envelope, asJSON bool) error {
	if asJSON {
		return writeJSON(w, env)
	}
	_, err := fmt.Fprintf(w, "%d L%d %-20s sid=%s tid=%s\n", env.Seq, env.Level, env.Kind, env.SessionID, env.TurnID)
	return err
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: ianus <run|ps|tail|cancel|replay|doctor> [flags]")
}
