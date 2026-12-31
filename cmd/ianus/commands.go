package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/ipc"
	"github.com/xiaolai/ianus-go/pkg/runtime"
)

func collectTurnDeltas(ctx context.Context, rt *runtime.Runtime, sessionID, turnID string) string {
	hist, sub, err := rt.SubscribeFrom(ctx, 0, activity.Filter{
		SessionID: sessionID,
		TurnID:    turnID,
		MaxLevel:  activity.LevelL1,
		Kinds:     []activity.Kind{activity.KindMessageDelta},
	})
	if err != nil {
		return ""
	}
	sub.Close()
	var b strings.Builder
	for _, env := range hist {
		var p struct {
			Text    string `json:"text"`
			Delta   string `json:"delta"`
			Content struct {
				Text string `json:"text"`
			} `json:"content"`
		}
		if json.Unmarshal(env.Payload, &p) == nil {
			b.WriteString(p.Text)
			b.WriteString(p.Delta)
			b.WriteString(p.Content.Text)
		}
	}
	return strings.TrimSpace(b.String())
}

func cmdPS(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ps", flag.ContinueOnError)
	fs.SetOutput(stderr)
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("ps accepts no positional arguments")
	}
	rt, err := openRuntime(ctx, *home, true)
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
		_, _ = fmt.Fprintf(stdout, "  account %-20s provider=%-6s gen=%d auth=%s mode=%s\n",
			a.AccountID, a.Provider, a.Generation, a.AuthState.String(), a.Mode.String())
	}
	for _, s := range out.Servers {
		_, _ = fmt.Fprintf(stdout, "  server  %-20s provider=%-6s state=%s pid=%d\n",
			s.ServerID, s.Provider, s.State.String(), s.PID)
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
	outcome := false
	if allowFollow {
		fs.BoolVar(&follow, "follow", false, "stream new events until interrupted")
	} else {
		fs.BoolVar(&outcome, "outcome", false, "reconstruct turn outcome strictly from L0+L1 journal events")
	}
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%s accepts no positional arguments", name)
	}
	if *level < 0 || *level > int(activity.LevelL2) {
		return fmt.Errorf("invalid level %d (expected 0|1|2)", *level)
	}
	if outcome {
		tid := strings.TrimSpace(*turn)
		if tid == "" {
			return &exitCodeError{code: 2, err: fmt.Errorf("replay --outcome requires --turn <id>")}
		}
		rt, err := openRuntime(ctx, *home, true)
		if err != nil {
			return err
		}
		defer closeRuntime(ctx, rt)
		out, err := rt.ReconstructTurnOutcome(ctx, tid)
		if err != nil {
			return err
		}
		if *asJSON {
			return writeJSON(stdout, out)
		}
		hdr := formatTurnHeader(
			out.TurnID, out.SessionID, out.State.String(), out.StopReason,
			string(out.OutputSource), out.ErrorCode,
			out.OutputTruncated, out.SummaryTruncated,
		)
		_, _ = fmt.Fprintf(stdout, "%s evidence=%s redacted=%t\n", hdr, out.Evidence, out.Redacted)
		if out.Output != "" {
			_, _ = fmt.Fprintln(stdout, out.Output)
		}
		return nil
	}
	rt, err := openRuntime(ctx, *home, true)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	filter := activity.Filter{
		SessionID: *session,
		TurnID:    *turn,
		MaxLevel:  activity.Level(*level),
	}
	history, sub, err := rt.SubscribeFrom(ctx, *after, filter)
	if err != nil {
		return err
	}
	defer sub.Close()
	cursor := *after
	for _, env := range history {
		if err := printEnvelope(stdout, env, *asJSON); err != nil {
			return err
		}
		if env.Seq > cursor {
			cursor = env.Seq
		}
	}
	if !follow {
		return nil
	}
	// Poll SQLite by cursor so follow mode observes events committed by other
	// CLI processes sharing the same runtime home, not just this process's bus.
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			page, pSub, err := rt.SubscribeFrom(ctx, cursor, filter)
			if err != nil {
				return err
			}
			pSub.Close()
			for _, env := range page {
				if err := printEnvelope(stdout, env, *asJSON); err != nil {
					return err
				}
				if env.Seq > cursor {
					cursor = env.Seq
				}
			}
		}
	}
}

func cmdCancel(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("cancel", flag.ContinueOnError)
	fs.Usage = func() {
		_, _ = fmt.Fprintln(fs.Output(), "usage: ianus cancel --turn <id> [--socket <path>] [--home <dir>] [--json]")
		_, _ = fmt.Fprintln(fs.Output(), "cancels an active turn cross-process via the running 'ianus daemon' control socket")
		fs.PrintDefaults()
	}
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	socketFlag := fs.String("socket", "", "daemon IPC socket path (default <home>/run/ianus.sock)")
	turnID := fs.String("turn", "", "turn ID to cancel")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("cancel accepts no positional arguments")}
	}
	tid := strings.TrimSpace(*turnID)
	if tid == "" {
		return &exitCodeError{code: 2, err: fmt.Errorf("cancel requires --turn <id>")}
	}
	resolvedHome, err := resolveRuntimeHome(*home)
	if err != nil {
		return err
	}
	sockPath, err := resolveDaemonSocket(*socketFlag, resolvedHome)
	if err != nil {
		return err
	}
	cli, err := ipc.Dial(ctx, sockPath)
	if err != nil {
		return formatDaemonDialError(fmt.Sprintf("cancel turn %q", tid), sockPath, err)
	}
	defer func() { _ = cli.Close() }()

	res, err := cli.CancelTurn(ctx, tid)
	if err != nil {
		return fmt.Errorf("cancel turn %q: %w", tid, err)
	}
	if *asJSON {
		if jErr := writeJSON(stdout, res); jErr != nil {
			return jErr
		}
	} else {
		_, _ = fmt.Fprintf(stdout, "turn=%s cancelled=%t\n", res.TurnID, res.Cancelled)
	}
	if !res.Cancelled {
		return fmt.Errorf("cancel turn %q: turn not found or already terminal", tid)
	}
	return nil
}

func cmdDoctor(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	fs.SetOutput(stderr)
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	checkWire := fs.Bool("check-wire", false, "run read-only CLI version/wire drift checks without opening runtime.db")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("doctor accepts no positional arguments")
	}
	if *checkWire {
		rep := runtime.CheckWire(ctx, runtime.WireCheckOptions{})
		if *asJSON {
			return writeJSON(stdout, rep)
		}
		printDriftTable(stdout, rep)
		return nil
	}
	resolvedHome, err := resolveRuntimeHome(*home)
	if err != nil {
		return err
	}
	dbPath := filepath.Join(resolvedHome, "runtime.db")
	var rep runtime.DoctorReport
	if _, statErr := os.Stat(dbPath); statErr != nil {
		if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		rep = runtime.EmptyDoctorReport(runtime.Config{
			HomeDir: resolvedHome,
			DBPath:  dbPath,
		})
	} else {
		cfg := runtime.DefaultConfig()
		cfg.HomeDir = resolvedHome
		cfg.ReadOnly = true
		cfg.SkipStartupReconcile = true
		rt, err := runtime.Open(ctx, cfg)
		if err != nil {
			return err
		}
		defer closeRuntime(ctx, rt)

		rep, err = rt.Doctor(ctx)
		if err != nil {
			return err
		}
	}
	if *asJSON {
		return writeJSON(stdout, rep)
	}
	_, _ = fmt.Fprintf(stdout, "ianus-go %s goos=%s home=%s last_seq=%d accounts=%d leases=%d\n",
		rep.Version, rep.GOOS, rep.HomeDir, rep.LastSeq, len(rep.Accounts), len(rep.ActiveLeases))
	for _, s := range rep.ActiveServers {
		_, _ = fmt.Fprintf(stdout, "  server  %-20s provider=%-6s state=%s pid=%d\n",
			s.ServerID, s.Provider, s.State.String(), s.PID)
	}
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

func printDriftTable(w io.Writer, rep runtime.DriftReport) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "TARGET\tPROVIDER\tDIALECT\tSTATUS\tEXPECTED\tOBSERVED\tDETAIL")
	for _, e := range rep.Entries {
		obs := e.ObservedVersion
		if obs == "" {
			obs = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			e.Target, e.Provider, e.Dialect, e.Status, e.ExpectedVersion, obs, e.Detail)
	}
	_ = tw.Flush()
}

func formatDaemonDialError(action, sockPath string, err error) error {
	if errors.Is(err, ipc.ErrSymlinkSocket) {
		return fmt.Errorf("%s: symlink socket path %s refused: %w (use a non-symlink path such as under $HOME/.codices/run/ or /private/tmp/...)", action, sockPath, err)
	}
	return fmt.Errorf("%s: cannot connect to daemon socket %s: %w (start 'ianus daemon --socket %s' first)", action, sockPath, err, sockPath)
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: ianus <run|ps|tail|cancel|replay|doctor|account|probe|sync|daemon|journal|version> [flags]")
	_, _ = fmt.Fprintln(w, "  run      execute a prompt turn (delegates to running daemon or standalone)")
	_, _ = fmt.Fprintln(w, "  ps       inspect accounts, active servers, leases, and pending approvals")
	_, _ = fmt.Fprintln(w, "  tail     stream or follow activity envelopes from the runtime journal")
	_, _ = fmt.Fprintln(w, "  cancel   cancel active turn cross-process via daemon IPC (--turn, --socket, --home, --json)")
	_, _ = fmt.Fprintln(w, "  replay   replay committed activity envelopes from SQLite journal")
	_, _ = fmt.Fprintln(w, "  doctor   inspect runtime health or read-only wire drift (--check-wire, --json)")
	_, _ = fmt.Fprintln(w, "  account  manage isolated/native accounts (list, register, logout, quarantine)")
	_, _ = fmt.Fprintln(w, "  probe    probe account auth and quota status (--cached, --no-persist, --json)")
	_, _ = fmt.Fprintln(w, "  sync     one-way non-secret copy native -> home (--preview, --provider, --account, --native-dir, --force)")
	_, _ = fmt.Fprintln(w, "  daemon   serve owner-only local IPC control socket (--socket, --db, --home, --mode, --json)")
	_, _ = fmt.Fprintln(w, "  journal  maintenance commands: journal prune (--before-seq, --older-than, --keep-min-rows, --dry-run, --compact)")
	_, _ = fmt.Fprintln(w, "  version  print ianus-go runtime version")
}
