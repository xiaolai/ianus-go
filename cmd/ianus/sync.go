package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	ianussync "github.com/xiaolai/ianus-go/pkg/sync"
)

func cmdSync(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("sync", flag.ContinueOnError)
	fs.Usage = func() {
		_, _ = fmt.Fprintln(fs.Output(), "usage: ianus sync [--preview] --provider <p> --account <id> [--native-dir <dir>] [--force] [--home <dir>] [--db <path>] [--json]")
		_, _ = fmt.Fprintln(fs.Output(), "one-way non-secret copy: native -> <home>/engines/<provider>/<account_id>/")
		_, _ = fmt.Fprintln(fs.Output(), `note: activity.kvSecretRe matches "session_id:", so allowlisted files containing literal "session_id": "..." fail closed as deny/secret_canary.`)
		fs.PrintDefaults()
	}
	preview := fs.Bool("preview", false, "inspect changes strictly read-only (zero DB creation, zero destination writes)")
	providerFlag := fs.String("provider", "", "provider: codex|agy|grok|claude|gemini")
	acctID := fs.String("account", "", "account ID")
	nativeDir := fs.String("native-dir", "", "source native vendor directory override")
	force := fs.Bool("force", false, "overwrite conflicting destination files")
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	dbFlag := fs.String("db", "", "SQLite journal path override (default <home>/runtime.db)")
	asJSON := fs.Bool("json", false, "emit JSON output")

	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("sync accepts no positional arguments")}
	}
	p := account.Provider(strings.TrimSpace(*providerFlag))
	if !p.Valid() {
		return &exitCodeError{code: 2, err: fmt.Errorf("unsupported provider %q (expected codex|agy|grok|claude|gemini)", *providerFlag)}
	}
	accountID := strings.TrimSpace(*acctID)
	if accountID == "" {
		return &exitCodeError{code: 2, err: fmt.Errorf("sync requires --account <id>")}
	}

	resolvedHome, err := resolveRuntimeHome(*home)
	if err != nil {
		return err
	}
	dbPath := strings.TrimSpace(*dbFlag)
	if dbPath == "" {
		dbPath = filepath.Join(resolvedHome, "runtime.db")
	}
	srcDir := strings.TrimSpace(*nativeDir)
	if srcDir == "" {
		srcDir, err = runtime.DefaultNativeDir(p)
		if err != nil {
			return err
		}
	}

	req := ianussync.Request{
		Provider:  p,
		AccountID: accountID,
		NativeDir: srcDir,
		HomeRoot:  resolvedHome,
		Force:     *force,
	}

	if *preview {
		return runSyncPreview(ctx, resolvedHome, dbPath, req, *asJSON, stdout)
	}
	return runSyncExecute(ctx, resolvedHome, dbPath, req, *asJSON, stdout)
}

func runSyncPreview(ctx context.Context, home, dbPath string, req ianussync.Request, asJSON bool, stdout io.Writer) error {
	var (
		plan ianussync.Plan
		err  error
	)
	if _, statErr := os.Stat(dbPath); statErr != nil {
		if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		plan, err = ianussync.Preview(ctx, req)
	} else {
		cfg := runtime.DefaultConfig()
		cfg.HomeDir = home
		cfg.DBPath = dbPath
		cfg.ReadOnly = true
		cfg.SkipStartupReconcile = true
		rt, oErr := runtime.Open(ctx, cfg)
		if oErr != nil {
			return oErr
		}
		defer closeRuntime(ctx, rt)
		plan, err = rt.PreviewSync(ctx, req)
	}
	if err != nil {
		return err
	}
	if asJSON {
		return writeJSON(stdout, plan)
	}
	_, _ = fmt.Fprintf(stdout, "preview provider=%s account=%s to_copy=%d to_update=%d skipped=%d denied=%d conflicts=%d dest=%s\n",
		plan.Provider, plan.AccountID, plan.ToCopy, plan.ToUpdate, plan.Skipped, plan.Denied, plan.Conflicts, plan.DestRoot)
	printSyncItemsTable(stdout, plan.Items)
	return nil
}

func runSyncExecute(ctx context.Context, home, dbPath string, req ianussync.Request, asJSON bool, stdout io.Writer) error {
	// Preflight read-only validation BEFORE opening/creating runtime.db.
	plan, pErr := ianussync.Preview(ctx, req)
	if pErr != nil {
		return pErr
	}
	if plan.Conflicts > 0 && !req.Force {
		if _, statErr := os.Stat(dbPath); errors.Is(statErr, os.ErrNotExist) {
			res := conflictResultFromPlan(plan)
			if err := writeSyncResult(stdout, res, asJSON); err != nil {
				return err
			}
			return &exitCodeError{code: 1, err: fmt.Errorf("%w: %d conflicting destination file(s)", ianussync.ErrConflict, plan.Conflicts)}
		}
	}

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.DBPath = dbPath
	cfg.SkipStartupReconcile = true
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	res, err := rt.SyncFromNative(ctx, req)
	if res.Provider != "" {
		if wErr := writeSyncResult(stdout, res, asJSON); wErr != nil {
			return wErr
		}
	}
	if err != nil {
		if errors.Is(err, ianussync.ErrConflict) {
			return &exitCodeError{code: 1, err: err}
		}
		return err
	}
	return nil
}

func conflictResultFromPlan(plan ianussync.Plan) ianussync.Result {
	return ianussync.Result{
		Provider:  plan.Provider,
		AccountID: plan.AccountID,
		SourceDir: plan.SourceDir,
		DestRoot:  plan.DestRoot,
		Skipped:   plan.Skipped,
		Denied:    plan.Denied,
		Conflicts: plan.Conflicts,
		Items:     plan.Items,
	}
}

func writeSyncResult(stdout io.Writer, res ianussync.Result, asJSON bool) error {
	if asJSON {
		return writeJSON(stdout, res)
	}
	_, _ = fmt.Fprintf(stdout, "sync provider=%s account=%s copied=%d updated=%d skipped=%d denied=%d conflicts=%d dest=%s\n",
		res.Provider, res.AccountID, res.Copied, res.Updated, res.Skipped, res.Denied, res.Conflicts, res.DestRoot)
	printSyncItemsTable(stdout, res.Items)
	return nil
}

func printSyncItemsTable(w io.Writer, items []ianussync.Item) {
	if len(items) == 0 {
		return
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ACTION\tREASON\tPATH\tDETAIL")
	for _, it := range items {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", it.Action, it.Reason, it.RelPath, it.Detail)
	}
	_ = tw.Flush()
}
