package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/xiaolai/ianus-go/pkg/journal"
)

func cmdJournal(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printJournalUsage(stderr)
		return &exitCodeError{code: 2, err: fmt.Errorf("journal requires a subcommand (prune)")}
	}
	sub, rest := args[0], args[1:] //nolint:gosec // G602: len(args) > 0 checked above.
	switch sub {
	case "prune":
		return cmdJournalPrune(ctx, rest, stdout, stderr)
	case "-h", "--help", "help":
		printJournalUsage(stdout)
		return nil
	default:
		printJournalUsage(stderr)
		return &exitCodeError{code: 2, err: fmt.Errorf("unknown journal subcommand %q", sub)}
	}
}

func printJournalUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: ianus journal <prune> [flags]")
}

func cmdJournalPrune(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("journal prune", flag.ContinueOnError)
	fs.Usage = func() {
		_, _ = fmt.Fprintln(fs.Output(), "usage: ianus journal prune [--before-seq N] [--older-than <dur>] [--keep-min-rows N] [--dry-run] [--compact] [--db <path>] [--home <dir>] [--json]")
		_, _ = fmt.Fprintln(fs.Output(), "prunes terminal activity rows while protecting active servers/sessions/turns/leases")
		fs.PrintDefaults()
	}
	beforeSeq := fs.Uint64("before-seq", 0, "prune rows with seq < N")
	olderThanStr := fs.String("older-than", "", "prune rows at or before now - duration (e.g. 24h, 720h)")
	keepMinRows := fs.Int("keep-min-rows", 0, "always retain the newest N activity rows")
	dryRun := fs.Bool("dry-run", false, "open strictly read-only and project deletions without mutating or creating the DB")
	compact := fs.Bool("compact", false, "checkpoint/truncate WAL and VACUUM after pruning (skipped when --dry-run)")
	dbFlag := fs.String("db", "", "SQLite journal path override (default <home>/runtime.db)")
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("journal prune accepts no positional arguments")}
	}
	var olderThan time.Duration
	if s := strings.TrimSpace(*olderThanStr); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			return &exitCodeError{code: 2, err: fmt.Errorf("invalid --older-than %q: %w", s, err)}
		}
		if d < 0 {
			return &exitCodeError{code: 2, err: fmt.Errorf("--older-than must be non-negative, got %s", d)}
		}
		olderThan = d
	}
	if *keepMinRows < 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("--keep-min-rows must be non-negative, got %d", *keepMinRows)}
	}

	dbPath := strings.TrimSpace(*dbFlag)
	if dbPath == "" {
		resolvedHome, err := resolveRuntimeHome(*home)
		if err != nil {
			return err
		}
		dbPath = filepath.Join(resolvedHome, "runtime.db")
	} else {
		var err error
		dbPath, err = filepath.Abs(filepath.Clean(dbPath))
		if err != nil {
			return err
		}
	}

	opts := journal.PruneOptions{
		BeforeSeq:   *beforeSeq,
		OlderThan:   olderThan,
		KeepMinRows: *keepMinRows,
		DryRun:      *dryRun,
	}
	var (
		store *journal.Store
		err   error
	)
	if *dryRun {
		store, err = journal.OpenReadOnly(dbPath, journal.Options{}) //nolint:contextcheck // journal.OpenReadOnly does not take a context
		if err != nil {
			return err
		}
	} else {
		if _, statErr := os.Stat(dbPath); statErr != nil {
			return statErr
		}
		store, err = journal.Open(dbPath, journal.Options{}) //nolint:contextcheck // journal.Open does not take a context
		if err != nil {
			return err
		}
	}
	defer func() { _ = store.Close() }()

	res, err := store.PruneActivities(ctx, opts)
	if err != nil {
		return err
	}
	compacted := false
	if *compact && !*dryRun {
		if err := store.Compact(ctx); err != nil {
			return err
		}
		compacted = true
	}

	out := struct {
		DryRun            bool   `json:"dry_run"`
		DBPath            string `json:"db_path"`
		ActivitiesDeleted int64  `json:"activities_deleted"`
		ProtectedRows     int64  `json:"protected_rows"`
		FirstRemainingSeq uint64 `json:"first_remaining_seq"`
		Compacted         bool   `json:"compacted"`
	}{
		DryRun:            *dryRun,
		DBPath:            dbPath,
		ActivitiesDeleted: res.ActivitiesDeleted,
		ProtectedRows:     res.ProtectedRows,
		FirstRemainingSeq: res.FirstRemainingSeq,
		Compacted:         compacted,
	}
	if *asJSON {
		return writeJSON(stdout, out)
	}
	_, _ = fmt.Fprintf(stdout, "dry_run=%t deleted=%d protected=%d first_remaining_seq=%d compacted=%t\n",
		out.DryRun, out.ActivitiesDeleted, out.ProtectedRows, out.FirstRemainingSeq, out.Compacted)
	return nil
}
