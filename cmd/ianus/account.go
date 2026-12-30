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
	"github.com/xiaolai/ianus-go/pkg/state"
)

func cmdAccount(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printAccountUsage(stderr)
		return &exitCodeError{code: 2, err: fmt.Errorf("account requires a subcommand (list|register|logout|quarantine)")}
	}
	sub, rest := args[0], args[1:] //nolint:gosec // G602: len(args) > 0 checked above.
	switch sub {
	case "list":
		return cmdAccountList(ctx, rest, stdout, stderr)
	case "register":
		return cmdAccountRegister(ctx, rest, stdout, stderr)
	case "logout":
		return cmdAccountLogout(ctx, rest, stdout, stderr)
	case "quarantine":
		return cmdAccountQuarantine(ctx, rest, stdout, stderr)
	case "-h", "--help", "help":
		printAccountUsage(stdout)
		return nil
	default:
		printAccountUsage(stderr)
		return &exitCodeError{code: 2, err: fmt.Errorf("unknown account subcommand %q", sub)}
	}
}

func printAccountUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: ianus account <list|register|logout|quarantine> [flags]")
}

func openAccountRuntime(ctx context.Context, home string, readOnly bool) (*runtime.Runtime, error) {
	resolvedHome, err := resolveRuntimeHome(home)
	if err != nil {
		return nil, err
	}
	cfg := runtime.DefaultConfig()
	cfg.HomeDir = resolvedHome
	cfg.ReadOnly = readOnly
	cfg.SkipStartupReconcile = readOnly
	return runtime.Open(ctx, cfg)
}

func cmdAccountList(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("account list", flag.ContinueOnError)
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	providerFlag := fs.String("provider", "", "filter provider: codex|agy|grok|claude")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("account list accepts no positional arguments")}
	}
	var provider account.Provider
	if strings.TrimSpace(*providerFlag) != "" {
		provider = account.Provider(strings.TrimSpace(*providerFlag))
		if !provider.Valid() {
			return &exitCodeError{code: 2, err: fmt.Errorf("unsupported provider %q (expected codex|agy|grok|claude)", *providerFlag)}
		}
	}

	resolvedHome, err := resolveRuntimeHome(*home)
	if err != nil {
		return err
	}
	dbPath := filepath.Join(resolvedHome, "runtime.db")
	var accts []account.Account
	if _, statErr := os.Stat(dbPath); statErr != nil {
		if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		accts = []account.Account{}
	} else {
		rt, err := openAccountRuntime(ctx, resolvedHome, true)
		if err != nil {
			return err
		}
		defer closeRuntime(ctx, rt)
		accts, err = rt.ListAccounts(ctx, provider)
		if err != nil {
			return err
		}
		if accts == nil {
			accts = []account.Account{}
		}
	}

	if *asJSON {
		return writeJSON(stdout, accts)
	}
	printAccountsTable(stdout, accts)
	return nil
}

func cmdAccountRegister(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("account register", flag.ContinueOnError)
	id := fs.String("id", "", "account ID")
	providerFlag := fs.String("provider", "", "provider: codex|agy|grok|claude")
	modeFlag := fs.String("mode", "isolated", "isolation mode: isolated|native")
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("account register accepts no positional arguments")}
	}
	acctID := strings.TrimSpace(*id)
	if acctID == "" {
		return &exitCodeError{code: 2, err: fmt.Errorf("account register requires --id <id>")}
	}
	provider := account.Provider(strings.TrimSpace(*providerFlag))
	if !provider.Valid() {
		return &exitCodeError{code: 2, err: fmt.Errorf("unsupported provider %q (expected codex|agy|grok|claude)", *providerFlag)}
	}
	var mode state.IsolationMode
	switch strings.TrimSpace(*modeFlag) {
	case "isolated":
		mode = state.IsolationIsolated
	case "native":
		mode = state.IsolationNative
	default:
		return &exitCodeError{code: 2, err: fmt.Errorf("invalid mode %q (expected isolated|native)", *modeFlag)}
	}

	rt, err := openAccountRuntime(ctx, *home, false)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	acct, err := rt.RegisterAccount(ctx, runtime.RegisterAccountRequest{
		RegisterRequest: account.RegisterRequest{
			AccountID: acctID,
			Provider:  provider,
			Mode:      mode,
			AuthState: state.AuthUnknown,
		},
	})
	if err != nil {
		return err
	}
	if *asJSON {
		return writeJSON(stdout, acct)
	}
	printAccountsTable(stdout, []account.Account{acct})
	return nil
}

func cmdAccountLogout(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("account logout", flag.ContinueOnError)
	id := fs.String("id", "", "account ID")
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("account logout accepts no positional arguments")}
	}
	acctID := strings.TrimSpace(*id)
	if acctID == "" {
		return &exitCodeError{code: 2, err: fmt.Errorf("account logout requires --id <id>")}
	}

	rt, err := openAccountRuntime(ctx, *home, false)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	acct, fenced, err := rt.LogoutAccount(ctx, acctID)
	if err != nil {
		return err
	}
	return writeAccountMutationOutput(stdout, acct, fenced, *asJSON)
}

func cmdAccountQuarantine(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("account quarantine", flag.ContinueOnError)
	id := fs.String("id", "", "account ID")
	reason := fs.String("reason", "", "quarantine reason note")
	home := fs.String("home", "", "runtime home directory (default $HOME/.codices)")
	asJSON := fs.Bool("json", false, "emit JSON output")
	if helped, err := parseFlags(fs, args, stdout, stderr); err != nil || helped {
		return err
	}
	if fs.NArg() != 0 {
		return &exitCodeError{code: 2, err: fmt.Errorf("account quarantine accepts no positional arguments")}
	}
	acctID := strings.TrimSpace(*id)
	if acctID == "" {
		return &exitCodeError{code: 2, err: fmt.Errorf("account quarantine requires --id <id>")}
	}

	rt, err := openAccountRuntime(ctx, *home, false)
	if err != nil {
		return err
	}
	defer closeRuntime(ctx, rt)

	acct, fenced, err := rt.QuarantineAccount(ctx, acctID, strings.TrimSpace(*reason))
	if err != nil {
		return err
	}
	return writeAccountMutationOutput(stdout, acct, fenced, *asJSON)
}

func writeAccountMutationOutput(w io.Writer, acct account.Account, fenced int, asJSON bool) error {
	if asJSON {
		return writeJSON(w, struct {
			Account        account.Account `json:"account"`
			FencedSessions int             `json:"fenced_sessions"`
		}{
			Account:        acct,
			FencedSessions: fenced,
		})
	}
	_, err := fmt.Fprintf(w, "account=%s provider=%s mode=%s gen=%d auth=%s quarantined=%t fenced_sessions=%d\n",
		acct.AccountID, acct.Provider, acct.Mode.String(), acct.Generation, acct.AuthState.String(), acct.Quarantined, fenced)
	return err
}

func printAccountsTable(w io.Writer, accts []account.Account) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ACCOUNT\tPROVIDER\tMODE\tGEN\tAUTH\tQUARANTINED\tPROFILE")
	for _, a := range accts {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%t\t%s\n",
			a.AccountID, a.Provider, a.Mode.String(), a.Generation, a.AuthState.String(), a.Quarantined, a.ProfileDir)
	}
	_ = tw.Flush()
}
