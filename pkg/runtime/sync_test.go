package runtime_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/runtime"
	ianussync "github.com/xiaolai/ianus-go/pkg/sync"
)

func TestRuntimePreviewAndSyncLifecycle(t *testing.T) {
	ctx := context.Background()
	home := filepath.Join(t.TempDir(), "ianus-home")
	native := filepath.Join(t.TempDir(), "native-codex")
	if err := os.MkdirAll(filepath.Join(native, "prompts"), 0o700); err != nil {
		t.Fatalf("mkdir native: %v", err)
	}
	if err := os.WriteFile(filepath.Join(native, "AGENTS.md"), []byte("# Safe rules\n"), 0o600); err != nil {
		t.Fatalf("write AGENTS.md: %v", err)
	}
	if err := os.WriteFile(filepath.Join(native, "config.json"), []byte(`{"session_id":"abc-123"}`), 0o600); err != nil {
		t.Fatalf("write config.json: %v", err)
	}

	cfg := runtime.DefaultConfig()
	cfg.HomeDir = home
	cfg.SkipStartupReconcile = true
	rt, err := runtime.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("runtime.Open: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	req := ianussync.Request{
		Provider:  account.ProviderCodex,
		AccountID: "acct-1",
		NativeDir: native,
	}

	// Preview must be read-only and flag literal session_id as secret_canary.
	plan, err := rt.PreviewSync(ctx, req)
	if err != nil {
		t.Fatalf("PreviewSync: %v", err)
	}
	if plan.ToCopy != 1 || plan.Denied != 1 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if _, err := os.Stat(plan.DestRoot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("PreviewSync created destination directory: %v", err)
	}

	// Real sync copies AGENTS.md, denies config.json due to kvSecretRe session_id rule.
	res, err := rt.SyncFromNative(ctx, req)
	if err != nil {
		t.Fatalf("SyncFromNative: %v", err)
	}
	if res.Copied != 1 || res.Denied != 1 {
		t.Fatalf("unexpected sync result: %+v", res)
	}

	// Second run is idempotent via import_checkpoints.
	res2, err := rt.SyncFromNative(ctx, req)
	if err != nil {
		t.Fatalf("SyncFromNative re-run: %v", err)
	}
	if res2.Copied != 0 || res2.Updated != 0 || res2.Skipped != 1 || res2.Denied != 1 {
		t.Fatalf("expected idempotent skip, got %+v", res2)
	}

	// Modify destination file to trigger conflict, then verify --force resolves it.
	destAgents := filepath.Join(res.DestRoot, "AGENTS.md")
	if err := os.WriteFile(destAgents, []byte("# Local edit\n"), 0o600); err != nil {
		t.Fatalf("modify dest AGENTS.md: %v", err)
	}
	if cRes, cErr := rt.SyncFromNative(ctx, req); !errors.Is(cErr, ianussync.ErrConflict) || cRes.Conflicts != 1 {
		t.Fatalf("expected ErrConflict with conflicts=1, got res=%+v err=%v", cRes, cErr)
	}
	req.Force = true
	fRes, err := rt.SyncFromNative(ctx, req)
	if err != nil || fRes.Updated != 1 {
		t.Fatalf("forced sync failed: res=%+v err=%v", fRes, err)
	}
	got, err := os.ReadFile(destAgents) //nolint:gosec // G304: test temp dir path
	if err != nil || string(got) != "# Safe rules\n" {
		t.Fatalf("dest content after force = %q err=%v", string(got), err)
	}

	// Read-only Runtime allows PreviewSync and refuses SyncFromNative.
	roCfg := runtime.DefaultConfig()
	roCfg.HomeDir = home
	roCfg.ReadOnly = true
	roCfg.SkipStartupReconcile = true
	roRT, err := runtime.Open(ctx, roCfg)
	if err != nil {
		t.Fatalf("runtime.Open ReadOnly: %v", err)
	}
	defer func() { _ = roRT.Close(ctx) }()

	if _, err := roRT.PreviewSync(ctx, ianussync.Request{Provider: account.ProviderCodex, AccountID: "acct-1", NativeDir: native}); err != nil {
		t.Fatalf("PreviewSync on read-only runtime failed: %v", err)
	}
	if _, err := roRT.SyncFromNative(ctx, ianussync.Request{Provider: account.ProviderCodex, AccountID: "acct-1", NativeDir: native}); !errors.Is(err, runtime.ErrReadOnlyJournal) {
		t.Fatalf("expected ErrReadOnlyJournal, got %v", err)
	}

	// Provider mismatch for an existing account fails closed before any write.
	if _, err := rt.SyncFromNative(ctx, ianussync.Request{Provider: account.ProviderClaude, AccountID: "acct-1", NativeDir: native}); !errors.Is(err, ianussync.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput on provider mismatch, got %v", err)
	}
}
