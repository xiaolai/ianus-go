package journal

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func seedImportAccount(t *testing.T, ctx context.Context, store *Store, baseDir, id, provider string) AccountRecord {
	t.Helper()
	acct, err := store.RegisterAccountTx(ctx, AccountRecord{
		AccountID:     id,
		Provider:      provider,
		IsolationMode: IsolationIsolated,
		ProfileDir:    filepath.Join(baseDir, "profiles", provider, id),
		AuthState:     AuthLoggedIn,
	}, nil)
	if err != nil {
		t.Fatalf("RegisterAccountTx(%s): %v", id, err)
	}
	return acct
}

func TestImportCheckpointsCRUDAndScope(t *testing.T) {
	ctx := context.Background()
	store, dbPath, clk := openTestStore(t, Options{})
	baseDir := filepath.Dir(dbPath)

	a1 := seedImportAccount(t, ctx, store, baseDir, "codex-1", "codex")
	a2 := seedImportAccount(t, ctx, store, baseDir, "codex-2", "codex")
	g1 := seedImportAccount(t, ctx, store, baseDir, "grok-1", "grok")

	// Missing lookup returns ErrNotFound.
	if _, err := store.GetImportCheckpoint(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetImportCheckpoint(missing) err = %v, want ErrNotFound", err)
	}
	if _, err := store.GetImportCheckpointByScope(ctx, "codex", a1.AccountID, "sha256:src1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetImportCheckpointByScope(missing) err = %v, want ErrNotFound", err)
	}

	// Input validation.
	if _, err := store.UpsertImportCheckpoint(ctx, ImportCheckpointRecord{
		CheckpointID:   "bad-neg",
		Provider:       "codex",
		AccountID:      a1.AccountID,
		SourcePathHash: "sha256:src1",
		ItemsImported:  -1,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative items_imported err = %v, want ErrInvalidInput", err)
	}
	if _, err := store.DeleteImportCheckpointsByScope(ctx, ImportCheckpointFilter{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty delete scope err = %v, want ErrInvalidInput", err)
	}
	if err := store.DeleteImportCheckpoint(ctx, ""); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("empty delete id err = %v, want ErrInvalidInput", err)
	}

	// Insert and update same scope.
	t0 := clk.Now().UnixNano()
	cp1, err := store.UpsertImportCheckpoint(ctx, ImportCheckpointRecord{ //nolint:gosec // G101: non-secret test cursor path
		CheckpointID:   "cp-1",
		Provider:       "codex",
		AccountID:      a1.AccountID,
		SourcePathHash: "sha256:src1",
		CursorToken:    "rel/a.json",
		ItemsImported:  1,
		LastDigest:     "sha256:aaa",
	})
	if err != nil {
		t.Fatalf("UpsertImportCheckpoint insert: %v", err)
	}
	if cp1.UpdatedAt != t0 {
		t.Fatalf("UpdatedAt = %d, want %d", cp1.UpdatedAt, t0)
	}

	clk.Advance(time.Second)
	cp1Updated, err := store.UpsertImportCheckpoint(ctx, ImportCheckpointRecord{ //nolint:gosec // G101: non-secret test cursor path
		CheckpointID:   "cp-1",
		Provider:       "codex",
		AccountID:      a1.AccountID,
		SourcePathHash: "sha256:src1",
		CursorToken:    "rel/a.json",
		ItemsImported:  2,
		LastDigest:     "sha256:bbb",
	})
	if err != nil {
		t.Fatalf("UpsertImportCheckpoint update: %v", err)
	}
	if cp1Updated.ItemsImported != 2 || cp1Updated.LastDigest != "sha256:bbb" || cp1Updated.UpdatedAt <= t0 {
		t.Fatalf("unexpected updated checkpoint: %+v", cp1Updated)
	}

	// Scope mismatch on existing checkpoint_id must fail closed with ErrConflict.
	if _, err := store.UpsertImportCheckpoint(ctx, ImportCheckpointRecord{
		CheckpointID:   "cp-1",
		Provider:       "codex",
		AccountID:      a2.AccountID,
		SourcePathHash: "sha256:src1",
		LastDigest:     "sha256:ccc",
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("cross-account overwrite err = %v, want ErrConflict", err)
	}

	gotScope, err := store.GetImportCheckpointByScope(ctx, "codex", a1.AccountID, "sha256:src1")
	if err != nil || gotScope.CheckpointID != "cp-1" || gotScope.LastDigest != "sha256:bbb" {
		t.Fatalf("GetImportCheckpointByScope = (%+v, %v)", gotScope, err)
	}

	// Insert additional checkpoints for listing and ambiguity check.
	for _, rec := range []ImportCheckpointRecord{
		{CheckpointID: "cp-2", Provider: "codex", AccountID: a1.AccountID, SourcePathHash: "sha256:src1", LastDigest: "sha256:222"},
		{CheckpointID: "cp-3", Provider: "codex", AccountID: a2.AccountID, SourcePathHash: "sha256:src2", LastDigest: "sha256:333"},
		{CheckpointID: "cp-4", Provider: "grok", AccountID: g1.AccountID, SourcePathHash: "sha256:src3", LastDigest: "sha256:444"},
	} {
		if _, err := store.UpsertImportCheckpoint(ctx, rec); err != nil {
			t.Fatalf("UpsertImportCheckpoint(%s): %v", rec.CheckpointID, err)
		}
	}

	// Ambiguous scope fails closed.
	if _, err := store.GetImportCheckpointByScope(ctx, "codex", a1.AccountID, "sha256:src1"); !errors.Is(err, ErrConflict) {
		t.Fatalf("ambiguous scope err = %v, want ErrConflict", err)
	}

	// Filtered listings.
	all, err := store.ListImportCheckpoints(ctx, ImportCheckpointFilter{})
	if err != nil || len(all) != 4 {
		t.Fatalf("ListImportCheckpoints(all) = (%d, %v), want 4", len(all), err)
	}
	codexA1, err := store.ListImportCheckpoints(ctx, ImportCheckpointFilter{Provider: "codex", AccountID: a1.AccountID})
	if err != nil || len(codexA1) != 2 || codexA1[0].CheckpointID != "cp-1" || codexA1[1].CheckpointID != "cp-2" {
		t.Fatalf("ListImportCheckpoints(codex, a1) = (%+v, %v)", codexA1, err)
	}

	// Delete single and delete by scope.
	if err := store.DeleteImportCheckpoint(ctx, "cp-4"); err != nil {
		t.Fatalf("DeleteImportCheckpoint(cp-4): %v", err)
	}
	if err := store.DeleteImportCheckpoint(ctx, "cp-4"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second DeleteImportCheckpoint(cp-4) err = %v, want ErrNotFound", err)
	}
	deleted, err := store.DeleteImportCheckpointsByScope(ctx, ImportCheckpointFilter{Provider: "codex", AccountID: a1.AccountID})
	if err != nil || deleted != 2 {
		t.Fatalf("DeleteImportCheckpointsByScope = (%d, %v), want 2", deleted, err)
	}
	rem, err := store.ListImportCheckpoints(ctx, ImportCheckpointFilter{})
	if err != nil || len(rem) != 1 || rem[0].CheckpointID != "cp-3" {
		t.Fatalf("remaining checkpoints = (%+v, %v), want [cp-3]", rem, err)
	}
}

func TestImportCheckpointsConcurrentUpsert(t *testing.T) {
	ctx := context.Background()
	store, dbPath, _ := openTestStore(t, Options{})
	acct := seedImportAccount(t, ctx, store, filepath.Dir(dbPath), "acct-conc", "codex")

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := store.UpsertImportCheckpoint(ctx, ImportCheckpointRecord{
				CheckpointID:   fmt.Sprintf("cp-c-%02d", idx),
				Provider:       "codex",
				AccountID:      acct.AccountID,
				SourcePathHash: fmt.Sprintf("sha256:s%02d", idx),
				ItemsImported:  1,
				LastDigest:     fmt.Sprintf("sha256:d%02d", idx),
			})
			if err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent UpsertImportCheckpoint: %v", err)
	}
	list, err := store.ListImportCheckpoints(ctx, ImportCheckpointFilter{AccountID: acct.AccountID})
	if err != nil || len(list) != 16 {
		t.Fatalf("concurrent count = (%d, %v), want 16", len(list), err)
	}
}
