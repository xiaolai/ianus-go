package sync

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/xiaolai/ianus-go/pkg/activity"
)

func TestPublishReplaceWithBackupAndRestore(t *testing.T) {
	dir := t.TempDir()
	destPath := filepath.Join(dir, "dest.txt")
	tmpPath := filepath.Join(dir, "stage.tmp")

	orig := []byte("original-content\n")
	origDigest := DigestBytes(orig)
	if err := os.WriteFile(destPath, orig, 0o600); err != nil {
		t.Fatalf("write dest: %v", err)
	}
	if err := os.WriteFile(tmpPath, []byte("new-content\n"), 0o600); err != nil {
		t.Fatalf("write stage: %v", err)
	}

	// 1. Digest mismatch leaves destPath untouched and cleans up backup link.
	err := publishReplaceWithBackup(tmpPath, destPath, "sha256:wrong", func(string) error { return nil })
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("digest mismatch err = %v, want ErrConflict", err)
	}
	if got, rErr := os.ReadFile(destPath); rErr != nil || string(got) != string(orig) { //nolint:gosec // G304: test temp dir path
		t.Fatalf("dest modified after conflict: (%q, %v)", got, rErr)
	}

	// 2. Destination replaced before link (with same content) succeeds cleanly.
	otherPath := filepath.Join(dir, "other.txt")
	if err := os.WriteFile(otherPath, orig, 0o600); err != nil {
		t.Fatalf("write other: %v", err)
	}
	if err := publishReplaceWithBackup(tmpPath, destPath, origDigest, func(p string) error {
		return os.Rename(otherPath, p)
	}); err != nil {
		t.Fatalf("expected clean replace, got %v", err)
	}
	if got, rErr := os.ReadFile(destPath); rErr != nil || string(got) != "new-content\n" { //nolint:gosec // G304: test temp dir path
		t.Fatalf("dest after replace = (%q, %v)", got, rErr)
	}

	// 3. Missing destination returns ErrConflict cleanly.
	missingTarget := filepath.Join(dir, "disappeared.txt")
	if err := os.WriteFile(tmpPath, []byte("v2\n"), 0o600); err != nil {
		t.Fatalf("write stage: %v", err)
	}
	if err := publishReplaceWithBackup(tmpPath, missingTarget, origDigest, func(string) error { return nil }); !errors.Is(err, ErrConflict) {
		t.Fatalf("missing dest err = %v, want ErrConflict", err)
	}

	// 4. restoreBackupIfDisplaced restores missing destPath and preserves existing destPath.
	backup := filepath.Join(dir, ".ianus-backup-test.tmp")
	if err := os.WriteFile(backup, []byte("backup-data\n"), 0o600); err != nil {
		t.Fatalf("write backup: %v", err)
	}
	missingDest := filepath.Join(dir, "missing.txt")
	if err := restoreBackupIfDisplaced(backup, missingDest); err != nil {
		t.Fatalf("restore missing dest: %v", err)
	}
	if got, rErr := os.ReadFile(missingDest); rErr != nil || string(got) != "backup-data\n" { //nolint:gosec // G304: test temp dir path
		t.Fatalf("restored dest = (%q, %v)", got, rErr)
	}
	otherBackup := filepath.Join(dir, ".ianus-backup-other.tmp")
	if err := os.WriteFile(otherBackup, []byte("different-backup\n"), 0o600); err != nil {
		t.Fatalf("write otherBackup: %v", err)
	}
	if err := restoreBackupIfDisplaced(otherBackup, missingDest); err != nil {
		t.Fatalf("restore existing dest: %v", err)
	}
	if got, rErr := os.ReadFile(missingDest); rErr != nil || string(got) != "backup-data\n" { //nolint:gosec // G304: test temp dir path
		t.Fatalf("existing dest overwritten: (%q, %v)", got, rErr)
	}

	// 5. Concurrent in-place mutation between os.SameFile and osRename retains
	// backupPath with the concurrent writer's bytes and returns ErrConflict
	// without restoring over destPath.
	origMut := []byte("original-v5\n")
	mutated := []byte("concurrent-writer-bytes\n")
	destMut := filepath.Join(dir, "dest-mut.txt")
	if err := os.WriteFile(destMut, origMut, 0o600); err != nil {
		t.Fatalf("write destMut: %v", err)
	}
	if err := os.WriteFile(tmpPath, []byte("new-v5\n"), 0o600); err != nil {
		t.Fatalf("write stage v5: %v", err)
	}
	savedRename := osRename
	t.Cleanup(func() { osRename = savedRename })
	osRename = func(src, dst string) error {
		f, oErr := os.OpenFile(dst, os.O_WRONLY|os.O_TRUNC, 0o600) //nolint:gosec // G304: test temp dir path
		if oErr != nil {
			return oErr
		}
		if _, wErr := f.Write(mutated); wErr != nil {
			_ = f.Close()
			return wErr
		}
		if cErr := f.Close(); cErr != nil {
			return cErr
		}
		return savedRename(src, dst)
	}
	err = publishReplaceWithBackup(tmpPath, destMut, DigestBytes(origMut), func(string) error { return nil })
	osRename = savedRename
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("post-rename mutation err = %v, want ErrConflict", err)
	}
	backups, gErr := filepath.Glob(filepath.Join(dir, ".ianus-backup-*.tmp"))
	if gErr != nil {
		t.Fatalf("glob backups: %v", gErr)
	}
	var foundMutated bool
	for _, bp := range backups {
		if b, rErr := os.ReadFile(bp); rErr == nil && string(b) == string(mutated) { //nolint:gosec // G304: test temp dir path
			foundMutated = true
			break
		}
	}
	if !foundMutated {
		t.Fatalf("expected retained backup containing %q, backups=%v err=%v", mutated, backups, err)
	}
	if got, rErr := os.ReadFile(destMut); rErr != nil || string(got) != "new-v5\n" { //nolint:gosec // G304: test temp dir path
		t.Fatalf("destMut = (%q, %v), want %q (must not restore backup over dest)", got, rErr, "new-v5\n")
	}
}

func TestPolicyAndAtomicHelpers(t *testing.T) {
	if !shouldEnterDir("codex", "") || !shouldEnterDir("codex", ".") {
		t.Fatal("root dir must always be entered")
	}
	if shouldEnterDir("unknown", "sessions") {
		t.Fatal("unknown provider should not enter dir")
	}
	if !shouldEnterDir("agy", "antigravity-cli") {
		t.Fatal("ancestor of allowlisted file should be entered")
	}
	if shouldEnterDir("codex", "secrets") {
		t.Fatal("secret dir must not be entered")
	}

	ok, _, _ := ScanContent([]byte("hello\tworld\n"), nil)
	if !ok {
		t.Fatal("ScanContent with nil redactor and tabs/newlines should pass")
	}

	dir := t.TempDir()
	sub := filepath.Join(dir, "tighten")
	if err := os.Mkdir(sub, 0o755); err != nil { //nolint:gosec // G301: intentional loose perm for tightening test
		t.Fatalf("mkdir: %v", err)
	}
	if err := ensureDirNoFollow(sub, true); err != nil {
		t.Fatalf("ensureDirNoFollow: %v", err)
	}
	if runtime.GOOS != "windows" {
		if fi, err := os.Stat(sub); err != nil || fi.Mode().Perm() != 0o700 {
			t.Fatalf("perm = %v (err=%v), want 0700", fi.Mode().Perm(), err)
		}
	}

	// atomicWriteNoFollow detects staged digest mismatch.
	dest := filepath.Join(sub, "file.txt")
	if err := atomicWriteNoFollow(dest, []byte("abc"), "sha256:bad", false, "", false); err == nil {
		t.Fatal("expected staged digest mismatch error")
	}

	// Non-regular destination rejected by hashRegularNoFollow.
	subDir := filepath.Join(sub, "adir")
	if err := os.Mkdir(subDir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	_, exists, nonReg, err := hashRegularNoFollow(subDir)
	if err != nil || !exists || !nonReg {
		t.Fatalf("hashRegularNoFollow(dir) = (%v, %v, %v)", exists, nonReg, err)
	}
	_, _, _, nonRegRead, err := readRegularNoFollow(subDir, 1024)
	if err != nil || !nonRegRead {
		t.Fatalf("readRegularNoFollow(dir) = (%v, %v)", nonRegRead, err)
	}

	// Non-regular lock path and loose lock perm tightened.
	lockHome := t.TempDir()
	runDir := filepath.Join(lockHome, "run")
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		t.Fatalf("mkdir runDir: %v", err)
	}
	lp := syncLockPath(lockHome, "codex", "a1")
	if err := os.WriteFile(lp, nil, 0o644); err != nil { //nolint:gosec // G306: intentional loose perm for tightening test
		t.Fatalf("write loose lock: %v", err)
	}
	unlock, err := acquireSyncLock(t.Context(), lockHome, "codex", "a1")
	if err != nil {
		t.Fatalf("acquireSyncLock: %v", err)
	}
	unlock()
	if runtime.GOOS != "windows" {
		if fi, err := os.Stat(lp); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("lock perm = %v (err=%v), want 0600", fi.Mode().Perm(), err)
		}
	}

	// Non-regular lock path (directory) must fail.
	lpDir := syncLockPath(lockHome, "codex", "a2")
	if err := os.Mkdir(lpDir, 0o700); err != nil {
		t.Fatalf("mkdir lpDir: %v", err)
	}
	if _, err := acquireSyncLock(t.Context(), lockHome, "codex", "a2"); err == nil {
		t.Fatal("expected error for directory lock path")
	}

	// Literal "session_id" registered as secret must still deny.
	keySecretRed := activity.NewRedactor("session_id")
	if ok, reason, _ := ScanContent([]byte(`{"session_id":"sess-1"}`), keySecretRed); ok || reason != ReasonSecretCanary {
		t.Fatalf("registered key literal = (%v, %s), want denied", ok, reason)
	}

	// validateAndResolve rejects NUL paths and symlinked HomeRoot.
	if _, err := validateAndResolve(Request{Provider: "codex", AccountID: "a1", NativeDir: "a\x00b", HomeRoot: lockHome}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NUL nativeDir err = %v", err)
	}
	symHome := filepath.Join(dir, "sym-home")
	if runtime.GOOS != "windows" {
		if err := os.Symlink(lockHome, symHome); err == nil {
			if _, err := validateAndResolve(Request{Provider: "codex", AccountID: "a1", NativeDir: sub, HomeRoot: symHome}); !errors.Is(err, ErrSymlinkRefused) {
				t.Fatalf("symlink homeRoot err = %v", err)
			}
		}
	}
	if err := verifyDirNoFollow(filepath.Join(dir, "nonexistent")); err == nil {
		t.Fatal("expected error for nonexistent dir")
	}
}
