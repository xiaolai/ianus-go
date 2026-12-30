package sync_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	gosync "sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/sync"
)

type memCheckpoints struct {
	data    map[string]sync.Checkpoint
	saveErr error
	onGet   func(call int, id string)
	gets    int
}

func newMemCheckpoints() *memCheckpoints {
	return &memCheckpoints{data: make(map[string]sync.Checkpoint)}
}

func (m *memCheckpoints) GetCheckpoint(_ context.Context, id string) (sync.Checkpoint, bool, error) {
	m.gets++
	if m.onGet != nil {
		m.onGet(m.gets, id)
	}
	cp, ok := m.data[id]
	return cp, ok, nil
}

func (m *memCheckpoints) SaveCheckpoint(_ context.Context, cp sync.Checkpoint) error {
	if m.saveErr != nil {
		return m.saveErr
	}
	m.data[cp.CheckpointID] = cp
	return nil
}

func writeFile(t *testing.T, path, content string, perm os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), perm); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func findItem(t *testing.T, items []sync.Item, rel string) sync.Item {
	t.Helper()
	for _, it := range items {
		if it.RelPath == rel {
			return it
		}
	}
	t.Fatalf("item %q not found in %+v", rel, items)
	return sync.Item{}
}

func TestPreviewReadOnlyAndAllowDenyPolicy(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	nativeDir := filepath.Join(root, "native-codex")
	homeRoot := filepath.Join(root, "home")

	red := activity.NewRedactor("my-custom-opaque-secret-9988")

	writeFile(t, filepath.Join(nativeDir, "config.toml"), "model = \"gpt-5\"\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "sessions/2026/chat.jsonl"), "{\"event\":\"msg\",\"text\":\"hello world\"}\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "sessions/leaked_static.jsonl"), "{\"note\":\"sk-1234567890abcdef1234\"}\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "sessions/leaked_literal.jsonl"), "oops my-custom-opaque-secret-9988 here\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "sessions/leaked_header.md"), "-----BEGIN "+"OPENSSH PRIVATE KEY-----\nabc\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "sessions/auth_notes.md"), "should be denied by path token\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "sessions/api-key.txt"), "should be denied by hyphenated secret name\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "sessions/blob.bin"), "abc\x00def", 0o644)
	writeFile(t, filepath.Join(nativeDir, "auth.json"), "{\"access_token\":\"ya29.never-copy\"}\n", 0o600)
	writeFile(t, filepath.Join(nativeDir, "cache/tmp.dat"), "ignored\n", 0o644)

	plan, err := sync.Preview(ctx, sync.Request{
		Provider:  account.ProviderCodex,
		AccountID: "acct-1",
		NativeDir: nativeDir,
		HomeRoot:  homeRoot,
		Redactor:  red,
	})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if _, err := os.Stat(homeRoot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Preview must not create homeRoot, stat err = %v", err)
	}
	if plan.ToCopy != 2 {
		t.Fatalf("ToCopy = %d, want 2 (items=%+v)", plan.ToCopy, plan.Items)
	}
	if got := findItem(t, plan.Items, "config.toml"); got.Action != sync.ActionCopy {
		t.Fatalf("config.toml = %+v, want copy", got)
	}
	if got := findItem(t, plan.Items, "sessions/2026/chat.jsonl"); got.Action != sync.ActionCopy {
		t.Fatalf("chat.jsonl = %+v, want copy", got)
	}
	for _, secretRel := range []string{"auth.json", "sessions/auth_notes.md", "sessions/api-key.txt"} {
		if got := findItem(t, plan.Items, secretRel); got.Action != sync.ActionDeny || got.Reason != sync.ReasonSecretPath {
			t.Fatalf("%s = %+v, want deny/secret_path", secretRel, got)
		}
	}
	for _, canaryRel := range []string{"sessions/leaked_static.jsonl", "sessions/leaked_literal.jsonl", "sessions/leaked_header.md"} {
		if got := findItem(t, plan.Items, canaryRel); got.Action != sync.ActionDeny || got.Reason != sync.ReasonSecretCanary {
			t.Fatalf("%s = %+v, want deny/secret_canary", canaryRel, got)
		}
	}
	if got := findItem(t, plan.Items, "sessions/blob.bin"); got.Action != sync.ActionDeny || got.Reason != sync.ReasonBinaryOrOversize {
		t.Fatalf("blob.bin = %+v, want deny/binary_or_oversized", got)
	}
	if got := findItem(t, plan.Items, "cache"); got.Action != sync.ActionSkipPolicy {
		t.Fatalf("cache = %+v, want skip_policy", got)
	}
}

func TestSyncPermissionsIdempotenceUpdateAndConflicts(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	nativeDir := filepath.Join(root, "native-agy")
	homeRoot := filepath.Join(root, "ianus-home")
	cps := newMemCheckpoints()

	srcCfg := filepath.Join(nativeDir, "antigravity-cli/settings.json")
	writeFile(t, srcCfg, "{\n  \"theme\": \"light\"\n}\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "GEMINI.md"), "# Notes\nLine 2\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "oauth_creds.json"), "{\"refresh_token\":\"1//nope\"}\n", 0o600)

	req := sync.Request{
		Provider:    account.ProviderAgy,
		AccountID:   "agy-main",
		NativeDir:   nativeDir,
		HomeRoot:    homeRoot,
		Checkpoints: cps,
	}

	// First sync copies 2 non-secret files with 0o700 dirs and 0o600 files.
	res1, err := sync.Sync(ctx, req)
	if err != nil {
		t.Fatalf("Sync #1: %v", err)
	}
	if res1.Copied != 2 || res1.Updated != 0 || res1.Denied != 1 {
		t.Fatalf("Sync #1 counts = %+v", res1)
	}
	destCfg := filepath.Join(res1.DestRoot, "antigravity-cli/settings.json")
	if runtime.GOOS != "windows" {
		if fi, err := os.Stat(res1.DestRoot); err != nil || fi.Mode().Perm() != 0o700 {
			t.Fatalf("destRoot perm = %v (err=%v), want 0700", fi.Mode().Perm(), err)
		}
		if fi, err := os.Stat(filepath.Dir(destCfg)); err != nil || fi.Mode().Perm() != 0o700 {
			t.Fatalf("dest subdir perm = %v (err=%v), want 0700", fi.Mode().Perm(), err)
		}
		if fi, err := os.Stat(destCfg); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("dest file perm = %v (err=%v), want 0600", fi.Mode().Perm(), err)
		}
	}
	if _, err := os.Stat(filepath.Join(res1.DestRoot, "oauth_creds.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("secret file leaked into dest!")
	}
	if len(cps.data) != 2 {
		t.Fatalf("expected 2 checkpoints, got %d", len(cps.data))
	}

	// Second sync is idempotent (skip via checkpoint).
	res2, err := sync.Sync(ctx, req)
	if err != nil {
		t.Fatalf("Sync #2: %v", err)
	}
	if res2.Copied != 0 || res2.Updated != 0 || res2.Skipped != 2 {
		t.Fatalf("Sync #2 counts = %+v, want all skipped", res2)
	}
	if it := findItem(t, res2.Items, "GEMINI.md"); it.Reason != sync.ReasonCheckpointMatch {
		t.Fatalf("GEMINI.md reason = %s, want checkpoint_match", it.Reason)
	}

	// Source update cleanly fast-forwards when dest matches last checkpoint.
	writeFile(t, srcCfg, "{\n  \"theme\": \"dark\"\n}\n", 0o644)
	res3, err := sync.Sync(ctx, req)
	if err != nil {
		t.Fatalf("Sync #3: %v", err)
	}
	if res3.Updated != 1 || res3.Copied != 0 {
		t.Fatalf("Sync #3 counts = %+v, want Updated=1", res3)
	}
	gotBytes, err := os.ReadFile(destCfg) //nolint:gosec // G304: reading test file under t.TempDir()
	if err != nil || !strings.Contains(string(gotBytes), "\"dark\"") {
		t.Fatalf("destCfg after update = (%q, %v)", gotBytes, err)
	}

	// Destination modification triggers conflict and blocks ALL writes without Force.
	writeFile(t, destCfg, "{\n  \"theme\": \"manual-edit\"\n}\n", 0o600)
	writeFile(t, filepath.Join(nativeDir, "AGENTS.md"), "# New file\n", 0o644)
	res4, err := sync.Sync(ctx, req)
	if !errors.Is(err, sync.ErrConflict) {
		t.Fatalf("Sync #4 err = %v, want ErrConflict", err)
	}
	if res4.Conflicts != 1 || res4.Copied != 0 || res4.Updated != 0 {
		t.Fatalf("Sync #4 counts = %+v, want Conflicts=1 and zero writes", res4)
	}
	if _, statErr := os.Stat(filepath.Join(res4.DestRoot, "AGENTS.md")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("conflicted Sync must not write unrelated new files, stat err = %v", statErr)
	}

	// Force=true overwrites conflict and copies new file atomically.
	req.Force = true
	res5, err := sync.Sync(ctx, req)
	if err != nil {
		t.Fatalf("Sync #5 (Force): %v", err)
	}
	if res5.Updated != 1 || res5.Copied != 1 {
		t.Fatalf("Sync #5 counts = %+v, want Updated=1 Copied=1", res5)
	}
	gotBytes, err = os.ReadFile(destCfg) //nolint:gosec // G304: reading test file under t.TempDir()
	if err != nil || !strings.Contains(string(gotBytes), "\"dark\"") {
		t.Fatalf("destCfg after force = (%q, %v)", gotBytes, err)
	}
}

func TestSyncOverlapSymlinkOversizeAndNativeUnmodified(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	nativeDir := filepath.Join(root, "native")
	homeNested := filepath.Join(nativeDir, "nested-home")
	if err := os.MkdirAll(homeNested, 0o700); err != nil {
		t.Fatalf("mkdir nested: %v", err)
	}

	// Nesting/overlap rejection in both directions.
	if _, err := sync.Preview(ctx, sync.Request{
		Provider:  account.ProviderGrok,
		AccountID: "g1",
		NativeDir: nativeDir,
		HomeRoot:  homeNested,
	}); !errors.Is(err, sync.ErrPathOverlap) {
		t.Fatalf("nested homeRoot err = %v, want ErrPathOverlap", err)
	}
	if _, err := sync.Preview(ctx, sync.Request{
		Provider:  account.ProviderGrok,
		AccountID: "g1",
		NativeDir: homeNested,
		HomeRoot:  nativeDir,
	}); !errors.Is(err, sync.ErrPathOverlap) {
		t.Fatalf("nested nativeDir err = %v, want ErrPathOverlap", err)
	}

	// Symlink traversal refusal (native leaf and file inside allowlisted dir).
	outside := filepath.Join(root, "outside.txt")
	writeFile(t, outside, "secret outside", 0o600)
	nativeLink := filepath.Join(root, "native-link")
	if err := os.Symlink(nativeDir, nativeLink); err != nil {
		t.Fatalf("symlink native leaf: %v", err)
	}
	homeRoot := filepath.Join(root, "home")
	if _, err := sync.Preview(ctx, sync.Request{
		Provider:  account.ProviderGrok,
		AccountID: "g1",
		NativeDir: nativeLink,
		HomeRoot:  homeRoot,
	}); !errors.Is(err, sync.ErrSymlinkRefused) {
		t.Fatalf("native leaf symlink err = %v, want ErrSymlinkRefused", err)
	}

	writeFile(t, filepath.Join(nativeDir, "sessions/ok.md"), "ok", 0o644)
	if err := os.Symlink(outside, filepath.Join(nativeDir, "sessions/evil.md")); err != nil {
		t.Fatalf("symlink file: %v", err)
	}
	if _, err := sync.Sync(ctx, sync.Request{
		Provider:  account.ProviderGrok,
		AccountID: "g1",
		NativeDir: nativeDir,
		HomeRoot:  homeRoot,
	}); !errors.Is(err, sync.ErrSymlinkRefused) {
		t.Fatalf("allowlisted file symlink err = %v, want ErrSymlinkRefused", err)
	}
	_ = os.Remove(filepath.Join(nativeDir, "sessions/evil.md"))

	// Oversized file denied without failing sibling safe files, and Claude ignores .claude.json / settings.local.json.
	claudeNative := filepath.Join(root, "native-claude")
	writeFile(t, filepath.Join(claudeNative, "settings.json"), "{\"model\":\"sonnet\"}\n", 0o644)
	writeFile(t, filepath.Join(claudeNative, "settings.local.json"), "{\"env\":\"nope\"}\n", 0o644)
	writeFile(t, filepath.Join(claudeNative, ".claude.json"), "{\"oauthAccount\":\"nope\"}\n", 0o644)
	writeFile(t, filepath.Join(claudeNative, "plans/big.md"), strings.Repeat("a", 128), 0o644)

	res, err := sync.Sync(ctx, sync.Request{
		Provider:     account.ProviderClaude,
		AccountID:    "c1",
		NativeDir:    claudeNative,
		HomeRoot:     homeRoot,
		MaxFileBytes: 64,
	})
	if err != nil {
		t.Fatalf("claude Sync: %v", err)
	}
	if res.Copied != 1 {
		t.Fatalf("claude Copied = %d, want 1 (%+v)", res.Copied, res.Items)
	}
	if it := findItem(t, res.Items, "plans/big.md"); it.Action != sync.ActionDeny || it.Reason != sync.ReasonBinaryOrOversize {
		t.Fatalf("plans/big.md = %+v", it)
	}
	if it := findItem(t, res.Items, ".claude.json"); it.Action != sync.ActionSkipPolicy {
		t.Fatalf(".claude.json = %+v, want skip_policy", it)
	}
	if it := findItem(t, res.Items, "settings.local.json"); it.Action != sync.ActionSkipPolicy {
		t.Fatalf("settings.local.json = %+v, want skip_policy", it)
	}
	// Verify native dir received no temp files or mode changes.
	entries, err := os.ReadDir(claudeNative)
	if err != nil || len(entries) != 4 {
		t.Fatalf("native dir entries mutated: %d (err=%v)", len(entries), err)
	}
}

func assertNoStageFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir %s: %v", dir, err)
	}
	for _, de := range entries {
		if strings.HasPrefix(de.Name(), ".ianus-stage-") {
			t.Fatalf("leftover stage file in %s: %s", dir, de.Name())
		}
	}
}

func TestSyncConcurrentDestModifyAndCreateConflict(t *testing.T) {
	ctx := context.Background()

	t.Run("concurrent_modify", func(t *testing.T) {
		root := t.TempDir()
		nativeDir := filepath.Join(root, "native-codex")
		homeRoot := filepath.Join(root, "home")
		cps := newMemCheckpoints()

		writeFile(t, filepath.Join(nativeDir, "AGENTS.md"), "v1\n", 0o644)
		writeFile(t, filepath.Join(nativeDir, "config.toml"), "model = \"gpt-5\"\n", 0o644)

		req := sync.Request{
			Provider:    account.ProviderCodex,
			AccountID:   "acct-race-mod",
			NativeDir:   nativeDir,
			HomeRoot:    homeRoot,
			Checkpoints: cps,
		}
		res1, err := sync.Sync(ctx, req)
		if err != nil || res1.Copied != 2 {
			t.Fatalf("initial Sync = (%+v, %v)", res1, err)
		}

		// Update AGENTS.md so the plan schedules ActionUpdate (destExists=true).
		writeFile(t, filepath.Join(nativeDir, "AGENTS.md"), "v2-from-source\n", 0o644)
		destAgents := filepath.Join(res1.DestRoot, "AGENTS.md")
		cps.gets = 0
		cps.onGet = func(call int, _ string) {
			if call == 2 {
				writeFile(t, destAgents, "concurrent-dest-edit\n", 0o600)
			}
		}

		res2, err := sync.Sync(ctx, req)
		if !errors.Is(err, sync.ErrConflict) {
			t.Fatalf("concurrent modify err = %v, want ErrConflict", err)
		}
		if res2.Conflicts != 1 {
			t.Fatalf("concurrent modify conflicts = %d, want 1", res2.Conflicts)
		}
		got, rErr := os.ReadFile(destAgents) //nolint:gosec // G304: test temp dir path
		if rErr != nil || string(got) != "concurrent-dest-edit\n" {
			t.Fatalf("dest overwritten: got=%q err=%v", got, rErr)
		}
		assertNoStageFiles(t, res1.DestRoot)

		cps.onGet = nil
		req.Force = true
		res3, err := sync.Sync(ctx, req)
		if err != nil || res3.Updated != 1 {
			t.Fatalf("Force sync after conflict = (%+v, %v)", res3, err)
		}
	})

	t.Run("concurrent_create", func(t *testing.T) {
		root := t.TempDir()
		nativeDir := filepath.Join(root, "native-codex")
		homeRoot := filepath.Join(root, "home")
		cps := newMemCheckpoints()

		writeFile(t, filepath.Join(nativeDir, "AGENTS.md"), "from-source\n", 0o644)
		writeFile(t, filepath.Join(nativeDir, "config.toml"), "model = \"gpt-5\"\n", 0o644)
		destRoot := filepath.Join(homeRoot, "engines", string(account.ProviderCodex), "acct-race-new")
		destAgents := filepath.Join(destRoot, "AGENTS.md")

		cps.onGet = func(call int, _ string) {
			if call == 2 {
				writeFile(t, destAgents, "concurrently-created\n", 0o600)
			}
		}

		res, err := sync.Sync(ctx, sync.Request{
			Provider:    account.ProviderCodex,
			AccountID:   "acct-race-new",
			NativeDir:   nativeDir,
			HomeRoot:    homeRoot,
			Checkpoints: cps,
		})
		if !errors.Is(err, sync.ErrConflict) {
			t.Fatalf("concurrent create err = %v, want ErrConflict", err)
		}
		if res.Conflicts != 1 {
			t.Fatalf("concurrent create conflicts = %d, want 1", res.Conflicts)
		}
		got, rErr := os.ReadFile(destAgents) //nolint:gosec // G304: test temp dir path
		if rErr != nil || string(got) != "concurrently-created\n" {
			t.Fatalf("concurrently created dest overwritten: got=%q err=%v", got, rErr)
		}
		assertNoStageFiles(t, destRoot)
	})
}

func TestSyncProviderGeminiAllowlist(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	nativeDir := filepath.Join(root, "native-gemini")
	homeRoot := filepath.Join(root, "home")

	writeFile(t, filepath.Join(nativeDir, "settings.json"), "{\"theme\":\"dark\"}\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "GEMINI.md"), "# Gemini notes\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "skills/review.md"), "# Skill\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "commands/run.md"), "# Cmd\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "oauth_creds.json"), "{\"refresh_token\":\"1//nope\"}\n", 0o600)
	writeFile(t, filepath.Join(nativeDir, "auth.json"), "{\"token\":\"nope\"}\n", 0o600)
	writeFile(t, filepath.Join(nativeDir, "cache/tmp.dat"), "ignored\n", 0o644)

	res, err := sync.Sync(ctx, sync.Request{
		Provider:  account.ProviderGemini,
		AccountID: "gem-1",
		NativeDir: nativeDir,
		HomeRoot:  homeRoot,
	})
	if err != nil {
		t.Fatalf("gemini Sync: %v", err)
	}
	if res.Copied != 4 || res.Denied != 2 {
		t.Fatalf("gemini Sync counts = %+v, want Copied=4 Denied=2", res)
	}
	for _, rel := range []string{"settings.json", "GEMINI.md", "skills/review.md", "commands/run.md"} {
		if it := findItem(t, res.Items, rel); it.Action != sync.ActionCopy {
			t.Fatalf("%s = %+v, want copy", rel, it)
		}
		if _, err := os.Stat(filepath.Join(res.DestRoot, filepath.FromSlash(rel))); err != nil {
			t.Fatalf("expected %s copied to dest: %v", rel, err)
		}
	}
	for _, secretRel := range []string{"oauth_creds.json", "auth.json"} {
		if it := findItem(t, res.Items, secretRel); it.Action != sync.ActionDeny || it.Reason != sync.ReasonSecretPath {
			t.Fatalf("%s = %+v, want deny/secret_path", secretRel, it)
		}
	}
	if it := findItem(t, res.Items, "cache"); it.Action != sync.ActionSkipPolicy {
		t.Fatalf("cache = %+v, want skip_policy", it)
	}
}

type lockedMemCheckpoints struct {
	mu          gosync.Mutex
	data        map[string]sync.Checkpoint
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	entered     chan struct{}
	enteredOnce gosync.Once
	release     <-chan struct{}
	delay       time.Duration
}

func (m *lockedMemCheckpoints) recordEnter() {
	cur := m.inFlight.Add(1)
	for {
		prev := m.maxInFlight.Load()
		if cur <= prev || m.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	if m.entered != nil {
		m.enteredOnce.Do(func() { close(m.entered) })
	}
}

func (m *lockedMemCheckpoints) GetCheckpoint(_ context.Context, id string) (sync.Checkpoint, bool, error) {
	m.recordEnter()
	defer m.inFlight.Add(-1)
	if m.release != nil {
		<-m.release
	}
	if m.delay > 0 {
		time.Sleep(m.delay)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cp, ok := m.data[id]
	return cp, ok, nil
}

func (m *lockedMemCheckpoints) SaveCheckpoint(_ context.Context, cp sync.Checkpoint) error {
	m.recordEnter()
	defer m.inFlight.Add(-1)
	if m.delay > 0 {
		time.Sleep(m.delay)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[cp.CheckpointID] = cp
	return nil
}

func TestSyncConcurrentSerializationAndLockLocation(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	nativeDir := filepath.Join(root, "native-codex")
	homeRoot := filepath.Join(root, "home")

	writeFile(t, filepath.Join(nativeDir, "AGENTS.md"), "# concurrent\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "config.toml"), "model = \"gpt-5\"\n", 0o644)

	cps := &lockedMemCheckpoints{
		data:  make(map[string]sync.Checkpoint),
		delay: 25 * time.Millisecond,
	}
	req := sync.Request{
		Provider:    account.ProviderCodex,
		AccountID:   "acct-serial",
		NativeDir:   nativeDir,
		HomeRoot:    homeRoot,
		Checkpoints: cps,
	}

	const workers = 4
	results := make([]sync.Result, workers)
	errs := make([]error, workers)
	start := make(chan struct{})
	var wg gosync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = sync.Sync(ctx, req)
		}(i)
	}
	close(start)
	wg.Wait()

	totalCopied := 0
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d failed: %v (res=%+v)", i, errs[i], results[i])
		}
		totalCopied += results[i].Copied
	}
	if totalCopied != 2 {
		t.Fatalf("totalCopied = %d, want exactly 2 (results=%+v)", totalCopied, results)
	}
	if got := cps.maxInFlight.Load(); got != 1 {
		t.Fatalf("concurrent Sync overlap detected: maxInFlight = %d, want 1", got)
	}

	// Verify lockfile resides under <homeRoot>/run/ with 0o700 dir / 0o600 file
	// and never pollutes <homeRoot>/engines/<provider>/<accountID>/.
	runDir := filepath.Join(homeRoot, "run")
	lockPath := filepath.Join(runDir, "sync-codex-acct-serial.lock")
	if runtime.GOOS != "windows" {
		if info, err := os.Stat(runDir); err != nil || info.Mode().Perm() != 0o700 {
			t.Fatalf("runDir perm = %v (err=%v), want 0700", info, err)
		}
		if info, err := os.Stat(lockPath); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("lockPath perm = %v (err=%v), want 0600", info, err)
		}
	}
	destRoot := filepath.Join(homeRoot, "engines", string(account.ProviderCodex), "acct-serial")
	entries, err := os.ReadDir(destRoot)
	if err != nil {
		t.Fatalf("ReadDir destRoot: %v", err)
	}
	for _, de := range entries {
		if strings.HasSuffix(de.Name(), ".lock") || strings.HasPrefix(de.Name(), ".ianus-stage-") {
			t.Fatalf("unexpected control/stage file in destRoot: %s", de.Name())
		}
	}

	// Verify context cancellation stops a blocked waiter promptly.
	writeFile(t, filepath.Join(nativeDir, "AGENTS.md"), "# blocked\n", 0o644)
	release := make(chan struct{})
	holderCP := &lockedMemCheckpoints{
		data:    cps.data,
		entered: make(chan struct{}),
		release: release,
	}
	holderReq := req
	holderReq.Checkpoints = holderCP
	holderDone := make(chan error, 1)
	go func() {
		_, hErr := sync.Sync(ctx, holderReq)
		holderDone <- hErr
	}()
	select {
	case <-holderCP.entered:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("timed out waiting for lock holder entry")
	}

	waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, waitErr := sync.Sync(waitCtx, req)
	close(release)
	if !errors.Is(waitErr, context.DeadlineExceeded) {
		t.Fatalf("waiter err = %v, want context.DeadlineExceeded", waitErr)
	}
	if hErr := <-holderDone; hErr != nil {
		t.Fatalf("holder Sync err: %v", hErr)
	}
}

func TestScanContentSessionIDCompatibility(t *testing.T) {
	red := activity.NewRedactor("registered-opaque-secret-42")

	allowed := []struct {
		name string
		body string
	}{
		{
			name: "json_session_id",
			body: `{"type":"session_meta","session_id":"sess-abc-123","text":"hello"}` + "\n",
		},
		{
			name: "jsonl_multiple_session_ids",
			body: "{\"session_id\": \"sess-abc-123\", \"event\": \"start\"}\n{\"session_id\": \"550e8400-e29b-41d4-a716-446655440000\", \"event\": \"end\"}\n",
		},
		{
			name: "toml_session_id",
			body: "session_id = \"sess-abc-123\"\nmodel = \"gpt-5\"\n",
		},
		{
			name: "single_quoted_session_id",
			body: "{'session_id': 'sess-abc-123'}\n",
		},
		{
			name: "unquoted_session_id",
			body: "session_id=sess-abc-123\n",
		},
		{
			name: "redacted_session_id",
			body: `{"session_id":"[REDACTED]","ok":true}`,
		},
	}
	for _, tc := range allowed {
		t.Run("allow_"+tc.name, func(t *testing.T) {
			ok, reason, detail := sync.ScanContent([]byte(tc.body), red)
			if !ok {
				t.Fatalf("ScanContent(%s) = (false, %s, %q), want true", tc.name, reason, detail)
			}
		})
	}

	denied := []struct {
		name   string
		body   string
		custom *activity.Redactor
	}{
		{name: "session_id_sk_token", body: `{"session_id": "sk-proj-secret1234567890"}`},
		{name: "session_id_ya29", body: `{"session_id": "ya29.` + `a0AfH6SMBxSecret12345"}`},
		{name: "session_id_ghp", body: `{"session_id": "ghp_1234567890123456789012"}`},
		{name: "session_id_aiza", body: `{"session_id": "AIzaSyA12345678901234567890"}`},
		{name: "session_id_akia", body: `{"session_id": "AKIA` + `IOSFODNN7EXAMPLE"}`},
		{name: "session_id_lgm", body: `{"session_id": "lgm_secret_token_999"}`},
		{name: "session_id_bearer", body: `{"session_id": "Bearer secret-jwt-token"}`},
		{name: "session_id_registered_literal", body: `{"session_id": "registered-opaque-secret-42"}`},
		{
			name:   "session_id_full_pair_literal",
			body:   `{"session_id": "sess-abc-123"}`,
			custom: activity.NewRedactor(`"session_id": "sess-abc-123"`),
		},
		{name: "co_occurring_access_token", body: `{"session_id":"sess-abc-123","access_token":"tok-1"}`},
		{name: "co_occurring_refresh_token", body: `{"session_id":"sess-abc-123","refresh_token":"tok-2"}`},
		{name: "co_occurring_id_token", body: `{"session_id":"sess-abc-123","id_token":"tok-3"}`},
		{name: "co_occurring_api_key", body: `{"session_id":"sess-abc-123","api_key":"key-1"}`},
		{name: "co_occurring_x_api_key", body: `{"session_id":"sess-abc-123","x-api-key":"key-2"}`},
		{name: "co_occurring_authorization", body: `{"session_id":"sess-abc-123","authorization":"secret"}`},
		{name: "co_occurring_password", body: `{"session_id":"sess-abc-123","password":"pw"}`},
		{name: "co_occurring_secret", body: `{"session_id":"sess-abc-123","secret":"sec"}`},
		{name: "co_occurring_token", body: `{"session_id":"sess-abc-123","token":"tok"}`},
		{name: "co_occurring_cookie", body: `{"session_id":"sess-abc-123","cookie":"sid=abc"}`},
		{name: "co_occurring_lgm_kv", body: `{"session_id":"sess-abc-123","lgm_key":"val"}`},
		{name: "co_occurring_pem", body: "{\"session_id\":\"sess-abc-123\"}\n-----BEGIN " + "RSA PRIVATE KEY-----\nabc\n"},
	}
	for _, tc := range denied {
		t.Run("deny_"+tc.name, func(t *testing.T) {
			r := red
			if tc.custom != nil {
				r = tc.custom
			}
			ok, reason, _ := sync.ScanContent([]byte(tc.body), r)
			if ok || reason != sync.ReasonSecretCanary {
				t.Fatalf("ScanContent(%s) = (%v, %s), want (false, %s)", tc.name, ok, reason, sync.ReasonSecretCanary)
			}
		})
	}

	// Verify end-to-end Sync copies real transcript with harmless session_id
	// and denies transcript carrying sk- token in session_id.
	ctx := context.Background()
	root := t.TempDir()
	nativeDir := filepath.Join(root, "native-codex")
	homeRoot := filepath.Join(root, "home")
	writeFile(t, filepath.Join(nativeDir, "sessions/ok.jsonl"), "{\"session_id\":\"sess-abc-123\",\"msg\":\"hi\"}\n", 0o644)
	writeFile(t, filepath.Join(nativeDir, "sessions/bad.jsonl"), "{\"session_id\":\"sk-proj-secret1234567890\"}\n", 0o644)

	res, err := sync.Sync(ctx, sync.Request{
		Provider:  account.ProviderCodex,
		AccountID: "acct-sess",
		NativeDir: nativeDir,
		HomeRoot:  homeRoot,
		Redactor:  red,
	})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if res.Copied != 1 || res.Denied != 1 {
		t.Fatalf("counts = %+v, want Copied=1 Denied=1", res)
	}
	if it := findItem(t, res.Items, "sessions/ok.jsonl"); it.Action != sync.ActionCopy {
		t.Fatalf("ok.jsonl = %+v, want copy", it)
	}
	if it := findItem(t, res.Items, "sessions/bad.jsonl"); it.Action != sync.ActionDeny || it.Reason != sync.ReasonSecretCanary {
		t.Fatalf("bad.jsonl = %+v, want deny/secret_canary", it)
	}
}

func TestSyncValidationErrorsAndDestCases(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	validSrc := filepath.Join(root, "src")
	validHome := filepath.Join(root, "home")
	writeFile(t, filepath.Join(validSrc, "AGENTS.md"), "ok\n", 0o644)

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := sync.Preview(canceledCtx, sync.Request{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Preview canceled err = %v", err)
	}
	if _, err := sync.Sync(canceledCtx, sync.Request{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Sync canceled err = %v", err)
	}

	cases := []struct {
		name string
		req  sync.Request
		want error
	}{
		{
			name: "bad_provider",
			req:  sync.Request{Provider: "unknown", AccountID: "a1", NativeDir: validSrc, HomeRoot: validHome},
			want: sync.ErrUnsupportedProvider,
		},
		{
			name: "bad_account_id",
			req:  sync.Request{Provider: account.ProviderCodex, AccountID: "../bad", NativeDir: validSrc, HomeRoot: validHome},
			want: sync.ErrInvalidInput,
		},
		{
			name: "empty_paths",
			req:  sync.Request{Provider: account.ProviderCodex, AccountID: "a1"},
			want: sync.ErrInvalidInput,
		},
		{
			name: "negative_max_bytes",
			req:  sync.Request{Provider: account.ProviderCodex, AccountID: "a1", NativeDir: validSrc, HomeRoot: validHome, MaxFileBytes: -1},
			want: sync.ErrInvalidInput,
		},
		{
			name: "missing_source",
			req:  sync.Request{Provider: account.ProviderCodex, AccountID: "a1", NativeDir: filepath.Join(root, "missing"), HomeRoot: validHome},
			want: sync.ErrSourceNotFound,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := sync.Preview(ctx, tc.req); !errors.Is(err, tc.want) {
				t.Fatalf("Preview(%s) err = %v, want %v", tc.name, err, tc.want)
			}
			if _, err := sync.Sync(ctx, tc.req); !errors.Is(err, tc.want) {
				t.Fatalf("Sync(%s) err = %v, want %v", tc.name, err, tc.want)
			}
		})
	}

	// NativeDir is a regular file rather than directory.
	fileSrc := filepath.Join(root, "not-a-dir")
	writeFile(t, fileSrc, "hi", 0o600)
	if _, err := sync.Preview(ctx, sync.Request{
		Provider:  account.ProviderCodex,
		AccountID: "a1",
		NativeDir: fileSrc,
		HomeRoot:  validHome,
	}); !errors.Is(err, sync.ErrInvalidInput) {
		t.Fatalf("file nativeDir err = %v, want ErrInvalidInput", err)
	}

	// Unforced Sync when destination exists and matches nothing (no checkpoint) -> ErrConflict;
	// also test matching destination writes checkpoint without rewriting file.
	destRoot := filepath.Join(validHome, "engines", string(account.ProviderCodex), "a-match")
	writeFile(t, filepath.Join(destRoot, "AGENTS.md"), "ok\n", 0o600)
	cps := newMemCheckpoints()
	resMatch, err := sync.Sync(ctx, sync.Request{
		Provider:    account.ProviderCodex,
		AccountID:   "a-match",
		NativeDir:   validSrc,
		HomeRoot:    validHome,
		Checkpoints: cps,
	})
	if err != nil {
		t.Fatalf("Sync dest-matches err = %v", err)
	}
	if resMatch.Skipped != 1 || len(cps.data) != 1 {
		t.Fatalf("dest-matches = (%+v, cps=%d)", resMatch, len(cps.data))
	}
	if it := findItem(t, resMatch.Items, "AGENTS.md"); it.Reason != sync.ReasonDestMatches {
		t.Fatalf("reason = %s, want dest_matches", it.Reason)
	}
}

func TestSyncCodexConfigJSONJWTAndSessionTokenPolicy(t *testing.T) {
	const dummyJWT = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJ1c2VyLTEyMyIsInJvbGUiOiJkZW1vIn0.dummysignaturevalue123"
	ctx := context.Background()

	t.Run("deny_jwt_in_session_id", func(t *testing.T) {
		root := t.TempDir()
		nativeDir := filepath.Join(root, "native-codex")
		homeRoot := filepath.Join(root, "home")
		writeFile(t, filepath.Join(nativeDir, "config.json"), `{"session_id":"`+dummyJWT+`"}`+"\n", 0o644)

		res, err := sync.Sync(ctx, sync.Request{
			Provider:  account.ProviderCodex,
			AccountID: "acct-jwt",
			NativeDir: nativeDir,
			HomeRoot:  homeRoot,
		})
		if err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if res.Copied != 0 || res.Denied != 1 {
			t.Fatalf("counts = %+v, want Copied=0 Denied=1", res)
		}
		if it := findItem(t, res.Items, "config.json"); it.Action != sync.ActionDeny || it.Reason != sync.ReasonSecretCanary {
			t.Fatalf("config.json = %+v, want deny/%s", it, sync.ReasonSecretCanary)
		}
	})

	t.Run("deny_session_token", func(t *testing.T) {
		root := t.TempDir()
		nativeDir := filepath.Join(root, "native-codex")
		homeRoot := filepath.Join(root, "home")
		writeFile(t, filepath.Join(nativeDir, "config.json"), `{"session_token":"opaque-session-tok-987654"}`+"\n", 0o644)

		res, err := sync.Sync(ctx, sync.Request{
			Provider:  account.ProviderCodex,
			AccountID: "acct-sesstok",
			NativeDir: nativeDir,
			HomeRoot:  homeRoot,
		})
		if err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if res.Copied != 0 || res.Denied != 1 {
			t.Fatalf("counts = %+v, want Copied=0 Denied=1", res)
		}
		if it := findItem(t, res.Items, "config.json"); it.Action != sync.ActionDeny || it.Reason != sync.ReasonSecretCanary {
			t.Fatalf("config.json = %+v, want deny/%s", it, sync.ReasonSecretCanary)
		}
	})

	t.Run("allow_harmless_session_id", func(t *testing.T) {
		root := t.TempDir()
		nativeDir := filepath.Join(root, "native-codex")
		homeRoot := filepath.Join(root, "home")
		writeFile(t, filepath.Join(nativeDir, "config.json"), `{"session_id":"abc-123-harmless"}`+"\n", 0o644)

		res, err := sync.Sync(ctx, sync.Request{
			Provider:  account.ProviderCodex,
			AccountID: "acct-harmless",
			NativeDir: nativeDir,
			HomeRoot:  homeRoot,
		})
		if err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if res.Copied != 1 || res.Denied != 0 {
			t.Fatalf("counts = %+v, want Copied=1 Denied=0", res)
		}
		if it := findItem(t, res.Items, "config.json"); it.Action != sync.ActionCopy {
			t.Fatalf("config.json = %+v, want copy", it)
		}
		if _, err := os.Stat(filepath.Join(res.DestRoot, "config.json")); err != nil {
			t.Fatalf("expected config.json copied to dest: %v", err)
		}
	})
}
