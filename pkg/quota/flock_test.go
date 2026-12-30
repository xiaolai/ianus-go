//go:build unix

package quota

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestAcquireSharedLock_BasicAndSymlinkRefusal(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "locks", "agy-auth.lock")

	// Two concurrent LOCK_SH holders must succeed without blocking.
	unlock1, err := AcquireSharedLock(context.Background(), lockPath)
	if err != nil {
		t.Fatalf("first AcquireSharedLock failed: %v", err)
	}
	defer unlock1()

	unlock2, err := AcquireSharedLock(context.Background(), lockPath)
	if err != nil {
		t.Fatalf("second concurrent AcquireSharedLock failed: %v", err)
	}
	unlock2()
	unlock2() // idempotent

	fi, err := os.Stat(lockPath)
	if err != nil {
		t.Fatalf("stat lock file: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o600 {
		t.Fatalf("lock file mode = %#o, want 0o600", perm)
	}

	// Symlink lock path must be refused.
	target := filepath.Join(dir, "real.lock")
	if err := os.WriteFile(target, []byte("x"), 0o600); err != nil {
		t.Fatalf("write target: %v", err)
	}
	symPath := filepath.Join(dir, "sym.lock")
	if err := os.Symlink(target, symPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := AcquireSharedLock(context.Background(), symPath); !errors.Is(err, ErrSymlinkRefused) {
		t.Fatalf("symlink AcquireSharedLock err = %v, want ErrSymlinkRefused", err)
	}

	// Symlinked parent directory must also be refused.
	realDir := filepath.Join(dir, "real-dir")
	if err := os.Mkdir(realDir, 0o700); err != nil {
		t.Fatalf("mkdir real-dir: %v", err)
	}
	symDir := filepath.Join(dir, "sym-dir")
	if err := os.Symlink(realDir, symDir); err != nil {
		t.Fatalf("symlink dir: %v", err)
	}
	if _, err := AcquireSharedLock(context.Background(), filepath.Join(symDir, "agy.lock")); !errors.Is(err, ErrSymlinkRefused) {
		t.Fatalf("symlink dir AcquireSharedLock err = %v, want ErrSymlinkRefused", err)
	}

	// Directory as lock target must be refused as non-regular file.
	if _, err := AcquireSharedLock(context.Background(), realDir); !errors.Is(err, ErrNotRegularFile) {
		t.Fatalf("dir AcquireSharedLock err = %v, want ErrNotRegularFile", err)
	}
}

func TestAcquireSharedLock_ContentionAndRelease(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "agy-auth.lock")

	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // G304: lock path in test temp dir
	if err != nil {
		t.Fatalf("open lock file: %v", err)
	}
	defer func() { _ = f.Close() }()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("acquire LOCK_EX: %v", err)
	}

	// Contended LOCK_SH must time out cleanly when ctx expires.
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := AcquireSharedLock(ctx, lockPath); !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrLockTimeout) {
		t.Fatalf("contended AcquireSharedLock err = %v, want DeadlineExceeded or ErrLockTimeout", err)
	}
	if elapsed := time.Since(start); elapsed < 80*time.Millisecond {
		t.Fatalf("returned too early under contention: %v", elapsed)
	}

	// Releasing LOCK_EX in background should unblock waiting LOCK_SH.
	fd := int(f.Fd())
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(60 * time.Millisecond)
		_ = syscall.Flock(fd, syscall.LOCK_UN)
	}()
	defer func() { <-done }()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	unlock, err := AcquireSharedLock(ctx2, lockPath)
	if err != nil {
		t.Fatalf("AcquireSharedLock after LOCK_EX release failed: %v", err)
	}
	unlock()
}

func TestReadRegularFileNoFollow_RefusesSymlinkAndOversize(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "ok.json")
	if err := os.WriteFile(good, []byte(`{"ok":true}`), 0o600); err != nil {
		t.Fatalf("write ok: %v", err)
	}
	data, err := ReadRegularFileNoFollow(good, 1024)
	if err != nil || string(data) != `{"ok":true}` {
		t.Fatalf("ReadRegularFileNoFollow = (%q, %v)", data, err)
	}
	if _, err := ReadRegularFileNoFollow(good, 4); err == nil {
		t.Fatal("expected error for oversized file")
	}
	sym := filepath.Join(dir, "sym.json")
	if err := os.Symlink(good, sym); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := ReadRegularFileNoFollow(sym, 1024); !errors.Is(err, ErrSymlinkRefused) {
		t.Fatalf("symlink err = %v, want ErrSymlinkRefused", err)
	}

	// Real FIFO must fail immediately with ErrNotRegularFile without hanging on open(2).
	fifoPath := filepath.Join(dir, "pipe.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, rErr := ReadRegularFileNoFollow(fifoPath, 1024)
		done <- rErr
	}()
	select {
	case rErr := <-done:
		if !errors.Is(rErr, ErrNotRegularFile) {
			t.Fatalf("fifo err = %v, want ErrNotRegularFile", rErr)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("ReadRegularFileNoFollow hung on FIFO")
	}
}
