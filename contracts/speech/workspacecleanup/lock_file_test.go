package workspacecleanup

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
)

func lockRoot(t *testing.T) (*os.Root, string) {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	return root, dir
}

func TestLockFileRetainsExistingInodeAndContent(t *testing.T) {
	root, dir := lockRoot(t)
	path := filepath.Join(dir, "scope.lock")
	if err := os.WriteFile(path, []byte("sentinel"), 0644); err != nil {
		t.Fatal(err)
	}
	before, _ := os.Stat(path)
	f, err := openLockFile(root, "scope.lock")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	after, err := f.Stat()
	if err != nil || !os.SameFile(before, after) || before.Mode() != after.Mode() {
		t.Fatal("existing lock inode or permissions changed", err)
	}
	content, err := os.ReadFile(path)
	if err != nil || string(content) != "sentinel" {
		t.Fatal("lock file was truncated", err)
	}
}

func TestConcurrentLockCreatorsShareInode(t *testing.T) {
	root, _ := lockRoot(t)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			f, err := openLockFile(root, "scope.lock")
			if err != nil {
				t.Error(err)
				return
			}
			defer f.Close()
			opened, err := f.Stat()
			if err != nil {
				t.Error(err)
				return
			}
			current, err := root.Stat("scope.lock")
			if err != nil || !os.SameFile(opened, current) {
				t.Error("concurrent creation split the lock inode", err)
			}
		}()
	}
	close(start)
	wg.Wait()
}

func TestLockFilePreservesExclusiveExclusion(t *testing.T) {
	root, _ := lockRoot(t)
	one, err := openLockFile(root, "scope.lock")
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close()
	if err = syscall.Flock(int(one.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	two, err := openLockFile(root, "scope.lock")
	if err != nil {
		t.Fatal(err)
	}
	defer two.Close()
	if err = syscall.Flock(int(two.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatal("second exclusive lock was not blocked", err)
	}
	if err = one.Close(); err != nil {
		t.Fatal(err)
	}
	if err = syscall.Flock(int(two.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal("closing owner did not release its lock", err)
	}
}

func TestLockFileRejectsNonRegularEntries(t *testing.T) {
	root, dir := lockRoot(t)
	if err := os.WriteFile(filepath.Join(dir, "target"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("target", filepath.Join(dir, "symlink.lock")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "directory.lock"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(dir, "fifo.lock"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"symlink.lock", "directory.lock", "fifo.lock"} {
		t.Run(name, func(t *testing.T) {
			f, err := openLockFile(root, name)
			if err == nil {
				f.Close()
				t.Fatal("non-regular coordination entry accepted")
			}
		})
	}
}

// Also built as a standalone Linux test binary for a disposable container /tmp
// directory. It never uses the real shared coordination volume or application DB.
func TestLockFileAcrossUIDWithProtectedRegular(t *testing.T) {
	if runtime.GOOS != "linux" || os.Geteuid() != 0 {
		t.Skip("requires Linux root for disposable cross-UID ownership fixture")
	}
	raw, err := os.ReadFile("/proc/sys/fs/protected_regular")
	if err != nil {
		t.Fatal(err)
	}
	protection, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	if protection < 1 {
		t.Skip("fs.protected_regular is disabled; kernel rejection cannot be reproduced")
	}
	t.Logf("fs.protected_regular=%d", protection)
	root, dir := lockRoot(t)
	if err = os.Chmod(dir, os.ModeSticky|0777); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "scope.lock")
	if err = os.WriteFile(path, nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err = os.Chown(path, 10001, 10001); err != nil {
		t.Fatal(err)
	}
	// This is the original production open: it must reproduce EACCES first.
	old, err := root.OpenFile("scope.lock", os.O_CREATE|os.O_RDONLY, 0644)
	if err == nil {
		old.Close()
		t.Fatal("old O_CREAT open did not reproduce protected_regular denial")
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatal("unexpected original open failure", err)
	}
	f, err := openLockFile(root, "scope.lock")
	if err != nil {
		t.Fatal("existing foreign-UID lock must open without O_CREAT", err)
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal("foreign-UID lock could not be acquired", err)
	}
}
