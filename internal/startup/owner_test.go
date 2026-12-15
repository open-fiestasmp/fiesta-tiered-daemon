package startup

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestOwnerExcludesOtherProcesses(t *testing.T) {
	if path := os.Getenv("FIESTA_TEST_OWNER_LOCK"); path != "" {
		owner, err := AcquireOwner(path)
		if err == nil {
			owner.Close()
			t.Fatal("second process acquired lifecycle lock")
		}
		return
	}
	path := filepath.Join(privateOwnerDir(t), "owner.lock")
	owner, err := AcquireOwner(path)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestOwnerExcludesOtherProcesses$")
	cmd.Env = append(os.Environ(), "FIESTA_TEST_OWNER_LOCK="+path)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child: %v: %s", err, output)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := AcquireOwner(path)
	if err != nil {
		t.Fatal(err)
	}
	next.Close()
}

func TestOwnerHoldPreventsCloseAndDetectsReplacement(t *testing.T) {
	path := filepath.Join(privateOwnerDir(t), "owner.lock")
	owner, err := AcquireOwner(path)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := owner.Hold()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := owner.Verify(); err == nil {
		t.Fatal("replaced lock was accepted")
	}
	closed := make(chan error, 1)
	go func() { closed <- owner.Close() }()
	select {
	case <-closed:
		t.Fatal("owner closed while a lease was held")
	case <-time.After(20 * time.Millisecond):
	}
	lease.Close()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("owner did not close after lease release")
	}
	if _, err := owner.Hold(); err == nil {
		t.Fatal("closed owner accepted a lease")
	}
}

func privateOwnerDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "private")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestOwnerRejectsUnsafePaths(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if owner, err := AcquireOwner(filepath.Join(dir, "owner.lock")); err == nil {
		owner.Close()
		t.Fatal("public directory accepted")
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "target"), filepath.Join(dir, "owner.lock")); err != nil {
		t.Fatal(err)
	}
	if owner, err := AcquireOwner(filepath.Join(dir, "owner.lock")); err == nil {
		owner.Close()
		t.Fatal("symlink lock accepted")
	}
}

func TestZeroOwnerCannotHoldLifecycleLock(t *testing.T) {
	var owner Owner
	if err := owner.Verify(); err == nil {
		t.Fatal("uninitialized owner verified")
	}
	if _, err := owner.Hold(); err == nil {
		t.Fatal("uninitialized owner accepted a lease")
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOwnerNestedHoldDuringCloseFailsWithoutDeadlock(t *testing.T) {
	owner, err := AcquireOwner(filepath.Join(privateOwnerDir(t), "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	lease, err := owner.Hold()
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- owner.Close() }()
	deadline := time.Now().Add(time.Second)
	for owner.lifetime.TryRLock() {
		owner.lifetime.RUnlock()
		if time.Now().After(deadline) {
			lease.Close()
			t.Fatal("close did not start")
		}
		time.Sleep(time.Millisecond)
	}
	if nested, err := owner.Hold(); err == nil {
		nested.Close()
		lease.Close()
		t.Fatal("nested lease acquired during close")
	}
	lease.Close()
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}
