package regionfs

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

func TestOpenFilesTracksHandlesAndRelease(t *testing.T) {
	root, _, _ := fixture(t)
	name := "r.0.0.mca"
	var out fuse.EntryOut
	_, handle, _, errno := root.Create(context.Background(), name, syscall.O_CREAT|syscall.O_RDWR, 0600, &out)
	if errno != 0 {
		t.Fatal(errno)
	}
	unlock := root.LockEviction()
	files, err := root.OpenFiles([]string{name})
	if err != nil || len(files) != 1 || files[0] != filepath.Join(root.backing, name) {
		t.Fatalf("open files: %v, %v", files, err)
	}
	unlock()
	if errno := handle.(fs.FileReleaser).Release(context.Background()); errno != 0 {
		t.Fatal(errno)
	}
	unlock = root.LockEviction()
	defer unlock()
	files, err = root.OpenFiles([]string{name})
	if err != nil || len(files) != 0 {
		t.Fatalf("released files: %v, %v", files, err)
	}
}

func TestReleaseCompletesWhileEvictionGateIsHeld(t *testing.T) {
	root, _, _ := fixture(t)
	name := "r.0.0.mca"
	var out fuse.EntryOut
	_, handle, _, errno := root.Create(context.Background(), name, syscall.O_CREAT|syscall.O_RDWR, 0600, &out)
	if errno != 0 {
		t.Fatal(errno)
	}
	unlock := root.LockEviction()
	defer unlock()
	done := make(chan syscall.Errno, 1)
	go func() { done <- handle.(fs.FileReleaser).Release(context.Background()) }()
	select {
	case errno := <-done:
		if errno != 0 {
			t.Fatal(errno)
		}
	case <-time.After(time.Second):
		t.Fatal("release blocked behind eviction gate")
	}
	files, err := root.OpenFiles([]string{name})
	if err != nil || len(files) != 0 {
		t.Fatalf("released files: %v, %v", files, err)
	}
}

type failingAccessCatalog struct{ *fakeCatalog }

func (failingAccessCatalog) RecordAccess(context.Context, string) error {
	return syscall.EIO
}

func TestReleaseFailureBlocksEviction(t *testing.T) {
	root, catalog, _ := fixture(t)
	root.catalog = failingAccessCatalog{catalog}
	name := "r.0.0.mca"
	fd, err := syscall.Open(filepath.Join(root.backing, name), syscall.O_CREAT|syscall.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := root.trackFile(fd, name)
	if err != nil {
		t.Fatal(err)
	}
	unlock := root.LockEviction()
	defer unlock()
	if errno := handle.(fs.FileReleaser).Release(context.Background()); errno != syscall.EIO {
		t.Fatalf("release = %v", errno)
	}
	if _, err := root.OpenFiles([]string{name}); err == nil {
		t.Fatal("eviction accepted an unrecorded final access")
	}
}

func TestMountProofRequiresActualFiestaMount(t *testing.T) {
	root, _, _ := fixture(t)
	visible := t.TempDir()
	if _, err := mountIdentity(visible); err == nil {
		t.Fatal("ordinary directory accepted as a FUSE mount")
	}
	if err := root.VerifyMount(visible, root.backing); err == nil {
		t.Fatal("unmounted root accepted")
	}
	if err := os.Symlink(visible, filepath.Join(t.TempDir(), "link")); err != nil {
		t.Fatal(err)
	}
}

func TestMountedRootProof(t *testing.T) {
	if os.Getenv("FIESTA_TEST_FUSE") != "1" {
		t.Skip("requires a disposable FUSE mount")
	}
	root, _, _ := fixture(t)
	visible := t.TempDir()
	server, err := Mount(visible, root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Unmount(); err != nil {
			t.Error(err)
		}
	}()
	if err := root.VerifyMount(visible, root.backing); err != nil {
		t.Fatal(err)
	}
	if err := root.VerifyMount(visible, t.TempDir()); err == nil {
		t.Fatal("wrong backing accepted")
	}
	if _, err := os.ReadDir(visible); err != nil {
		t.Fatal(err)
	}
}
