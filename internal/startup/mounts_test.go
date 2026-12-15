//go:build linux

package startup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
)

type testMount struct {
	fail  bool
	calls int
}

func (m *testMount) Unmount() error {
	m.calls++
	if m.fail {
		return errors.New("busy")
	}
	return nil
}

type emptyCatalog struct{}

func (emptyCatalog) PrepareMount(context.Context) error { return nil }
func (emptyCatalog) Lookup(context.Context, string) (regionfs.FileMeta, bool, error) {
	return regionfs.FileMeta{}, false, nil
}
func (emptyCatalog) List(context.Context) ([]regionfs.FileMeta, error) { return nil, nil }
func (emptyCatalog) Restore(context.Context, string) error             { return nil }

func mountFixture(t *testing.T, count int) (*Owner, []MountSpec) {
	t.Helper()
	base := t.TempDir()
	lockDir := privateOwnerDir(t)
	owner, err := AcquireOwner(filepath.Join(lockDir, "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	var specs []MountSpec
	for i := 0; i < count; i++ {
		path, backing := filepath.Join(base, string(rune('a'+i))), filepath.Join(base, string(rune('x'+i)))
		for _, dir := range []string{path, backing} {
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
		}
		root, err := regionfs.NewRoot(backing, emptyCatalog{})
		if err != nil {
			t.Fatal(err)
		}
		specs = append(specs, MountSpec{Path: path, Root: root})
	}
	return owner, specs
}

func TestPartialMountKeepsOwnerUntilUnmountSucceeds(t *testing.T) {
	owner, specs := mountFixture(t, 2)
	first := &testMount{fail: true}
	calls := 0
	set, err := startMounts(context.Background(), owner, specs, func(string, *regionfs.Root) (mounted, error) {
		calls++
		if calls == 1 {
			return first, nil
		}
		return nil, errors.New("mount failed")
	})
	if err == nil || set == nil || first.calls != 1 {
		t.Fatalf("partial startup: set=%v err=%v unmounts=%d", set, err, first.calls)
	}
	closed := make(chan error, 1)
	go func() { closed <- owner.Close() }()
	select {
	case <-closed:
		t.Fatal("owner closed with a mount still active")
	case <-time.After(20 * time.Millisecond):
	}
	first.fail = false
	if err := set.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("owner stayed locked after unmount")
	}
}

func TestMountsRejectOverlapAndNonemptyBeforeMounting(t *testing.T) {
	owner, specs := mountFixture(t, 2)
	called := false
	mount := func(string, *regionfs.Root) (mounted, error) {
		called = true
		return &testMount{}, nil
	}
	duplicate := append(append([]MountSpec{}, specs...), specs[0])
	if set, err := startMounts(context.Background(), owner, duplicate, mount); err == nil || set != nil || called {
		t.Fatalf("overlapping mount accepted: %v, %v", set, err)
	}
	if err := os.WriteFile(filepath.Join(specs[1].Path, "existing"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if set, err := startMounts(context.Background(), owner, specs, mount); err == nil || set != nil || called {
		t.Fatalf("nonempty mount accepted: %v, %v", set, err)
	}
}

func TestMountsRejectReplacedBackingBeforeMounting(t *testing.T) {
	owner, specs := mountFixture(t, 1)
	backing := specs[0].Root.BackingDirectory()
	if err := os.Rename(backing, backing+"-old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(backing, 0700); err != nil {
		t.Fatal(err)
	}
	called := false
	set, err := startMounts(context.Background(), owner, specs, func(string, *regionfs.Root) (mounted, error) {
		called = true
		return &testMount{}, nil
	})
	if err == nil || set != nil || called {
		t.Fatalf("replaced backing accepted: %v, %v", set, err)
	}
}

func TestMountSetWithDisposableFuse(t *testing.T) {
	if os.Getenv("FIESTA_TEST_FUSE") != "1" {
		t.Skip("requires disposable FUSE mounts")
	}
	owner, specs := mountFixture(t, 2)
	set, err := StartMounts(context.Background(), owner, specs)
	if set != nil {
		t.Cleanup(func() {
			if err := set.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range specs {
		if err := spec.Root.VerifyMount(spec.Path, spec.Root.BackingDirectory()); err != nil {
			t.Fatal(err)
		}
		if _, err := os.ReadDir(spec.Path); err != nil {
			t.Fatal(err)
		}
	}
	if err := set.Close(); err != nil {
		t.Fatal(err)
	}
	for _, spec := range specs {
		if err := spec.Root.VerifyMount(spec.Path, spec.Root.BackingDirectory()); err == nil {
			t.Fatal("unmounted root still verified")
		}
	}
	if err := owner.Verify(); err != nil {
		t.Fatal(err)
	}
}
