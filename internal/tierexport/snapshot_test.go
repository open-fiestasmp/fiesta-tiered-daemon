//go:build linux

package tierexport

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func snapshotFixture(t *testing.T) (*fixture, map[string]string) {
	t.Helper()
	f := setup(t)
	visible := make(map[string]string)
	base := testutil.PrivateDir(t)
	for _, dim := range dimensions {
		for _, comp := range components {
			if err := os.MkdirAll(filepath.Join(f.roots[dim], comp), 0700); err != nil {
				t.Fatal(err)
			}
		}
		world := filepath.Join(base, dim)
		root := filepath.Join(world, dimensionDirectory(dim))
		visible[dim] = root
		for _, comp := range components {
			if err := os.MkdirAll(filepath.Join(root, comp), 0700); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(world, "level.dat"), []byte("world metadata "+dim), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(world, "session.lock"), []byte("lock"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(f.roots["overworld"], "region", "r.2.3.mca"), make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	return f, visible
}

func TestOfflineSnapshotCombinesAndVerifiesLocalAndRemote(t *testing.T) {
	f, visible := snapshotFixture(t)
	ctx := context.Background()
	plan, err := Plan(ctx, f.db, f.roots)
	if err != nil {
		t.Fatal(err)
	}
	for _, dim := range []string{"nether", "end"} {
		for name, data := range f.want {
			path := filepath.Join(f.roots[dim], name)
			if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
		}
		key := index.Key{Dimension: dim, RegionX: f.key.RegionX, RegionZ: f.key.RegionZ}
		m, err := f.store.Put(ctx, f.roots[dim], key)
		if err != nil {
			t.Fatal(err)
		}
		plan = append(plan, index.Region{Key: key, Filename: "r.-1.-1.mca", RawBytes: m.RawBytes,
			SHA256: m.BundleSHA256, StoredSHA256: m.BundleSHA256})
		for name := range f.want {
			if err := os.Remove(filepath.Join(f.roots[dim], name)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := ExportSnapshot(ctx, plan, f.store, f.ledger, f.stage, f.output); err != nil {
		t.Fatal(err)
	}
	if err := CaptureLocal(ctx, f.roots, visible, f.output, 1); err != nil {
		t.Fatal(err)
	}
	if err := VerifySnapshot(ctx, f.output); err != nil {
		t.Fatal(err)
	}
	for _, dim := range dimensions {
		data, err := os.ReadFile(filepath.Join(f.output, dim, "level.dat"))
		if err != nil || string(data) != "world metadata "+dim {
			t.Fatalf("metadata %s: %v", dim, err)
		}
		if _, err := os.Stat(filepath.Join(f.output, dim, "session.lock")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("copied session lock")
		}
	}
	for _, dim := range dimensions {
		for path, want := range f.want {
			got, err := os.ReadFile(filepath.Join(f.output, dim, dimensionDirectory(dim), path))
			if err != nil || string(got) != string(want) {
				t.Fatalf("remote %s/%s: %v", dim, path, err)
			}
		}
	}
	if _, err := os.Stat(filepath.Join(f.output, "overworld", "region", "r.2.3.mca")); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(f.output, "overworld", "level.dat")
	if err := os.WriteFile(file, []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := VerifySnapshot(ctx, f.output); err == nil {
		t.Fatal("accepted changed file")
	}
}

func TestSnapshotRejectsHiddenOrUnexpectedData(t *testing.T) {
	f, visible := snapshotFixture(t)
	ctx := context.Background()
	if err := os.WriteFile(filepath.Join(visible["nether"], "region", "r.0.0.mca"), make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	if err := CaptureLocal(ctx, f.roots, visible, f.output, 1); err == nil {
		t.Fatal("accepted nonempty visible components")
	}
}

func TestSnapshotSpacePreflight(t *testing.T) {
	f, visible := snapshotFixture(t)
	ctx := context.Background()
	plan, err := Plan(ctx, f.db, f.roots)
	if err != nil {
		t.Fatal(err)
	}
	parent := testutil.PrivateDir(t)
	size, err := CheckSnapshotSpace(ctx, f.db, plan, f.roots, visible, parent, 1)
	if err != nil || size <= plan[0].RawBytes {
		t.Fatalf("space estimate %d: %v", size, err)
	}
	if _, err := CheckSnapshotSpace(ctx, f.db, plan, f.roots, visible, parent, ^uint64(0)); err == nil {
		t.Fatal("accepted an impossible reserve")
	}
	entries, err := os.ReadDir(parent)
	if err != nil || len(entries) != 0 {
		t.Fatalf("preflight wrote data: %v", err)
	}
}

func TestSnapshotVerificationRejectsExtraAndMissingFiles(t *testing.T) {
	f, visible := snapshotFixture(t)
	ctx := context.Background()
	plan, err := Plan(ctx, f.db, f.roots)
	if err != nil {
		t.Fatal(err)
	}
	if err := ExportSnapshot(ctx, plan, f.store, f.ledger, f.stage, f.output); err != nil {
		t.Fatal(err)
	}
	if err := CaptureLocal(ctx, f.roots, visible, f.output, 1); err != nil {
		t.Fatal(err)
	}
	extra := filepath.Join(f.output, "unexpected")
	if err := os.WriteFile(extra, []byte("extra"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := VerifySnapshot(ctx, f.output); err == nil {
		t.Fatal("accepted unexpected file")
	}
	if err := os.Remove(extra); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(f.output, "end", "level.dat")); err != nil {
		t.Fatal(err)
	}
	if err := VerifySnapshot(ctx, f.output); err == nil {
		t.Fatal("accepted missing file")
	}
}
