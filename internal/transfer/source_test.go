package transfer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

func TestFilesystemSourceRemoverDeletesOnlyVerifiedRegionMembers(t *testing.T) {
	root, key := sourceFixture(t, true)
	otherRegion := filepath.Join(root, "region", "r.1.0.mca")
	if err := os.WriteFile(otherRegion, make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	expected, err := bundle.ScanRegion(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := (FilesystemSourceRemover{}).RemoveIfUnchanged(context.Background(), root, key, expected, false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(otherRegion); err != nil {
		t.Fatalf("neighboring region was removed: %v", err)
	}
	for _, file := range expected {
		if _, err := os.Stat(filepath.Join(root, file.Component, file.Filename)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected source member %s remains: %v", file.Filename, err)
		}
	}
}

func TestFilesystemSourceRemoverPreflightsBeforeDeleting(t *testing.T) {
	root, key := sourceFixture(t, true)
	expected, err := bundle.ScanRegion(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	changed := filepath.Join(root, "entities", "r.0.0.mca")
	if err := os.WriteFile(changed, bytesWithMarker(8192, 8191), 0600); err != nil {
		t.Fatal(err)
	}
	if err := (FilesystemSourceRemover{}).RemoveIfUnchanged(context.Background(), root, key, expected, false); err == nil {
		t.Fatal("changed sidecar was accepted")
	}
	if _, err := os.Stat(filepath.Join(root, "region", "r.0.0.mca")); err != nil {
		t.Fatalf("preflight failure removed the terrain file: %v", err)
	}
}

func TestFilesystemSourceRemoverRejectsUnexpectedMember(t *testing.T) {
	root, key := sourceFixture(t, false)
	expected, err := bundle.ScanRegion(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	extra := filepath.Join(root, "poi", "r.0.0.mca")
	if err := os.MkdirAll(filepath.Dir(extra), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(extra, make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	if err := (FilesystemSourceRemover{}).RemoveIfUnchanged(context.Background(), root, key, expected, false); err == nil {
		t.Fatal("unexpected region member was accepted")
	}
	if _, err := os.Stat(filepath.Join(root, "region", "r.0.0.mca")); err != nil {
		t.Fatalf("unexpected member check removed terrain: %v", err)
	}
}

func TestFilesystemSourceRemoverResumesAfterTerrainWasUnlinked(t *testing.T) {
	root, key := sourceFixture(t, true)
	expected, err := bundle.ScanRegion(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	terrain := filepath.Join(root, "region", "r.0.0.mca")
	if err := os.Remove(terrain); err != nil {
		t.Fatal(err)
	}
	if err := (FilesystemSourceRemover{}).RemoveIfUnchanged(context.Background(), root, key, expected, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "entities", "r.0.0.mca")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("remaining sidecar was not removed: %v", err)
	}
}

func TestFilesystemSourceRemoverRejectsSymlinkedMember(t *testing.T) {
	root, key := sourceFixture(t, false)
	expected, err := bundle.ScanRegion(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "region", "r.0.0.mca")
	original := path + ".saved"
	if err := os.Rename(path, original); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(original, path); err != nil {
		t.Fatal(err)
	}
	if err := (FilesystemSourceRemover{}).RemoveIfUnchanged(context.Background(), root, key, expected, false); err == nil {
		t.Fatal("symlinked member was accepted")
	}
	if _, err := os.Stat(original); err != nil {
		t.Fatalf("symlink rejection removed the original file: %v", err)
	}
}

func sourceFixture(t *testing.T, withSidecar bool) (string, index.Key) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "world")
	key := index.Key{Dimension: "overworld", RegionX: 0, RegionZ: 0}
	terrain := filepath.Join(root, "region", "r.0.0.mca")
	if err := os.MkdirAll(filepath.Dir(terrain), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(terrain, make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	if withSidecar {
		path := filepath.Join(root, "entities", "r.0.0.mca")
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, make([]byte, 8192), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return root, key
}
