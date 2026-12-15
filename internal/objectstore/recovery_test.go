package objectstore

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
)

func TestHeldVerifiedSourceBlocksRemoval(t *testing.T) {
	source, key, _ := fixture(t)
	store, err := New(filepath.Join(t.TempDir(), "objects"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	ref := localspace.Reference{Source: "local", Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ, BundleSHA256: manifest.BundleSHA256}
	bad := ref
	bad.BundleSHA256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if lease, err := store.HoldVerified(context.Background(), bad); err == nil || lease != nil {
		t.Fatal("accepted the wrong source hash")
	}
	lease, err := store.HoldVerified(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := store.RemoveVerified(ctx, key, manifest.BundleSHA256); err == nil {
		t.Fatal("removed the source while its lease was held")
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(objectPath(store.root, key)); !os.IsNotExist(err) {
		t.Fatalf("source still present: %v", err)
	}
}
