package objectstore

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestCheckStagingPreservesInterruptedObjects(t *testing.T) {
	store, err := New(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := store.CheckStaging(ctx); err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(store.root, "objects", "overworld", ".region-stage-fixture")
	if err := os.MkdirAll(stage, 0700); err != nil {
		t.Fatal(err)
	}
	if err := store.CheckStaging(ctx); err == nil {
		t.Fatal("accepted an interrupted stage")
	}
	if _, err := os.Stat(stage); err != nil {
		t.Fatalf("stage changed: %v", err)
	}
}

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

func TestPreparedCleanupFailureLeavesRecoverableReservation(t *testing.T) {
	root := testutil.PrivateDir(t)
	ledger, err := localspace.Open(filepath.Join(root, "ledger.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	ref := localspace.Reference{Source: "local", Dimension: "overworld", BundleSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	stage, err := ledger.NewStage(context.Background(), root, 8192, ref)
	if err != nil {
		t.Fatal(err)
	}
	records, err := ledger.List(context.Background())
	if err != nil || len(records) != 1 {
		t.Fatalf("reservations: %v, %v", records, err)
	}
	name := filepath.Join(root, ".fiesta-recall-"+records[0].ID)
	if err := os.Rename(name, name+"-original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(name, 0700); err != nil {
		t.Fatal(err)
	}
	prepared := NewPrepared(stage, Manifest{})
	if err := prepared.Cleanup(); err == nil {
		t.Fatal("cleanup accepted a replaced stage")
	}
	if err := ledger.Close(); err != nil {
		t.Fatalf("failed cleanup held the writer ledger: %v", err)
	}
	recovery, err := localspace.OpenRecovery(filepath.Join(root, "ledger.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()
	records, err = recovery.List(context.Background())
	if err != nil || len(records) != 1 || records[0].Reference != ref {
		t.Fatalf("reservation lost: %v, %v", records, err)
	}
	if _, err := os.Stat(name); err != nil {
		t.Fatalf("replacement was removed: %v", err)
	}
}
