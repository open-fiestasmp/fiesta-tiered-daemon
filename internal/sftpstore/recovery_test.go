package sftpstore

import (
	"context"
	"errors"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
)

func TestHeldVerifiedRemoteSourceBlocksRemoval(t *testing.T) {
	source, key, _ := fixture(t)
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: root}
	offline := false
	store := newStore("/tier2", func(context.Context) (remoteFS, error) {
		if offline {
			return nil, errors.New("remote unavailable")
		}
		return remote, nil
	})
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	ref := localspace.Reference{Source: "tier2", Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ, BundleSHA256: manifest.BundleSHA256}
	offline = true
	if lease, err := store.HoldVerified(context.Background(), ref); err == nil || lease != nil {
		t.Fatal("accepted an unavailable remote source")
	}
	offline = false
	lease, err := store.HoldVerified(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	otherStore := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := store.RemoveVerified(ctx, key, manifest.BundleSHA256); err == nil {
		t.Fatal("removed the source while its lease was held")
	}
	otherCtx, stop := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stop()
	if err := otherStore.RemoveVerified(otherCtx, key, manifest.BundleSHA256); err == nil {
		t.Fatal("another store removed the leased source")
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatal(err)
	}
}

func TestRecoverRemoteRecallAfterProcessExit(t *testing.T) {
	if os.Getenv("FIESTA_RECALL_CRASH_HELPER") == "1" {
		ledger, err := localspace.Open(os.Getenv("FIESTA_RECALL_DB"), 1)
		if err != nil {
			t.Fatal(err)
		}
		ref := localspace.Reference{Source: "tier2", Dimension: "overworld", RegionX: -1, RegionZ: -1, BundleSHA256: os.Getenv("FIESTA_RECALL_HASH")}
		stage, err := ledger.NewStage(context.Background(), os.Getenv("FIESTA_RECALL_ROOT"), 1<<20, ref)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(stage.Path(), "partial"), []byte("partial recall"), 0600); err != nil {
			t.Fatal(err)
		}
		// Simulate a process crash without running stage or ledger cleanup.
		os.Exit(0)
	}

	source, key, _ := fixture(t)
	remoteRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(remoteRoot, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: remoteRoot}
	offline := false
	store := newStore("/tier2", func(context.Context) (remoteFS, error) {
		if offline {
			return nil, errors.New("remote unavailable")
		}
		return remote, nil
	})
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	parent := testutil.PrivateDir(t)
	root, db := filepath.Join(parent, "staging"), filepath.Join(parent, "ledger.db")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestRecoverRemoteRecallAfterProcessExit$")
	cmd.Env = append(os.Environ(), "FIESTA_RECALL_CRASH_HELPER=1", "FIESTA_RECALL_DB="+db, "FIESTA_RECALL_ROOT="+root, "FIESTA_RECALL_HASH="+manifest.BundleSHA256)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("crash helper: %v: %s", err, output)
	}
	ledger, err := localspace.OpenRecovery(db, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	records, err := ledger.List(context.Background())
	if err != nil || len(records) != 1 {
		t.Fatalf("reservations: %v, %v", records, err)
	}
	stage := filepath.Join(root, ".fiesta-recall-"+records[0].ID)
	offline = true
	if err := ledger.Recover(context.Background(), records[0].ID, store.HoldVerified); err == nil {
		t.Fatal("recovered without the authoritative source")
	}
	if _, err := os.Stat(filepath.Join(stage, "partial")); err != nil {
		t.Fatalf("partial stage was removed: %v", err)
	}
	offline = false
	if err := ledger.Recover(context.Background(), records[0].ID, store.HoldVerified); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stage remains: %v", err)
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatalf("authoritative source changed: %v", err)
	}
	records, err = ledger.List(context.Background())
	if err != nil || len(records) != 0 {
		t.Fatalf("reservations remain: %v, %v", records, err)
	}
}
