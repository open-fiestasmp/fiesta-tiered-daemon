package sftpstore

import (
	"context"
	"errors"
	"os"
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
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := store.RemoveVerified(ctx, key, manifest.BundleSHA256); err == nil {
		t.Fatal("removed the source while its lease was held")
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatal(err)
	}
}
