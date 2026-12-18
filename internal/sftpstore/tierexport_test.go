package sftpstore

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tierexport"
)

func TestTierExportUsesVerifiedRemoteBundles(t *testing.T) {
	source, key, want := fixture(t)
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "tier2"), 0700); err != nil {
		t.Fatal(err)
	}
	remote := &localRemote{root: root}
	store := newStore("/tier2", func(context.Context) (remoteFS, error) { return remote, nil })
	manifest, err := store.Put(context.Background(), source, key)
	if err != nil {
		t.Fatal(err)
	}
	region := index.Region{Key: key, Filename: "r.-1.-1.mca", RawBytes: manifest.RawBytes,
		SHA256: manifest.BundleSHA256, StoredSHA256: manifest.BundleSHA256, Tier: index.USA,
		State: index.Warm, RemoteReady: true}
	stage, output := testutil.PrivateDir(t), testutil.PrivateDir(t)
	if err := tierexport.Export(context.Background(), []index.Region{region}, store, testLedger(t, 1), stage, output); err != nil {
		t.Fatal(err)
	}
	for name, expected := range want {
		got, err := os.ReadFile(filepath.Join(output, key.Dimension, name))
		if err != nil || string(got) != string(expected) {
			t.Fatalf("export %s: %v", name, err)
		}
	}
	if _, err := store.Verify(context.Background(), key, manifest.BundleSHA256); err != nil {
		t.Fatalf("export changed the remote source: %v", err)
	}
}
