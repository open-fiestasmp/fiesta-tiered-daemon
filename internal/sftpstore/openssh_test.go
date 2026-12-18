package sftpstore

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tierexport"
)

func TestOpenSSHRoundTrip(t *testing.T) {
	if os.Getenv("FIESTA_TEST_OPENSSH") != "1" {
		t.Skip("requires the disposable OpenSSH server")
	}
	cfg := sftptransport.Config{
		Address: os.Getenv("FIESTA_TEST_SFTP_ADDRESS"), Username: os.Getenv("FIESTA_TEST_SFTP_USER"),
		IdentityFile: os.Getenv("FIESTA_TEST_SFTP_IDENTITY"), HostKeySHA256: os.Getenv("FIESTA_TEST_SFTP_FINGERPRINT"),
		Root: os.Getenv("FIESTA_TEST_SFTP_ROOT"), ConnectTimeout: 5 * time.Second,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	interrupt := true
	store := newStore(cfg.Root, func(ctx context.Context) (remoteFS, error) {
		session, err := sftptransport.Dial(ctx, cfg)
		if err != nil {
			return nil, err
		}
		var remote remoteFS = &sftpFS{session: session}
		if interrupt {
			remote = interruptedRemote{remote}
		}
		return remote, nil
	})
	source, key, files := fixture(t)
	name := "entities/r.-1.-1.mca"
	files[name] = make([]byte, 2<<20)
	copy(files[name][8192:], bytes.Repeat([]byte("entity fixture"), 160_000))
	if err := os.WriteFile(filepath.Join(source, name), files[name], 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := store.Put(ctx, source, key); err == nil {
		t.Fatal("interrupted upload succeeded")
	}
	interrupt = false
	stages, err := store.UploadStages(ctx)
	if err != nil || len(stages) != 1 || stages[0].Key != key || stages[0].Empty {
		t.Fatalf("interrupted stages = %+v, %v", stages, err)
	}
	if err := store.DiscardUploadStage(ctx, stages[0], source); err != nil {
		t.Fatalf("recover interrupted upload: %v", err)
	}
	manifest, err := store.Put(ctx, source, key)
	if err != nil {
		t.Fatal(err)
	}
	ref := localspace.Reference{Source: "tier2", Dimension: key.Dimension, RegionX: key.RegionX, RegionZ: key.RegionZ, BundleSHA256: manifest.BundleSHA256}
	lease, err := store.HoldVerified(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	blocked, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	err = store.RemoveVerified(blocked, key, manifest.BundleSHA256)
	stop()
	if err == nil {
		t.Fatal("removed a leased remote object")
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	prepared, err := store.Fetch(ctx, key, t.TempDir(), manifest.BundleSHA256, testLedger(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Cleanup()
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(prepared.Path, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("restored %s differs: %v", name, err)
		}
	}
	output := testutil.PrivateDir(t)
	region := index.Region{Key: key, Filename: "r.-1.-1.mca", RawBytes: manifest.RawBytes,
		SHA256: manifest.BundleSHA256, StoredSHA256: manifest.BundleSHA256, Tier: index.USA,
		State: index.Warm, RemoteReady: true}
	if err := tierexport.Export(ctx, []index.Region{region}, store, testLedger(t, 1), testutil.PrivateDir(t), output); err != nil {
		t.Fatalf("export over OpenSSH: %v", err)
	}
	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(output, key.Dimension, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("exported %s differs: %v", name, err)
		}
	}
	if err := store.RemoveVerified(ctx, key, manifest.BundleSHA256); err != nil {
		t.Fatal(err)
	}
}
