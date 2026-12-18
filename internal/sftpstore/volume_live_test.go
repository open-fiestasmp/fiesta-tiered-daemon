package sftpstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tierexport"
)

func liveVolumeConfig(t *testing.T) (sftptransport.Config, string, int64) {
	t.Helper()
	filename := os.Getenv("FIESTA_TEST_VOLUME_CONFIG")
	if filename == "" {
		t.Skip("requires an explicitly selected private volume config")
	}
	data, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}
	var raw struct {
		Address, Username string
		IdentityFile      string `json:"identity_file"`
		HostKeySHA256     string `json:"host_key_sha256"`
		HostKeyAlgorithm  string `json:"host_key_algorithm"`
		VolumeImage       string `json:"quota_volume_image"`
		DriverSHA256      string `json:"quota_driver_sha256"`
		AccountRoot       string `json:"account_root"`
		TierRoot          string `json:"tier_root"`
		Tier2LimitBytes   int64  `json:"tier2_limit_bytes"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	if raw.VolumeImage == "" || raw.AccountRoot != raw.TierRoot {
		t.Fatal("test requires a dedicated volume")
	}
	limits, err := index.Tier2LimitsFor(raw.Tier2LimitBytes)
	if err != nil || raw.Tier2LimitBytes != limits.Hard {
		t.Fatal("test requires an explicit dedicated volume limit")
	}
	cfg := sftptransport.Config{Address: raw.Address, Username: raw.Username, IdentityFile: raw.IdentityFile,
		HostKeySHA256: raw.HostKeySHA256, HostKeyAlgorithm: raw.HostKeyAlgorithm, Root: raw.TierRoot,
		QuotaVolumeImage: raw.VolumeImage, QuotaDriverSHA256: raw.DriverSHA256, ConnectTimeout: 5 * time.Second}
	return cfg, raw.AccountRoot, limits.Hard
}

func TestDedicatedVolumeReadLatency(t *testing.T) {
	cfg, account, limit := liveVolumeConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	started := time.Now()
	if _, err := osquota.CollectRemoteQuota(ctx, cfg, account, limit); err != nil {
		t.Fatal(err)
	}
	t.Logf("quota verification: %s", time.Since(started))
	started = time.Now()
	session, err := sftptransport.Dial(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	t.Logf("SFTP connection: %s", time.Since(started))
	started = time.Now()
	if err := verifyRemoteDirs(&sftpFS{session: session}, account); err != nil {
		t.Fatal(err)
	}
	t.Logf("directory verification: %s", time.Since(started))
	started = time.Now()
	verified, err := osquota.DialVerifiedVolume(ctx, cfg, account, limit)
	if err != nil {
		t.Fatal(err)
	}
	defer verified.Close()
	t.Logf("verified SFTP connection: %s", time.Since(started))
}

func TestDedicatedVolumeRoundTrip(t *testing.T) {
	cfg, account, limit := liveVolumeConfig(t)
	store, err := NewWithLimit(cfg, account, limit)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 480*time.Second)
	defer cancel()
	key := index.Key{Dimension: "overworld", RegionX: 100000000 + time.Now().UnixNano()%100000000, RegionZ: 100000000}
	if _, err := store.Verify(ctx, key, string(bytes.Repeat([]byte("a"), 64))); !errors.Is(err, objectstore.ErrObjectAbsent) {
		t.Fatalf("test object is not confirmed absent: %v", err)
	}
	source := testutil.PrivateDir(t)
	for _, component := range []string{"region", "entities", "poi"} {
		if err := os.Mkdir(filepath.Join(source, component), 0700); err != nil {
			t.Fatal(err)
		}
		name := filepath.Join(source, component, fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ))
		if err := os.WriteFile(name, make([]byte, 8192), 0600); err != nil {
			t.Fatal(err)
		}
	}
	started := time.Now()
	manifest, err := store.Put(ctx, source, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("synthetic bundle uploaded and verified in %s", time.Since(started))
	t.Cleanup(func() {
		if err := store.RemoveVerified(context.Background(), key, manifest.BundleSHA256); err != nil {
			t.Errorf("clean up verified test object: %v", err)
		}
	})
	ledger, err := localspace.Open(filepath.Join(source, "ledger.db"), 15<<30)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := ledger.Close(); err != nil {
			t.Errorf("close recall ledger: %v", err)
		}
	})
	started = time.Now()
	prepared, err := store.Fetch(ctx, key, source, manifest.BundleSHA256, ledger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := prepared.Cleanup(); err != nil {
			t.Errorf("clean up synthetic recall: %v", err)
		}
	})
	for _, file := range manifest.Files {
		name := filepath.Join(file.Component, file.Filename)
		want, err := os.ReadFile(filepath.Join(source, name))
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(prepared.Path, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("recalled synthetic member differs: %v", err)
		}
	}
	t.Logf("synthetic bundle recalled and compared in %s", time.Since(started))
	usage, err := store.MeasureAccountUsage(ctx, account)
	if err != nil || usage.Tier2LogicalBytes < manifest.RawBytes || usage.FreeBytes == 0 || usage.MeasuredAt.IsZero() {
		t.Fatalf("measure dedicated volume: %+v, %v", usage, err)
	}
	lease, err := store.HoldVerified(ctx, localspace.Reference{Source: "tier2", Dimension: key.Dimension,
		RegionX: key.RegionX, RegionZ: key.RegionZ, BundleSHA256: manifest.BundleSHA256})
	if err != nil {
		t.Fatal(err)
	}
	t.Log("synthetic bundle synced and held")
	blocked, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	err = store.RemoveVerified(blocked, key, manifest.BundleSHA256)
	stop()
	if err == nil {
		t.Fatal("removed a held object")
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(ctx, key, manifest.BundleSHA256); err != nil {
		t.Fatal(err)
	}

	base := testutil.PrivateDir(t)
	backing, visible := map[string]string{}, map[string]string{}
	for _, dim := range []string{"overworld", "nether", "end"} {
		backing[dim] = filepath.Join(base, "backing-"+dim)
		world := filepath.Join(base, "world-"+dim)
		visible[dim] = world
		if dim == "nether" {
			visible[dim] = filepath.Join(world, "DIM-1")
		} else if dim == "end" {
			visible[dim] = filepath.Join(world, "DIM1")
		}
		for _, component := range []string{"region", "entities", "poi"} {
			for _, root := range []string{backing[dim], visible[dim]} {
				if err := os.MkdirAll(filepath.Join(root, component), 0700); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := os.WriteFile(filepath.Join(world, "level.dat"), []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	region := index.Region{Key: key, Filename: fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ),
		RawBytes: manifest.RawBytes, SHA256: manifest.BundleSHA256, StoredSHA256: manifest.BundleSHA256,
		Tier: index.USA, State: index.Warm, RemoteReady: true}
	stage := testutil.PrivateDir(t)
	streamLedger, err := localspace.Open(filepath.Join(stage, "space.db"), 15<<30)
	if err != nil {
		t.Fatal(err)
	}
	defer streamLedger.Close()
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := tierexport.Stream(ctx, []index.Region{region}, store, streamLedger, stage, backing, visible, writer)
		_ = writer.CloseWithError(err)
		done <- err
	}()
	received := filepath.Join(base, "snapshot.tar")
	digest, verifyErr := tierexport.ReceiveStream(ctx, reader, received, 1<<20, 1<<20)
	_ = reader.CloseWithError(verifyErr)
	if err := errors.Join(verifyErr, <-done); err != nil {
		t.Fatal(err)
	}
	if len(digest) != 64 {
		t.Fatal("received snapshot digest is missing")
	}
	archive, err := os.Open(received)
	if err != nil {
		t.Fatal(err)
	}
	restoreErr := tierexport.RestoreStream(ctx, archive, filepath.Join(base, "restored"), 1<<20, 1<<20)
	if err := errors.Join(restoreErr, archive.Close()); err != nil {
		t.Fatal(err)
	}
	t.Log("retained and restored a streamed snapshot using the synthetic SFTP bundle")
}
