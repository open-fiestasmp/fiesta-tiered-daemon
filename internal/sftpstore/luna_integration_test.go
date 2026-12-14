//go:build luna_integration

package sftpstore

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
)

func TestLunaSFTPRoundTrip(t *testing.T) {
	address := requiredEnv(t, "FIESTA_TIER2_TEST_ADDRESS")
	username := requiredEnv(t, "FIESTA_TIER2_TEST_USERNAME")
	identity := requiredEnv(t, "FIESTA_TIER2_TEST_IDENTITY")
	hostKey := requiredEnv(t, "FIESTA_TIER2_TEST_HOSTKEY_SHA256")
	parent := requiredEnv(t, "FIESTA_TIER2_TEST_PARENT")

	config := sftptransport.Config{
		Address:        address,
		Username:       username,
		IdentityFile:   identity,
		HostKeySHA256:  hostKey,
		Root:           parent,
		ConnectTimeout: 10 * time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	phaseStart := time.Now()

	var suffix [16]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	testRoot := path.Join(parent, ".tier2-integration-"+hex.EncodeToString(suffix[:]))
	session, err := sftptransport.Dial(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	parentInfo, err := session.SFTP.Lstat(parent)
	if err != nil {
		_ = session.Close()
		t.Fatal(err)
	}
	if !parentInfo.IsDir() || parentInfo.Mode()&os.ModeSymlink != 0 {
		_ = session.Close()
		t.Fatal("integration parent is not a real directory")
	}
	if _, err := session.SFTP.Lstat(testRoot); err == nil {
		_ = session.Close()
		t.Fatal("random integration path already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		_ = session.Close()
		t.Fatalf("check random integration path: %v", err)
	}
	if err := session.SFTP.Mkdir(testRoot); err != nil {
		_ = session.Close()
		t.Fatal(err)
	}
	defer removeLunaTestRoot(t, config, testRoot)
	defer session.Close()
	probePath := path.Join(testRoot, "close-probe")
	probe, err := session.SFTP.Create(probePath)
	if err != nil {
		t.Fatal(err)
	}
	probeData := make([]byte, 3*4096)
	probeData[31*4+2] = 2
	probeData[31*4+3] = 1
	binary.BigEndian.PutUint32(probeData[2*4096:2*4096+4], 1)
	probeData[2*4096+4] = 0x82
	if _, err := probe.Write(probeData); err != nil {
		t.Fatal(err)
	}
	if err := session.SFTP.Chmod(probePath, 0600); err != nil {
		t.Fatal(err)
	}
	if err := session.SFTP.Chtimes(probePath, time.Now(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := probe.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	if err := session.SFTP.Remove(probePath); err != nil {
		t.Fatal(err)
	}
	_ = session.Close()
	t.Logf("connection and SFTP probe: %s", time.Since(phaseStart))

	testConfig := config
	testConfig.Root = testRoot
	store, err := New(testConfig)
	if err != nil {
		t.Fatal(err)
	}
	key := index.Key{Dimension: "overworld", RegionX: 0, RegionZ: 0}
	source := t.TempDir()
	writeIntegrationRegion(t, source, key)

	phaseStart = time.Now()
	manifest, err := store.Put(ctx, source, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Put: %s", time.Since(phaseStart))
	phaseStart = time.Now()
	verified, err := store.Verify(ctx, key, manifest.BundleSHA256)
	if err != nil || verified.BundleSHA256 != manifest.BundleSHA256 {
		t.Fatalf("remote verification: manifest=%q err=%v", verified.BundleSHA256, err)
	}
	t.Logf("Verify: %s", time.Since(phaseStart))
	phaseStart = time.Now()

	usage, err := store.MeasureAccountUsage(ctx, testRoot)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("usage scan: %s", time.Since(phaseStart))
	if usage.Tier2LogicalBytes <= manifest.RawBytes || usage.ExternalLogicalBytes != 0 || usage.Files != int64(len(manifest.Files)+1) || usage.FreeBytes == 0 {
		t.Fatalf("unexpected remote usage snapshot: %+v", usage)
	}

	phaseStart = time.Now()
	store.minFreeBytes = 0 // Local reserve behavior is covered by TestFetchPreservesMinimumLocalReserve.
	prepared, err := store.Fetch(ctx, key, t.TempDir(), manifest.BundleSHA256)
	if err != nil {
		t.Fatal(err)
	}
	fetched, scanErr := bundle.ScanRegion(ctx, prepared.Path, key)
	cleanupErr := prepared.Cleanup()
	if scanErr != nil {
		t.Fatal(scanErr)
	}
	if cleanupErr != nil {
		t.Fatal(cleanupErr)
	}
	fetchedManifest, err := makeManifest(key, fetched)
	if err != nil || fetchedManifest.BundleSHA256 != manifest.BundleSHA256 {
		t.Fatalf("fetched bundle hash=%q, want %q; err=%v", fetchedManifest.BundleSHA256, manifest.BundleSHA256, err)
	}
	t.Logf("Fetch and local hash check: %s", time.Since(phaseStart))

	phaseStart = time.Now()
	if err := store.RemoveVerified(ctx, key, manifest.BundleSHA256); err != nil {
		t.Fatal(err)
	}
	t.Logf("RemoveVerified: %s", time.Since(phaseStart))
	if _, err := store.Verify(ctx, key, manifest.BundleSHA256); err == nil {
		t.Fatal("remote object remained after verified removal")
	}
}

func requiredEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is required for luna_integration tests", name)
	}
	return value
}

func writeIntegrationRegion(t *testing.T, root string, key index.Key) {
	t.Helper()
	region := make([]byte, 3*4096)
	const slot = 31
	region[slot*4+2] = 2
	region[slot*4+3] = 1
	binary.BigEndian.PutUint32(region[2*4096:2*4096+4], 1)
	region[2*4096+4] = 0x82
	sidecar := fmt.Sprintf("c.%d.%d.mcc", key.RegionX*32+31, key.RegionZ*32)
	for _, component := range []string{"region", "entities", "poi"} {
		componentDir := filepath.Join(root, component)
		if err := os.MkdirAll(componentDir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(componentDir, fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ)), region, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(componentDir, sidecar), []byte("luna sftp integration fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func removeLunaTestRoot(t *testing.T, config sftptransport.Config, testRoot string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	session, err := sftptransport.Dial(ctx, config)
	if err != nil {
		t.Errorf("connect to clean up integration path: %v", err)
		return
	}
	defer session.Close()
	if err := session.SFTP.RemoveAll(testRoot); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Errorf("remove integration path: %v", err)
	}
}
