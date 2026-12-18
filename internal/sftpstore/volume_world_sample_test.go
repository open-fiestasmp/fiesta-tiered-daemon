package sftpstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

// This opt-in test copies a small stable local bundle and transfers only the
// copy under an isolated synthetic key. The source is never modified.
func TestDedicatedVolumeWorldSample(t *testing.T) {
	root := os.Getenv("FIESTA_TEST_SAMPLE_DIMENSION_ROOT")
	if root == "" {
		t.Skip("requires an explicitly selected read-only dimension root")
	}
	cfg, account, limit := liveVolumeConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 480*time.Second)
	defer cancel()
	started := time.Now()
	inventory, err := bundle.Discover(ctx, root, "overworld")
	if err != nil {
		t.Fatal(err)
	}
	var source []index.BundleFile
	for _, key := range inventory.Keys() {
		paths, err := inventory.Paths(key)
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) != 3 {
			continue
		}
		var size int64
		eligible := true
		for _, path := range paths {
			info, err := os.Lstat(path)
			if err != nil || !info.Mode().IsRegular() || !strings.HasSuffix(path, ".mca") || info.Size() <= 0 || info.Size() > (4<<20)-size {
				eligible = false
				break
			}
			size += info.Size()
		}
		if !eligible || size < 64<<10 {
			continue
		}
		source, err = inventory.Scan(ctx, key)
		if err == nil {
			break
		}
		source = nil // A live file changed during the read. Try another bundle.
	}
	if len(source) == 0 {
		t.Fatal("no stable small sample found")
	}
	t.Logf("selected a stable sample in %s", time.Since(started))
	key := index.Key{Dimension: "overworld", RegionX: 100000000 + time.Now().UnixNano()%100000000, RegionZ: 100000000}
	store, err := NewWithLimit(cfg, account, limit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Verify(ctx, key, strings.Repeat("a", 64)); !errors.Is(err, objectstore.ErrObjectAbsent) {
		t.Fatalf("synthetic key is not confirmed absent: %v", err)
	}
	copyRoot := testutil.PrivateDir(t)
	for _, component := range []string{"region", "entities", "poi"} {
		if err := os.Mkdir(filepath.Join(copyRoot, component), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range source {
		in, err := os.Open(filepath.Join(root, file.Component, file.Filename))
		if err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ)
		out, err := os.OpenFile(filepath.Join(copyRoot, file.Component, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			in.Close()
			t.Fatal(err)
		}
		hash := sha256.New()
		n, copyErr := io.Copy(io.MultiWriter(out, hash), in)
		closeErr := errors.Join(in.Close(), out.Close())
		if copyErr != nil || closeErr != nil || n != file.RawBytes || hex.EncodeToString(hash.Sum(nil)) != file.SHA256 {
			t.Fatalf("source changed while copying: %v", errors.Join(copyErr, closeErr))
		}
	}
	copied, err := bundle.ScanRegion(ctx, copyRoot, key)
	if err != nil {
		t.Fatal(err)
	}
	expected := index.BundleManifestHash(copied)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		if err := store.RemoveVerified(cleanupCtx, key, expected); err != nil {
			t.Errorf("remove verified synthetic sample: %v", err)
		}
	})
	started = time.Now()
	manifest, err := store.PutBounded(ctx, copyRoot, key, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("uploaded and verified sample in %s", time.Since(started))
	if len(manifest.Files) != len(source) {
		t.Fatal("sample manifest does not contain every copied file")
	}
	ledger, err := localspace.Open(filepath.Join(copyRoot, "ledger.db"), 15<<30)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	started = time.Now()
	prepared, err := store.Fetch(ctx, key, copyRoot, manifest.BundleSHA256, ledger)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("downloaded and verified sample in %s", time.Since(started))
	t.Cleanup(func() {
		if err := prepared.Cleanup(); err != nil {
			t.Errorf("clean up sample recall: %v", err)
		}
	})
	for _, file := range manifest.Files {
		got, err := os.Open(filepath.Join(prepared.Path, file.Component, file.Filename))
		if err != nil {
			t.Fatal(err)
		}
		hash := sha256.New()
		n, readErr := io.Copy(hash, got)
		closeErr := got.Close()
		if readErr != nil || closeErr != nil || n != file.RawBytes || hex.EncodeToString(hash.Sum(nil)) != file.SHA256 {
			t.Fatalf("recalled sample differs: %v", errors.Join(readErr, closeErr))
		}
	}
	t.Logf("verified and recalled %d bytes across %d copied files", manifest.RawBytes, len(manifest.Files))
}
