package tier3archive

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

func TestPackUnpackPreservesWholeRegionBundle(t *testing.T) {
	zstd, err := exec.LookPath("zstd")
	if err != nil {
		t.Skip("zstd is not installed")
	}
	root := makeRegionFixture(t)
	key := index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1}
	packed, err := Pack(context.Background(), root, t.TempDir(), zstd, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(packed.Path) })
	if packed.CompressedSize <= 0 || !validHash(packed.CompressedHash) {
		t.Fatalf("invalid archive metadata: %+v", packed)
	}
	prepared, err := Unpack(context.Background(), packed.Path, t.TempDir(), zstd, key, packed.CompressedHash, packed.Manifest.BundleSHA256, testLedger(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Cleanup() })
	if prepared.Manifest.BundleSHA256 != packed.Manifest.BundleSHA256 || len(prepared.Manifest.Files) != len(packed.Manifest.Files) {
		t.Fatalf("restored manifest differs: got %+v, want %+v", prepared.Manifest, packed.Manifest)
	}
	for _, file := range packed.Manifest.Files {
		got, err := os.ReadFile(filepath.Join(prepared.Path, file.Component, file.Filename))
		if err != nil {
			t.Fatal(err)
		}
		want, err := os.ReadFile(filepath.Join(root, file.Component, file.Filename))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("restored file %s/%s differs", file.Component, file.Filename)
		}
	}
}

func TestUnpackRejectsWrongArchiveHashAndInsufficientReserve(t *testing.T) {
	zstd, err := exec.LookPath("zstd")
	if err != nil {
		t.Skip("zstd is not installed")
	}
	root := makeRegionFixture(t)
	key := index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1}
	packed, err := Pack(context.Background(), root, t.TempDir(), zstd, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(packed.Path) })
	if _, err := Unpack(context.Background(), packed.Path, t.TempDir(), zstd, key, "bad", packed.Manifest.BundleSHA256, testLedger(t, 1)); err == nil {
		t.Fatal("accepted an invalid archive hash")
	}
	if _, err := Unpack(context.Background(), packed.Path, t.TempDir(), zstd, key, packed.CompressedHash, packed.Manifest.BundleSHA256, testLedger(t, 1<<62)); err == nil {
		t.Fatal("accepted a restore that exceeds the disk reserve")
	}
}

func TestReadTarRejectsUnexpectedPath(t *testing.T) {
	root := makeRegionFixture(t)
	key := index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1}
	files, err := bundle.ScanRegion(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := newManifest(key, files)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	w := tar.NewWriter(&archive)
	if err := w.WriteHeader(&tar.Header{Name: manifestName, Mode: 0600, Size: int64(len(data)), Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteHeader(&tar.Header{Name: "../escape", Mode: 0600, Size: 1, Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	stage := t.TempDir()
	var prepared objectstore.Prepared
	err = readTar(context.Background(), bytes.NewReader(archive.Bytes()), stage, key, manifest.BundleSHA256, testLedger(t, 1), &prepared)
	if prepared.Path != "" {
		defer prepared.Cleanup()
	}
	if err == nil {
		t.Fatal("accepted an unexpected archive path")
	}
	if _, statErr := os.Stat(filepath.Join(filepath.Dir(stage), "escape")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("unexpected archive entry escaped staging directory: %v", statErr)
	}
}

func makeRegionFixture(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	key := index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1}
	for _, component := range []string{"region", "entities", "poi"} {
		dir := filepath.Join(root, component)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "r.-1.-1.mca"), externalRegion(), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "c.-1.-32.mcc"), []byte(component+" sidecar"), 0640); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := bundle.ScanRegion(context.Background(), root, key); err != nil {
		t.Fatal(err)
	}
	return root
}

func externalRegion() []byte {
	data := make([]byte, 3*4096)
	const slot = 31
	data[slot*4+2] = 2
	data[slot*4+3] = 1
	binary.BigEndian.PutUint32(data[2*4096:2*4096+4], 1)
	data[2*4096+4] = 0x82
	return data
}

func testLedger(t *testing.T, reserve uint64) *localspace.Ledger {
	t.Helper()
	ledger, err := localspace.Open(filepath.Join(testutil.PrivateDir(t), "ledger.db"), reserve)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	return ledger
}
