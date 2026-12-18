package bundle

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

func TestScanRegionBounded(t *testing.T) {
	root := t.TempDir()
	key := index.Key{Dimension: "overworld", RegionX: 1, RegionZ: 2}
	for _, component := range []string{"region", "entities"} {
		dir := filepath.Join(root, component)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "r.1.2.mca"), make([]byte, 8192), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, limit := range []int64{1, 8192, 16383} {
		if _, err := ScanRegionBounded(context.Background(), root, key, limit); !errors.Is(err, ErrRegionTooLarge) {
			t.Fatalf("limit %d: %v", limit, err)
		}
	}
	files, err := ScanRegionBounded(context.Background(), root, key, 16384)
	if err != nil || len(files) != 2 {
		t.Fatalf("exact limit: %d files, %v", len(files), err)
	}
	if _, err := ScanRegionBounded(context.Background(), root, key, 0); err == nil {
		t.Fatal("accepted a nonpositive limit")
	}
	// An oversized, invalid header must be rejected before the header is read.
	if err := os.Truncate(filepath.Join(root, "region", "r.1.2.mca"), 1<<30); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(filepath.Join(root, "region", "r.1.2.mca"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := file.WriteAt([]byte{255, 255, 255, 1}, 0)
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		t.Fatalf("write invalid header: %v, %v", writeErr, closeErr)
	}
	if _, err := ScanRegionBounded(context.Background(), root, key, 1024); !errors.Is(err, ErrRegionTooLarge) {
		t.Fatalf("oversized sparse file: %v", err)
	}
}

func TestScanRegionRejectsNamedPipe(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "region")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(dir, "r.1.2.mca"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ScanRegionBounded(context.Background(), root, index.Key{Dimension: "overworld", RegionX: 1, RegionZ: 2}, 8192); err == nil {
		t.Fatal("accepted a named pipe")
	}
}

func TestScanRegionCollectsTerrainEntitiesPOIAndOversizedFiles(t *testing.T) {
	root := t.TempDir()
	key := index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1}
	for _, component := range components {
		dir := filepath.Join(root, component)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "r.-1.-1.mca"), externalRegion(), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "c.-1.-32.mcc"), []byte(component), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "region", "r.0.0.mca"), make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}

	files, err := ScanRegion(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 6 {
		t.Fatalf("bundle contains %d files, want 6", len(files))
	}
	componentsFound := map[string]int{}
	for _, file := range files {
		componentsFound[file.Component]++
		if file.RawBytes <= 0 || len(file.SHA256) != 64 {
			t.Fatalf("scanner returned incomplete metadata: %+v", file)
		}
	}
	for _, component := range components {
		if componentsFound[component] != 2 {
			t.Fatalf("component %q has %d files, want 2", component, componentsFound[component])
		}
	}
}

func TestScanRegionRejectsMissingOversizedChunk(t *testing.T) {
	root := t.TempDir()
	regionDir := filepath.Join(root, "region")
	if err := os.MkdirAll(regionDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(regionDir, "r.-1.-1.mca"), externalRegion(), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := ScanRegion(context.Background(), root, index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1})
	if err == nil {
		t.Fatal("region with a missing external chunk was accepted")
	}
}

func TestScanRegionRejectsInvalidSectorHeader(t *testing.T) {
	root := t.TempDir()
	regionDir := filepath.Join(root, "region")
	if err := os.MkdirAll(regionDir, 0700); err != nil {
		t.Fatal(err)
	}
	bad := make([]byte, 8192)
	bad[2], bad[3] = 2, 1
	if err := os.WriteFile(filepath.Join(regionDir, "r.1.2.mca"), bad, 0600); err != nil {
		t.Fatal(err)
	}
	_, err := ScanRegion(context.Background(), root, index.Key{Dimension: "end", RegionX: 1, RegionZ: 2})
	if err == nil {
		t.Fatal("region with an out-of-file sector was accepted")
	}
}

func TestScanRegionRejectsSymlinkedBundleMember(t *testing.T) {
	root := t.TempDir()
	regionDir := filepath.Join(root, "region")
	if err := os.MkdirAll(regionDir, 0700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside.mca")
	if err := os.WriteFile(outside, make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(regionDir, "r.1.2.mca")); err != nil {
		t.Fatal(err)
	}
	_, err := ScanRegion(context.Background(), root, index.Key{Dimension: "nether", RegionX: 1, RegionZ: 2})
	if err == nil {
		t.Fatal("symlinked terrain file was accepted")
	}
}

func TestScanRegionRejectsNonCanonicalCoordinateNames(t *testing.T) {
	root := t.TempDir()
	regionDir := filepath.Join(root, "region")
	if err := os.MkdirAll(regionDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(regionDir, "r.01.2.mca"), make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := ScanRegion(context.Background(), root, index.Key{Dimension: "end", RegionX: 1, RegionZ: 2})
	if err == nil {
		t.Fatal("non-canonical terrain filename was accepted")
	}
}

func TestIsRegionMemberRejectsMalformedRegionAliases(t *testing.T) {
	key := index.Key{Dimension: "overworld", RegionX: 0, RegionZ: 0}
	for _, name := range []string{"r.0.bad.mca", "r.0.0.extra.mca", "c.0.bad.mcc", "c.0.0.extra.mcc"} {
		if _, err := IsRegionMember(name, key); err == nil {
			t.Errorf("malformed region member %q was ignored", name)
		}
	}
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
