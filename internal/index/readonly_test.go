//go:build linux

package index

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReadOnlyIndexDoesNotModifyDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	writer, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.InsertLocal(testRegion(2, -3, 8192)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := OpenReadOnly(path, Tier2HardLimit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Get(Key{Dimension: "overworld", RegionX: 2, RegionZ: -3}); err != nil {
		t.Fatal(err)
	}
	if err := reader.SetPinned(Key{Dimension: "overworld", RegionX: 2, RegionZ: -3}, true); err == nil {
		t.Fatal("read-only index accepted a write")
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil || string(before) != string(after) {
		t.Fatal("read-only index changed")
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Stat(path + suffix); !os.IsNotExist(err) {
			t.Fatalf("unexpected journal %s: %v", suffix, err)
		}
	}
}

func TestReadOnlyIndexRejectsUnresolvedState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "index.db")
	writer, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.ConfigureQuota(USA, Tier2HardLimit, Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := writer.ReconcileExternalUsage(USA, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := writer.TryReserve(USA, "unfinished", 100, false, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if reader, err := OpenReadOnly(path, 0); err == nil {
		reader.Close()
		t.Fatal("accepted pending reservation")
	}
	if err := os.WriteFile(path+"-wal", nil, 0600); err != nil {
		t.Fatal(err)
	}
	if reader, err := OpenReadOnly(path, 0); err == nil {
		reader.Close()
		t.Fatal("accepted a journal")
	}
}
