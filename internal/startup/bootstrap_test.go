package startup

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

type bootstrapGuard struct {
	held, denied bool
}

func (g *bootstrapGuard) AcquireOffline(_ context.Context, _ string, _ index.Key) (io.Closer, error) {
	if g.denied {
		return nil, errors.New("writers running")
	}
	g.held = true
	return closeBootstrapGuard{g}, nil
}

type closeBootstrapGuard struct{ guard *bootstrapGuard }

func (c closeBootstrapGuard) Close() error {
	c.guard.held = false
	return nil
}

func TestBootstrapUsesObservationTimeAndPreservesExistingRows(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "world")
	for _, component := range []string{"region", "entities", "poi"} {
		if err := os.MkdirAll(filepath.Join(root, component), 0700); err != nil {
			t.Fatal(err)
		}
	}
	terrain := make([]byte, 3*4096)
	terrain[2], terrain[3] = 2, 1
	binary.BigEndian.PutUint32(terrain[8192:8196], 1)
	terrain[8196] = 0x82
	files := map[string][]byte{
		"region/r.-1.-1.mca": make([]byte, 8192),
		"region/r.0.0.mca":   terrain,
		"region/c.0.0.mcc":   []byte("external"),
		"entities/r.0.0.mca": make([]byte, 8192),
		"poi/r.0.0.mca":      make([]byte, 8192),
	}
	old := time.Now().Add(-60 * 24 * time.Hour).Truncate(time.Second)
	for name, contents := range files {
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, contents, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	owner, err := AcquireOwner(filepath.Join(dir, "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	db, err := index.Open(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	guard := &bootstrapGuard{denied: true}
	ctx := context.Background()
	if _, err := BootstrapDimension(ctx, owner, guard, db, root, "overworld"); err == nil {
		t.Fatal("bootstrap accepted running writers")
	}
	guard.denied = false
	before := time.Now()
	result, err := BootstrapDimension(ctx, owner, guard, db, root, "overworld")
	if err != nil || result.Inserted != 2 || guard.held {
		t.Fatalf("bootstrap = %+v, %v, held %v", result, err, guard.held)
	}
	key := index.Key{Dimension: "overworld"}
	region, err := db.Get(key)
	if err != nil || region.LastAccessed.Before(before) || !region.LastModified.Equal(old) {
		t.Fatalf("region = %+v, %v", region, err)
	}
	manifest, err := db.Manifest(key)
	if err != nil || len(manifest) != 4 || index.BundleManifestHash(manifest) != region.SHA256 {
		t.Fatalf("manifest = %+v, %v", manifest, err)
	}
	if err := db.SetPinned(key, true); err != nil {
		t.Fatal(err)
	}
	result, err = BootstrapDimension(ctx, owner, guard, db, root, "overworld")
	if err != nil || result.Inserted != 0 || result.Existing != 2 {
		t.Fatalf("repeat bootstrap = %+v, %v", result, err)
	}
	region, err = db.Get(key)
	if err != nil || !region.Pinned || region.SHA256 != index.BundleManifestHash(manifest) {
		t.Fatalf("existing region changed: %+v, %v", region, err)
	}
	if candidates, err := db.EvictionCandidates(time.Now().Add(-time.Hour), 10); err != nil || len(candidates) != 0 {
		t.Fatalf("recently observed regions selected: %+v, %v", candidates, err)
	}
}

func TestBootstrapRejectsOrphanAndUnsafeFiles(t *testing.T) {
	for _, name := range []string{"entities/r.2.3.mca", "region/r.02.3.mca", "region/c.64.96.mcc"} {
		t.Run(strings.ReplaceAll(name, "/", "_"), func(t *testing.T) {
			dir := t.TempDir()
			root := filepath.Join(dir, "world")
			for _, component := range []string{"region", "entities"} {
				if err := os.MkdirAll(filepath.Join(root, component), 0700); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(root, name), make([]byte, 8192), 0600); err != nil {
				t.Fatal(err)
			}
			inventory, err := bundle.Discover(context.Background(), root, "overworld")
			if err == nil {
				_, err = inventory.Scan(context.Background(), index.Key{Dimension: "overworld", RegionX: 2, RegionZ: 3})
			}
			if err == nil {
				t.Fatal("unsafe inventory was accepted")
			}
		})
	}
}

func TestBootstrapResumesWithoutOverwritingAndRejectsRemoteConflict(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "world")
	if err := os.MkdirAll(filepath.Join(root, "region"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"r.0.0.mca", "r.1.0.mca"} {
		if err := os.WriteFile(filepath.Join(root, "region", name), make([]byte, 8192), 0600); err != nil {
			t.Fatal(err)
		}
	}
	owner, err := AcquireOwner(filepath.Join(dir, "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	db, err := index.Open(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	guard := &bootstrapGuard{}
	ctx := context.Background()
	if err := os.WriteFile(filepath.Join(root, "region", "r.1.0.mca"), []byte("short"), 0600); err != nil {
		t.Fatal(err)
	}
	result, err := BootstrapDimension(ctx, owner, guard, db, root, "overworld")
	if err == nil || result.Inserted != 1 || guard.held {
		t.Fatalf("interrupted bootstrap = %+v, %v, held %v", result, err, guard.held)
	}
	if err := os.WriteFile(filepath.Join(root, "region", "r.1.0.mca"), make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	result, err = BootstrapDimension(ctx, owner, guard, db, root, "overworld")
	if err != nil || result.Inserted != 1 || result.Existing != 1 {
		t.Fatalf("resumed bootstrap = %+v, %v", result, err)
	}
	key := index.Key{Dimension: "overworld"}
	if err := db.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.BeginMove(key, index.USA, time.Now()); err != nil {
		t.Fatal(err)
	}
	result, err = BootstrapDimension(ctx, owner, guard, db, root, "overworld")
	if err == nil || result.Inserted != 0 || guard.held {
		t.Fatalf("conflicting state accepted: %+v, %v", result, err)
	}
}

func TestBootstrapRejectsMissingIndexedTerrain(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "world")
	if err := os.MkdirAll(filepath.Join(root, "region"), 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "region", "r.0.0.mca")
	if err := os.WriteFile(path, make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	owner, err := AcquireOwner(filepath.Join(dir, "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	db, err := index.Open(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	guard := &bootstrapGuard{}
	if _, err := BootstrapDimension(ctx, owner, guard, db, root, "overworld"); err != nil {
		t.Fatal(err)
	}
	previous, err := db.Get(index.Key{Dimension: "overworld"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "entities"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "entities", "r.0.0.mca"), make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := BootstrapDimension(ctx, owner, guard, db, root, "overworld"); err == nil || guard.held {
		t.Fatalf("missing terrain accepted or guard leaked: %v, %v", err, guard.held)
	}
	current, err := db.Get(previous.Key)
	if err != nil || current.SHA256 != previous.SHA256 || !current.LastAccessed.Equal(previous.LastAccessed) {
		t.Fatalf("indexed marker changed: %+v, %v", current, err)
	}
}
