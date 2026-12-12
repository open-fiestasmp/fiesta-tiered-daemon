package recall

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
)

type testGuard struct {
	paths  []string
	err    error
	closed int
}

func (g *testGuard) Acquire(_ context.Context, _ index.Key, paths []string) (Permit, error) {
	if g.err != nil {
		return nil, g.err
	}
	g.paths = append([]string(nil), paths...)
	return testPermit{close: func() error { g.closed++; return nil }}, nil
}

type testPermit struct{ close func() error }

func (p testPermit) Close() error { return p.close() }

type testTier3Fetcher struct {
	store      *objectstore.Store
	bundleHash string
}

func (f testTier3Fetcher) Fetch(ctx context.Context, key index.Key, region index.Region, staging string) (objectstore.Prepared, error) {
	if region.Tier != index.Drive || region.SHA256 != f.bundleHash {
		return objectstore.Prepared{}, errors.New("unexpected Tier 3 fixture metadata")
	}
	return f.store.Fetch(ctx, key, staging, f.bundleHash)
}

type recallFixture struct {
	manager *Manager
	db      *index.Store
	key     index.Key
	root    string
	want    []byte
	tier2   *objectstore.Store
	hash    string
}

func newRecallFixture(t *testing.T) recallFixture {
	t.Helper()
	base := t.TempDir()
	root := filepath.Join(base, "world")
	for _, component := range []string{"region", "entities", "poi"} {
		if err := os.MkdirAll(filepath.Join(root, component), 0755); err != nil {
			t.Fatal(err)
		}
	}
	key := index.Key{Dimension: "overworld", RegionX: -2, RegionZ: 4}
	terrain := make([]byte, 3*4096)
	location := 17 * 4
	terrain[location+2] = 2
	terrain[location+3] = 1
	binary.BigEndian.PutUint32(terrain[2*4096:2*4096+4], 1)
	terrain[2*4096+4] = 0x82
	regionPath := filepath.Join(root, "region", "r.-2.4.mca")
	if err := os.WriteFile(regionPath, terrain, 0644); err != nil {
		t.Fatal(err)
	}
	sidecar := []byte("oversized chunk payload")
	if err := os.WriteFile(filepath.Join(root, "region", "c.-47.128.mcc"), sidecar, 0644); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	db, err := index.OpenWithOptions(filepath.Join(base, "index", "region_index.db"), index.Options{Tier3Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.InsertLocal(index.Region{
		Key: key, Filename: "r.-2.4.mca", Tier: index.India, State: index.Active,
		RawBytes: 8192, StoredBytes: 8192, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		StoredSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		LastAccessed: now, LastModified: now, TierChanged: now,
	}); err != nil {
		t.Fatal(err)
	}
	files, err := bundle.ScanRegion(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ReplaceManifest(key, files); err != nil {
		t.Fatal(err)
	}
	tier2, err := objectstore.New(filepath.Join(base, "tier2"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := tier2.Put(context.Background(), root, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.ReconcileExternalUsage(index.USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := db.TryReserve(index.USA, "test-recall", manifest.RawBytes, false, now); err != nil {
		t.Fatal(err)
	}
	if err := db.BeginMove(key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	if err := db.ReadyMove(key, index.USA, manifest.RawBytes, manifest.BundleSHA256, manifest.BundleSHA256, "test-recall"); err != nil {
		t.Fatal(err)
	}
	if err := db.CommitMove(key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(regionPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "region", "c.-47.128.mcc")); err != nil {
		t.Fatal(err)
	}
	staging := filepath.Join(base, "incoming")
	if err := os.Mkdir(staging, 0700); err != nil {
		t.Fatal(err)
	}
	guard := &testGuard{}
	manager, err := New(db, tier2, guard, map[string]string{"overworld": root, "nether": filepath.Join(base, "nether"), "end": filepath.Join(base, "end")}, staging)
	if err != nil {
		t.Fatal(err)
	}
	for _, dimension := range []string{"nether", "end"} {
		if err := os.Mkdir(manager.Roots[dimension], 0755); err != nil {
			t.Fatal(err)
		}
	}
	return recallFixture{manager: manager, db: db, key: key, root: root, want: terrain, tier2: tier2, hash: manifest.BundleSHA256}
}

func moveFixtureToTier3(t *testing.T, fixture recallFixture) {
	t.Helper()
	region, err := fixture.db.Get(fixture.key)
	if err != nil {
		t.Fatal(err)
	}
	if region.Tier != index.USA || region.State != index.Warm {
		t.Fatalf("fixture is not Tier 2 warm: %#v", region)
	}
	now := time.Now().UTC()
	const archiveSize int64 = 4096
	archiveHash := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	if err := fixture.db.ConfigureQuota(index.Drive, index.Tier3HardLimit, index.Tier3HardLimit, 0); err != nil {
		t.Fatal(err)
	}
	if err := fixture.db.ReconcileExternalUsage(index.Drive, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := fixture.db.TryReserve(index.Drive, "test-tier3", archiveSize, false, now); err != nil {
		t.Fatal(err)
	}
	if err := fixture.db.BeginMove(fixture.key, index.Drive, now); err != nil {
		t.Fatal(err)
	}
	if err := fixture.db.ReadyMoveExternal(fixture.key, archiveSize, fixture.hash, archiveHash, "test-tier3", archiveSize, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := fixture.db.CommitMove(fixture.key, index.Drive, now); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreInstallsVerifiedBundleAndCommitsLast(t *testing.T) {
	fixture := newRecallFixture(t)
	result, err := fixture.manager.Restore(context.Background(), fixture.key)
	if err != nil {
		t.Fatal(err)
	}
	if result.State != index.Active || result.RawBytes <= 8192 || result.BundleHash == "" {
		t.Fatalf("restore result = %#v", result)
	}
	got, err := fixture.db.Get(fixture.key)
	if err != nil || got.Tier != index.India || got.State != index.Active || got.RemoteReady || got.PendingReady {
		t.Fatalf("index after restore = %#v, err=%v", got, err)
	}
	data, err := os.ReadFile(filepath.Join(fixture.root, "region", "r.-2.4.mca"))
	if err != nil || string(data) != string(fixture.want) {
		t.Fatalf("restored terrain differs: %v", err)
	}
	guard := fixture.manager.Guard.(*testGuard)
	if guard.closed != 1 || len(guard.paths) != 2 {
		t.Fatalf("guard close=%d paths=%v", guard.closed, guard.paths)
	}
}

func TestRestoreRetriesMatchingPartialInstall(t *testing.T) {
	fixture := newRecallFixture(t)
	prepared, err := fixture.manager.Tier2.Fetch(context.Background(), fixture.key, fixture.manager.StagingRoot, func() string {
		region, getErr := fixture.db.Get(fixture.key)
		if getErr != nil {
			t.Fatal(getErr)
		}
		return region.StoredSHA256
	}())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(prepared.Path, "region", "r.-2.4.mca")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_ = prepared.Cleanup()
	files, err := fixture.db.Manifest(fixture.key)
	if err != nil {
		t.Fatal(err)
	}
	var terrain index.BundleFile
	for _, file := range files {
		if file.Component == "region" && file.Filename == "r.-2.4.mca" {
			terrain = file
		}
	}
	if err := fixture.manager.Index.BeginRecall(fixture.key, time.Now()); err != nil {
		t.Fatal(err)
	}
	local := filepath.Join(fixture.root, "region", "r.-2.4.mca")
	if err := os.WriteFile(local, data, os.FileMode(terrain.Mode)); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(local, terrain.ModTime, terrain.ModTime); err != nil {
		t.Fatal(err)
	}
	result, err := fixture.manager.Restore(context.Background(), fixture.key)
	if err != nil || !result.Recovered || result.State != index.Active {
		t.Fatalf("retry result=%#v, err=%v", result, err)
	}
}

func TestRestoreRefusesConflictingLocalFileAndKeepsRecallMarker(t *testing.T) {
	fixture := newRecallFixture(t)
	path := filepath.Join(fixture.root, "region", "r.-2.4.mca")
	if err := os.WriteFile(path, make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.manager.Restore(context.Background(), fixture.key); err == nil {
		t.Fatal("restore overwrote a conflicting local region")
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.State != index.RecallingT1 || !region.RemoteReady {
		t.Fatalf("failed restore state=%#v, err=%v", region, err)
	}
}

func TestRestoreGuardFailureLeavesRemoteMarkerAndRetries(t *testing.T) {
	fixture := newRecallFixture(t)
	guard := fixture.manager.Guard.(*testGuard)
	guard.err = errors.New("writer barrier is busy")
	if _, err := fixture.manager.Restore(context.Background(), fixture.key); err == nil {
		t.Fatal("restore continued without the file-writer barrier")
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.State != index.RecallingT1 || !region.RemoteReady {
		t.Fatalf("guard failure state=%#v, err=%v", region, err)
	}
	guard.err = nil
	if _, err := fixture.manager.Restore(context.Background(), fixture.key); err != nil {
		t.Fatalf("retry after guard release: %v", err)
	}
}

func TestReconcileCompletesInterruptedTier2Recall(t *testing.T) {
	fixture := newRecallFixture(t)
	if err := fixture.db.BeginRecall(fixture.key, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := fixture.manager.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.Tier != index.India || region.State != index.Active || region.RemoteReady {
		t.Fatalf("reconciled region = %#v, err=%v", region, err)
	}
}

func TestRestoreTier3UsesArchiveFetcherAndKeepsIndexColdWithoutIt(t *testing.T) {
	fixture := newRecallFixture(t)
	moveFixtureToTier3(t, fixture)
	if _, err := fixture.manager.Restore(context.Background(), fixture.key); err == nil {
		t.Fatal("Tier 3 recall proceeded without a configured fetcher")
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.Tier != index.Drive || region.State != index.Cold || !region.RemoteReady {
		t.Fatalf("unconfigured Tier 3 recall changed authority: %#v, err=%v", region, err)
	}

	fixture.manager.Tier3 = testTier3Fetcher{store: fixture.tier2, bundleHash: fixture.hash}
	result, err := fixture.manager.Restore(context.Background(), fixture.key)
	if err != nil {
		t.Fatal(err)
	}
	if result.State != index.Active || result.BundleHash != fixture.hash {
		t.Fatalf("Tier 3 restore result = %#v", result)
	}
	region, err = fixture.db.Get(fixture.key)
	if err != nil || region.Tier != index.India || region.State != index.Active || region.RemoteReady {
		t.Fatalf("Tier 3 recall did not commit local authority: %#v, err=%v", region, err)
	}
	if _, err := os.Stat(filepath.Join(fixture.root, "region", "r.-2.4.mca")); err != nil {
		t.Fatalf("restored terrain is unavailable: %v", err)
	}
}

func TestReconcileCompletesInterruptedTier3Recall(t *testing.T) {
	fixture := newRecallFixture(t)
	moveFixtureToTier3(t, fixture)
	fixture.manager.Tier3 = testTier3Fetcher{store: fixture.tier2, bundleHash: fixture.hash}
	if err := fixture.db.BeginRecall(fixture.key, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := fixture.manager.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.Tier != index.India || region.State != index.Active || region.RemoteReady {
		t.Fatalf("Tier 3 startup recovery result = %#v, err=%v", region, err)
	}
}

func TestRestoreRequiresContextBeforeStateTransition(t *testing.T) {
	fixture := newRecallFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := fixture.manager.Restore(ctx, fixture.key); !errors.Is(err, context.Canceled) {
		t.Fatalf("restore error=%v, want canceled", err)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.State != index.Warm {
		t.Fatalf("canceled restore changed state: %#v, err=%v", region, err)
	}
}

func TestValidatePreparedPathRestrictsCleanupToPrivateStagingChild(t *testing.T) {
	root := t.TempDir()
	staging := filepath.Join(root, "staging")
	if err := os.Mkdir(staging, 0700); err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(staging, "fetch")
	if err := os.Mkdir(stage, 0700); err != nil {
		t.Fatal(err)
	}
	if err := validatePreparedPath(staging, stage); err != nil {
		t.Fatalf("valid stage rejected: %v", err)
	}
	if err := validatePreparedPath(staging, root); err == nil {
		t.Fatal("staging parent accepted as a prepared bundle")
	}
	if err := validatePreparedPath(staging, filepath.Join(root, "outside")); err == nil {
		t.Fatal("path outside staging accepted")
	}
	link := filepath.Join(staging, "link")
	if err := os.Symlink(stage, link); err != nil {
		t.Fatal(err)
	}
	if err := validatePreparedPath(staging, link); err == nil {
		t.Fatal("symlinked prepared path accepted")
	}
}
