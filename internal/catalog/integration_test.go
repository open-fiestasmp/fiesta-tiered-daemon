package catalog_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/catalog"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/recall"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/startup"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
)

type fixture struct {
	root, stage string
	key         index.Key
	db          *index.Store
	store       *objectstore.Store
	ledger      *localspace.Ledger
	restorer    *recall.Restorer
	files       map[string][]byte
	manifest    []index.BundleFile
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	base := testutil.PrivateDir(t)
	f := &fixture{
		root: filepath.Join(base, "world"), stage: filepath.Join(base, "stage"),
		key:   index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1},
		files: map[string][]byte{},
	}
	terrain := make([]byte, 3*4096)
	// The external chunk is at chunk -1,-32 within region -1,-1.
	terrain[31*4+2], terrain[31*4+3] = 2, 1
	binary.BigEndian.PutUint32(terrain[8192:8196], 1)
	terrain[8196] = 0x82
	f.files["region/r.-1.-1.mca"] = terrain
	f.files["region/c.-1.-32.mcc"] = []byte("oversized terrain")
	f.files["entities/r.-1.-1.mca"] = make([]byte, 8192)
	f.files["poi/r.-1.-1.mca"] = make([]byte, 8192)
	for name, data := range f.files {
		path := filepath.Join(f.root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0640); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(f.stage, 0700); err != nil {
		t.Fatal(err)
	}
	var err error
	f.manifest, err = bundle.ScanRegion(context.Background(), f.root, f.key)
	if err != nil {
		t.Fatal(err)
	}
	f.db, err = index.Open(filepath.Join(base, "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.db.Close() })
	now := time.Now().UTC()
	if err := f.db.InsertLocal(index.Region{Key: f.key, Filename: "r.-1.-1.mca", Tier: index.India,
		State: index.Active, SHA256: strings.Repeat("0", 64), LastAccessed: now, LastModified: now}); err != nil {
		t.Fatal(err)
	}
	if err := f.db.ReplaceManifest(f.key, f.manifest); err != nil {
		t.Fatal(err)
	}
	f.store, err = objectstore.New(filepath.Join(base, "tier2"))
	if err != nil {
		t.Fatal(err)
	}
	remote, err := f.store.Put(context.Background(), f.root, f.key)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.db.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.db.ReconcileExternalUsage(index.USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := f.db.TryReserve(index.USA, "test-reservation", remote.RawBytes, false, now); err != nil {
		t.Fatal(err)
	}
	if err := f.db.BeginMove(f.key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	if err := f.db.ReadyMove(f.key, index.USA, remote.RawBytes, remote.BundleSHA256, remote.BundleSHA256, "test-reservation"); err != nil {
		t.Fatal(err)
	}
	if err := (transfer.FilesystemSourceRemover{}).RemoveIfUnchanged(context.Background(), f.root, f.key, f.manifest, false); err != nil {
		t.Fatal(err)
	}
	if err := f.db.CommitMove(f.key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	f.ledger, err = localspace.Open(filepath.Join(base, "space.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.ledger.Close() })
	f.restorer = &recall.Restorer{Index: f.db, Source: f.store, Ledger: f.ledger, StagingRoot: f.stage,
		Roots: map[string]string{"overworld": f.root}}
	return f
}

func (f *fixture) catalog(t *testing.T, component string) *catalog.Catalog {
	t.Helper()
	c, err := catalog.New(f.db, f.restorer, f.key.Dimension, component)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (f *fixture) verifyLocal(t *testing.T) {
	t.Helper()
	region, err := f.db.Get(f.key)
	if err != nil || region.Tier != index.India || region.State != index.Active || region.RemoteReady || region.PendingReady {
		t.Fatalf("local state = %+v, %v", region, err)
	}
	for name, want := range f.files {
		got, err := os.ReadFile(filepath.Join(f.root, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("member %s differs: %v", name, err)
		}
	}
}

func TestCatalogRecallAcrossComponents(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	for component, count := range map[string]int{"region": 2, "entities": 1, "poi": 1} {
		c := f.catalog(t, component)
		if err := c.PrepareMount(ctx); err != nil {
			t.Fatal(err)
		}
		files, err := c.List(ctx)
		if err != nil || len(files) != count {
			t.Fatalf("%s files = %v, %v", component, files, err)
		}
		for _, file := range files {
			got, found, err := c.Lookup(ctx, file.Name)
			if err != nil || !found || got != file {
				t.Fatalf("lookup %s = %+v, %v, %v", file.Name, got, found, err)
			}
		}
	}
	root, err := regionfs.NewRoot(filepath.Join(f.root, "region"), f.catalog(t, "region"))
	if err != nil {
		t.Fatal(err)
	}
	fs.NewNodeFS(root, &fs.Options{})
	var out fuse.EntryOut
	if _, errno := root.Lookup(ctx, "r.-1.-1.mca", &out); errno != 0 || out.Size != 12288 {
		t.Fatalf("remote lookup: size=%d errno=%v", out.Size, errno)
	}
	// Creating an oversized chunk absent from the old manifest must recall
	// the complete region before the new member is opened.
	_, handle, _, errno := root.Create(ctx, "c.-2.-32.mcc", uint32(os.O_WRONLY|os.O_CREATE), 0600, &out)
	if errno != 0 {
		t.Fatalf("create: %v", errno)
	}
	if errno := handle.(fs.FileReleaser).Release(ctx); errno != 0 {
		t.Fatal(errno)
	}
	f.verifyLocal(t)
	if files, err := f.catalog(t, "region").List(ctx); err != nil || len(files) != 0 {
		t.Fatalf("remaining markers = %v, %v", files, err)
	}
}

func TestConcurrentRecallAndCancellation(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := f.restorer.Restore(ctx, f.key); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled restore = %v", err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- f.restorer.Restore(context.Background(), f.key)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	f.verifyLocal(t)
}

func TestRecallConflictNeverOverwritesLocalData(t *testing.T) {
	f := newFixture(t)
	path := filepath.Join(f.root, "entities", "r.-1.-1.mca")
	conflict := []byte("unexpected local data")
	if err := os.WriteFile(path, conflict, 0600); err != nil {
		t.Fatal(err)
	}
	if err := f.restorer.Restore(context.Background(), f.key); err == nil {
		t.Fatal("conflicting restore succeeded")
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, conflict) {
		t.Fatalf("conflicting file changed: %v", err)
	}
	region, err := f.db.Get(f.key)
	if err != nil || !region.RemoteReady || region.State != index.RecallingT1 {
		t.Fatalf("remote marker changed: %+v, %v", region, err)
	}
}

type failCommit struct {
	*index.Store
	fail bool
}

func (s *failCommit) CommitRecall(key index.Key, size int64, hash string, at time.Time) error {
	if s.fail {
		return fmt.Errorf("injected commit failure")
	}
	return s.Store.CommitRecall(key, size, hash, at)
}

func TestStartupResumesInstalledRecall(t *testing.T) {
	f := newFixture(t)
	db := &failCommit{Store: f.db, fail: true}
	f.restorer.Index = db
	if err := f.restorer.Restore(context.Background(), f.key); err == nil {
		t.Fatal("injected commit failure ignored")
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.State != index.RecallingT1 || !region.RemoteReady {
		t.Fatalf("interrupted state = %+v, %v", region, err)
	}
	if err := f.catalog(t, "region").PrepareMount(context.Background()); err == nil {
		t.Fatal("mount accepted unresolved recall")
	}
	db.fail = false
	if err := f.restorer.RestoreAt(context.Background(), t.TempDir(), f.key); err == nil {
		t.Fatal("recall accepted a root different from the guarded root")
	}
	recovery := &transfer.StartupReconciler{Index: f.db, Mover: &transfer.Mover{Index: f.db, Tier2: f.store}, Recall: f.restorer, Offline: fixtureOfflineGuard{},
		Roots: map[string]string{"overworld": f.root}}
	c, err := startup.NewCatalog(f.catalog(t, "region"), recovery)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.PrepareMount(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.verifyLocal(t)
}

type fixtureOfflineGuard struct{}

func (fixtureOfflineGuard) AcquireOffline(context.Context, string, index.Key) (io.Closer, error) {
	return io.NopCloser(strings.NewReader("")), nil
}

type unavailable struct{}

func (unavailable) Fetch(context.Context, index.Key, string, string, *localspace.Ledger) (objectstore.Prepared, error) {
	return objectstore.Prepared{}, errors.New("source unavailable")
}

func TestUnavailableSourceKeepsRemoteMarker(t *testing.T) {
	f := newFixture(t)
	f.restorer.Source = unavailable{}
	if err := f.restorer.Restore(context.Background(), f.key); err == nil {
		t.Fatal("unavailable source succeeded")
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.State != index.Warm || !region.RemoteReady {
		t.Fatalf("remote marker = %+v, %v", region, err)
	}
	for name := range f.files {
		if _, err := os.Stat(filepath.Join(f.root, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected local member %s: %v", name, err)
		}
	}
}

func TestMountedCatalogRestoresWholeBundle(t *testing.T) {
	if os.Getenv("FIESTA_TEST_FUSE") != "1" {
		t.Skip("requires a disposable FUSE mount")
	}
	f := newFixture(t)
	ctx := context.Background()
	mount := t.TempDir()
	root, err := regionfs.NewRoot(filepath.Join(f.root, "region"), f.catalog(t, "region"))
	if err != nil {
		t.Fatal(err)
	}
	server, err := regionfs.Mount(mount, root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Unmount(); err != nil {
			t.Error(err)
		}
	}()
	entries, err := os.ReadDir(mount)
	if err != nil || len(entries) != 2 {
		t.Fatalf("virtual entries: %v, %v", entries, err)
	}
	got, err := os.ReadFile(filepath.Join(mount, "r.-1.-1.mca"))
	if err != nil || !bytes.Equal(got, f.files["region/r.-1.-1.mca"]) {
		t.Fatalf("mounted terrain: %v", err)
	}
	f.verifyLocal(t)
	if err := f.catalog(t, "region").PrepareMount(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMountedUnlinkRestoresSidecarsBeforeRemovingRemoteTerrain(t *testing.T) {
	if os.Getenv("FIESTA_TEST_FUSE") != "1" {
		t.Skip("requires a disposable FUSE mount")
	}
	f := newFixture(t)
	ctx := context.Background()
	root, err := regionfs.NewRoot(filepath.Join(f.root, "region"), f.catalog(t, "region"))
	if err != nil {
		t.Fatal(err)
	}
	mount := t.TempDir()
	server, err := regionfs.Mount(mount, root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Unmount(); err != nil {
			t.Error(err)
		}
	}()
	if err := os.Remove(filepath.Join(mount, "r.-1.-1.mca")); err != nil {
		t.Fatalf("unlink remote terrain: %v", err)
	}
	if _, err := os.Stat(filepath.Join(f.root, "region", "r.-1.-1.mca")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("terrain remains after unlink: %v", err)
	}
	for name, want := range f.files {
		if name == "region/r.-1.-1.mca" {
			continue
		}
		got, err := os.ReadFile(filepath.Join(f.root, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("restored sidecar %s differs: %v", name, err)
		}
	}
	region, err := f.db.Get(f.key)
	if err != nil || region.State != index.Active || region.RemoteReady || region.PendingReady {
		t.Fatalf("region state after unlink = %+v, %v", region, err)
	}
	if _, err := f.store.Verify(ctx, f.key, region.SHA256); err != nil {
		t.Fatalf("retained remote copy failed verification: %v", err)
	}
}

type unavailableFetcher struct{}

func (unavailableFetcher) Fetch(context.Context, index.Key, string, string, *localspace.Ledger) (objectstore.Prepared, error) {
	return objectstore.Prepared{}, errors.New("remote unavailable")
}

func TestMountedUnlinkPreservesRemoteOnOutage(t *testing.T) {
	if os.Getenv("FIESTA_TEST_FUSE") != "1" {
		t.Skip("requires a disposable FUSE mount")
	}
	f := newFixture(t)
	f.restorer.Source = unavailableFetcher{}
	root, err := regionfs.NewRoot(filepath.Join(f.root, "region"), f.catalog(t, "region"))
	if err != nil {
		t.Fatal(err)
	}
	mount := t.TempDir()
	server, err := regionfs.Mount(mount, root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Unmount(); err != nil {
			t.Error(err)
		}
	}()
	if err := os.Remove(filepath.Join(mount, "r.-1.-1.mca")); err == nil {
		t.Fatal("unlink succeeded while the remote source was unavailable")
	}
	region, err := f.db.Get(f.key)
	if err != nil || !region.RemoteReady || region.PendingReady {
		t.Fatalf("remote marker changed after failed unlink: %+v, %v", region, err)
	}
	if _, err := os.Stat(filepath.Join(f.root, "region", "r.-1.-1.mca")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed unlink created a partial local terrain file: %v", err)
	}
	if _, err := f.store.Verify(context.Background(), f.key, region.SHA256); err != nil {
		t.Fatalf("retained remote copy failed verification: %v", err)
	}
}

func TestAccessTimeAndWritePreflight(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	c := f.catalog(t, "region")
	if err := c.RecordAccess(ctx, "r.-1.-1.mca"); !errors.Is(err, index.ErrConflict) {
		t.Fatalf("access to unresolved remote region = %v", err)
	}
	if err := c.PrepareWrite(ctx, "c.-2.-32.mcc"); err != nil {
		t.Fatal(err)
	}
	before, err := f.db.Get(f.key)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.RecordAccess(ctx, "r.-1.-1.mca"); err != nil {
		t.Fatal(err)
	}
	if err := f.db.SetLastAccessed(f.key, before.LastAccessed.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	after, err := f.db.Get(f.key)
	if err != nil || after.LastAccessed.Before(before.LastAccessed) {
		t.Fatalf("access time moved backwards: %v, %v", after.LastAccessed, err)
	}
	f.verifyLocal(t)
}

func TestRecallRetainsRemoteCopyAndBlocksNewMove(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	before, err := f.db.Get(f.key)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.restorer.Restore(ctx, f.key); err != nil {
		t.Fatal(err)
	}
	retirements, err := f.db.Retirements()
	if err != nil || len(retirements) != 1 {
		t.Fatalf("retirements = %+v, %v", retirements, err)
	}
	retired := retirements[0]
	if retired.Key != f.key || retired.Tier != index.USA || retired.StoredBytes != before.StoredBytes ||
		retired.StoredSHA256 != before.StoredSHA256 {
		t.Fatalf("wrong retired copy: %+v", retired)
	}
	if _, err := f.store.Verify(ctx, f.key, retired.StoredSHA256); err != nil {
		t.Fatalf("retained source unavailable: %v", err)
	}
	used, err := f.db.TierUsage(index.USA)
	if err != nil || used != retired.StoredBytes {
		t.Fatalf("retained bytes = %d, %v", used, err)
	}
	if err := f.db.BeginMove(f.key, index.USA, time.Now()); !errors.Is(err, index.ErrConflict) {
		t.Fatalf("new move while old copy exists = %v", err)
	}
	if err := f.db.ReplaceManifest(f.key, f.manifest); !errors.Is(err, index.ErrConflict) {
		t.Fatalf("manifest replacement while retirement pending = %v", err)
	}
	wrong := retired
	wrong.StoredBytes++
	if err := f.db.CompleteRetirement(wrong); !errors.Is(err, index.ErrConflict) {
		t.Fatalf("mismatched retirement = %v", err)
	}
}

type retirementGuard struct {
	deny  bool
	proof osquota.Proof
}

func (g retirementGuard) Acquire(context.Context, index.Key, []string) (transfer.Permit, error) {
	return retirementPermit{deny: g.deny, proof: g.proof, at: time.Now()}, nil
}

type retirementPermit struct {
	deny  bool
	proof osquota.Proof
	at    time.Time
}

func (p retirementPermit) Snapshot(context.Context) (eviction.Evidence, error) {
	now := time.Now()
	return eviction.Evidence{
		AccessSnapshotAt: now, AccessVerified: true, TrackingStartedAt: now.Add(-6 * time.Hour),
		RegionAccessAt:     now.Add(-5 * time.Hour),
		ProximityBarrierAt: p.at, ProximityBarrierHeld: !p.deny,
		PlayerSnapshotAt: now, PlayerSnapshotVerified: true,
		EvictionGateAt: p.at, EvictionGateHeld: true, FDScanAt: now, FDScanVerified: true,
		ChunkyBarrierAt: p.at, ChunkyBarrierHeld: true,
		OSQuota: p.proof, OSQuotaPath: p.proof.Path(),
	}, nil
}

func (retirementPermit) Close() error { return nil }

type lostRemovalAck struct {
	*objectstore.Store
	authority string
	root      string
	fail      bool
}

func (s *lostRemovalAck) RemoteLocation() (string, string, string) {
	return s.authority, s.root, "/srv/fiesta"
}

func retirementFixture(t *testing.T, f *fixture) (*lostRemovalAck, retirementGuard) {
	t.Helper()
	config := testutil.QuotaServer(t, "/srv/fiesta", index.Tier2HardLimit)
	proof, err := osquota.CollectRemoteBtrfsSimpleQuota(context.Background(), config, "/srv/fiesta", index.Tier2HardLimit)
	if err != nil {
		t.Fatal(err)
	}
	return &lostRemovalAck{Store: f.store, authority: config.Authority(), root: config.Root}, retirementGuard{proof: proof}
}

func (s *lostRemovalAck) RemoveVerified(ctx context.Context, key index.Key, hash string) error {
	err := s.Store.RemoveVerified(ctx, key, hash)
	if err == nil && s.fail {
		s.fail = false
		return errors.New("lost removal acknowledgement")
	}
	return err
}

func TestRetirementRequiresGuardAndRecoversLostAcknowledgement(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if err := f.restorer.Restore(ctx, f.key); err != nil {
		t.Fatal(err)
	}
	records, err := f.db.Retirements()
	if err != nil || len(records) != 1 {
		t.Fatalf("retirements: %v, %v", records, err)
	}
	source, guard := retirementFixture(t, f)
	source.fail = true
	guard.deny = true
	retirer := &transfer.Retirer{Index: f.db, Store: source, Guard: guard, IdleTTL: time.Nanosecond}
	if err := retirer.Retire(ctx, f.root, records[0]); err == nil {
		t.Fatal("unguarded retirement succeeded")
	}
	if _, err := f.store.Verify(ctx, f.key, records[0].StoredSHA256); err != nil {
		t.Fatalf("guard denial removed source: %v", err)
	}
	guard.deny = false
	retirer.Guard = guard
	if err := retirer.Retire(ctx, f.root, records[0]); err == nil {
		t.Fatal("lost acknowledgement was ignored")
	}
	if err := retirer.Retire(ctx, f.root, records[0]); err != nil {
		t.Fatalf("retirement retry: %v", err)
	}
	f.verifyLocal(t)
	records, err = f.db.Retirements()
	if err != nil || len(records) != 0 {
		t.Fatalf("retirement records remain: %v, %v", records, err)
	}
	quota, err := f.db.GetQuota(index.USA)
	if err != nil || !quota.ExternalMeasuredAt.Equal(time.Unix(0, 0)) {
		t.Fatalf("quota sample not invalidated: %+v, %v", quota, err)
	}
	if err := f.db.BeginMove(f.key, index.USA, time.Now()); err != nil {
		t.Fatalf("new move blocked after cleanup: %v", err)
	}
}

func TestRetirementPreservesChangedLocalAndRemoteCopies(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if err := f.restorer.Restore(ctx, f.key); err != nil {
		t.Fatal(err)
	}
	records, err := f.db.Retirements()
	if err != nil || len(records) != 1 {
		t.Fatalf("retirements: %v, %v", records, err)
	}
	if err := os.WriteFile(filepath.Join(f.root, "entities", "r.-1.-1.mca"), make([]byte, 9000), 0600); err != nil {
		t.Fatal(err)
	}
	source, guard := retirementFixture(t, f)
	retirer := &transfer.Retirer{Index: f.db, Store: source, Guard: guard, IdleTTL: time.Nanosecond}
	if err := retirer.Retire(ctx, f.root, records[0]); err == nil {
		t.Fatal("changed local copy allowed retirement")
	}
	if _, err := f.store.Verify(ctx, f.key, records[0].StoredSHA256); err != nil {
		t.Fatalf("remote copy was lost: %v", err)
	}
}
