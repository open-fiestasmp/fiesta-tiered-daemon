package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func moverQuotaProof(t *testing.T, limit int64) (osquota.Proof, sftptransport.Config) {
	t.Helper()
	config := testutil.QuotaServer(t, "/srv/fiesta", limit)
	proof, err := osquota.CollectRemoteBtrfsSimpleQuota(context.Background(), config, "/srv/fiesta", limit)
	if err != nil {
		t.Fatal(err)
	}
	return proof, config
}

func TestMoveRejectsOversizedSourceBeforeReserving(t *testing.T) {
	fixture := newMoveFixture(t)
	fixture.mover.MaxBytes = 8191
	if _, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key); !errors.Is(err, bundle.ErrRegionTooLarge) {
		t.Fatalf("oversized move: %v", err)
	}
	if _, err := fixture.db.GetReservation(reservationID(fixture.key)); !errors.Is(err, index.ErrNotFound) {
		t.Fatalf("unexpected reservation: %v", err)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.State != index.Active || region.Tier != index.India {
		t.Fatalf("source state: %+v, %v", region, err)
	}
}

func TestMoveWithExplicitLargerQuota(t *testing.T) {
	fixture := newMoveFixtureWithLimit(t, 80_000_000_000)
	fixture.mover.Source = FilesystemSourceRemover{}
	result, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key)
	if err != nil || result.State != index.Warm {
		t.Fatalf("move: %+v, %v", result, err)
	}
	quota, err := fixture.db.GetQuota(index.USA)
	if err != nil || quota.HardLimit != 80_000_000_000 || quota.HighWater != 75_000_000_000 {
		t.Fatalf("quota: %+v, %v", quota, err)
	}
}

func TestMovePublishesVerifiedMarkerBeforeRemovingSource(t *testing.T) {
	fixture := newMoveFixture(t)
	fixture.mover.Source = FilesystemSourceRemover{}
	result, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key)
	if err != nil {
		t.Fatal(err)
	}
	if result.State != index.Warm || result.Recovered || result.StoredBytes != 8192 {
		t.Fatalf("move result = %#v", result)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.Tier != index.USA || region.State != index.Warm || !region.RemoteReady || region.PendingReady {
		t.Fatalf("committed region = %#v, err=%v", region, err)
	}
	if _, err := os.Stat(filepath.Join(fixture.root, "region", "r.0.0.mca")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Tier 1 source stat error = %v, want not-exist", err)
	}
	quota, err := fixture.db.GetQuota(index.USA)
	if err != nil || quota.UsedBytes != 8192 || quota.ReservedBytes != 0 {
		t.Fatalf("Tier 2 quota = %#v, err=%v", quota, err)
	}
	if _, err := fixture.store.Verify(context.Background(), fixture.key, result.BundleHash); err != nil {
		t.Fatalf("committed Tier 2 bundle failed verification: %v", err)
	}
}

type oldQuotaSample struct{ Index }

func (i oldQuotaSample) GetQuota(tier index.Tier) (index.Quota, error) {
	quota, err := i.Index.GetQuota(tier)
	quota.ExternalMeasuredAt = time.Now().Add(-2 * time.Minute)
	return quota, err
}

func TestMoveUsesFreshHeldQuotaAfterSlowTransfer(t *testing.T) {
	fixture := newMoveFixture(t)
	fixture.mover.Index = oldQuotaSample{fixture.db}
	fixture.mover.Source = FilesystemSourceRemover{}
	result, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key)
	if err != nil || result.State != index.Warm {
		t.Fatalf("fresh held proof should permit move: %+v, %v", result, err)
	}
}

func TestMoveAccountsForNewRemoteUsageBeforeRemoval(t *testing.T) {
	fixture := newMoveFixture(t)
	config := testutil.QuotaServerWithUsage(t, "/srv/fiesta", index.Tier2HardLimit, index.Tier2HighWater)
	proof, err := osquota.CollectRemoteBtrfsSimpleQuota(context.Background(), config, "/srv/fiesta", index.Tier2HardLimit)
	if err != nil {
		t.Fatal(err)
	}
	fixture.guard.evidence.OSQuota = proof
	fixture.mover.Tier2 = &fixtureStore{Store: fixture.store, config: config}
	fixture.mover.Source = FilesystemSourceRemover{}
	fixture.mover.Now = nil
	if _, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key); !errors.Is(err, ErrNotIdle) {
		t.Fatalf("move should be blocked at high water: %v", err)
	}
	if _, err := os.Stat(filepath.Join(fixture.root, "region", "r.0.0.mca")); err != nil {
		t.Fatalf("local source must remain: %v", err)
	}
}

type deniedLeaseStore struct{ Tier2Store }

func (deniedLeaseStore) HoldVerified(context.Context, localspace.Reference) (localspace.SourceLease, error) {
	return nil, errors.New("authoritative copy unavailable")
}

func TestMoveKeepsLocalSourceWhenRemoteLeaseFails(t *testing.T) {
	f := newMoveFixture(t)
	f.mover.Tier2 = deniedLeaseStore{f.mover.Tier2}
	f.mover.Source = FilesystemSourceRemover{}
	if _, err := f.mover.Move(context.Background(), f.root, f.key); err == nil {
		t.Fatal("move accepted a missing remote lease")
	}
	if _, err := os.Stat(filepath.Join(f.root, "region", "r.0.0.mca")); err != nil {
		t.Fatalf("local source was removed: %v", err)
	}
}

type checkingSource struct {
	store Tier2Store
	t     *testing.T
}

func (s checkingSource) RemoveIfUnchanged(ctx context.Context, root string, key index.Key, files []index.BundleFile, missing bool) error {
	hash := index.BundleManifestHash(files)
	blocked, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	err := s.store.RemoveVerified(blocked, key, hash)
	cancel()
	if err == nil {
		s.t.Fatal("remote copy was removed during local cleanup")
	}
	return (FilesystemSourceRemover{}).RemoveIfUnchanged(ctx, root, key, files, missing)
}

func TestMoveHoldsRemoteCopyDuringLocalRemoval(t *testing.T) {
	f := newMoveFixture(t)
	f.mover.Source = checkingSource{store: f.mover.Tier2, t: t}
	result, err := f.mover.Move(context.Background(), f.root, f.key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.mover.Tier2.Verify(context.Background(), f.key, result.BundleHash); err != nil {
		t.Fatal(err)
	}
}

func TestMoveGateDenialKeepsSourceAndStagingForRecovery(t *testing.T) {
	fixture := newMoveFixture(t)
	fixture.guard.evidence.Players = []eviction.Position{{X: 10, Z: 10}}
	if _, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key); !errors.Is(err, ErrNotIdle) {
		t.Fatalf("move error = %v, want safety gate denial", err)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.Tier != index.India || region.State != index.Active || region.RemoteReady || region.PendingReady {
		t.Fatalf("source region = %#v, err=%v", region, err)
	}
	if _, err := os.Stat(filepath.Join(fixture.root, "region", "r.0.0.mca")); err != nil {
		t.Fatalf("denied move removed source: %v", err)
	}
	if _, err := fixture.db.GetReservation(reservationID(fixture.key)); err != nil {
		t.Fatalf("reservation lost: %v", err)
	}
	if _, err := fixture.store.Verify(context.Background(), fixture.key, region.SHA256); err != nil {
		t.Fatalf("staged Tier 2 copy lost: %v", err)
	}
}

func TestMoveRequiresOSQuotaEvidence(t *testing.T) {
	fixture := newMoveFixture(t)
	fixture.guard.evidence.OSQuota = osquota.Proof{}
	if _, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key); err == nil || !strings.Contains(err.Error(), "quota proof does not match") {
		t.Fatalf("move error = %v, want missing OS quota denial", err)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.Tier != index.India || region.State != index.Active || region.RemoteReady || region.PendingReady {
		t.Fatalf("source region = %#v, err=%v", region, err)
	}
	if _, err := os.Stat(filepath.Join(fixture.root, "region", "r.0.0.mca")); err != nil {
		t.Fatalf("OS quota denial removed source: %v", err)
	}
	if _, err := fixture.db.GetReservation(reservationID(fixture.key)); err != nil {
		t.Fatalf("reservation lost: %v", err)
	}
	if _, err := fixture.store.Verify(context.Background(), fixture.key, region.SHA256); err != nil {
		t.Fatalf("staged Tier 2 copy lost: %v", err)
	}
}

func TestMoveRecoversAfterInterruptedSourceRemoval(t *testing.T) {
	fixture := newMoveFixture(t)
	fixture.source.failAfterFirstRemoval = true
	if _, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key); err == nil || !strings.Contains(err.Error(), "cleanup remains pending") {
		t.Fatalf("first move error = %v, want pending cleanup", err)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.State != index.MigratingT2 || !region.PendingReady {
		t.Fatalf("interrupted region = %#v, err=%v", region, err)
	}
	result, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key)
	if err != nil {
		t.Fatal(err)
	}
	if result.State != index.Warm || !result.Recovered {
		t.Fatalf("recovery result = %#v", result)
	}
	region, err = fixture.db.Get(fixture.key)
	if err != nil || region.State != index.Warm || !region.RemoteReady || region.PendingReady {
		t.Fatalf("recovered region = %#v, err=%v", region, err)
	}
}

func TestMoveResumesAfterCopyAndBeginMarker(t *testing.T) {
	fixture := newMoveFixture(t)
	files, err := bundle.ScanRegion(context.Background(), fixture.root, fixture.key)
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.db.ReplaceManifest(fixture.key, files); err != nil {
		t.Fatal(err)
	}
	bytes, err := bundleBytes(files)
	if err != nil {
		t.Fatal(err)
	}
	reservation := reservationID(fixture.key)
	if err := fixture.db.TryReserve(index.USA, reservation, bytes, false, fixture.now); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.store.Put(context.Background(), fixture.root, fixture.key); err != nil {
		t.Fatal(err)
	}
	if err := fixture.db.BeginMove(fixture.key, index.USA, fixture.now); err != nil {
		t.Fatal(err)
	}
	result, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key)
	if err != nil {
		t.Fatal(err)
	}
	if result.State != index.Warm || !result.Recovered {
		t.Fatalf("resumed move = %#v", result)
	}
}

func TestStartupReconcileFinishesReadyMoveBeforeMount(t *testing.T) {
	fixture := newMoveFixture(t)
	fixture.mover.Source = fixture.source
	fixture.source.failAfterFirstRemoval = true
	if _, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key); err == nil {
		t.Fatal("initial move succeeded despite the injected source-cleanup interruption")
	}
	fixture.mover.Source = FilesystemSourceRemover{}
	fixture.mover.Offline = testOfflineGuard{}
	reconciler := &StartupReconciler{
		Index: fixture.db,
		Mover: fixture.mover,
		Roots: map[string]string{"overworld": fixture.root},
	}
	if err := reconciler.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.State != index.Warm || region.Tier != index.USA || !region.RemoteReady || region.PendingReady {
		t.Fatalf("startup-reconciled region = %#v, err=%v", region, err)
	}
	if pending, err := fixture.db.InFlightMoves(); err != nil || len(pending) != 0 {
		t.Fatalf("in-flight rows after recovery = %#v, err=%v", pending, err)
	}
}

func TestStartupReconcileBlocksUnsupportedRecallState(t *testing.T) {
	fixture := newMoveFixture(t)
	fixture.mover.Source = FilesystemSourceRemover{}
	if _, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key); err != nil {
		t.Fatal(err)
	}
	if err := fixture.db.BeginRecall(fixture.key, fixture.now); err != nil {
		t.Fatal(err)
	}
	reconciler := &StartupReconciler{
		Index: fixture.db,
		Mover: fixture.mover,
		Roots: map[string]string{"overworld": fixture.root},
	}
	if err := reconciler.Reconcile(context.Background()); err == nil || !strings.Contains(err.Error(), "unresolved RECALLING_T1") {
		t.Fatalf("startup recovery error = %v, want fail-closed recall error", err)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.State != index.RecallingT1 {
		t.Fatalf("unsupported state changed during startup recovery = %#v, err=%v", region, err)
	}
}

func TestMoveRetainsStagedCopyWhenChunkChanges(t *testing.T) {
	fixture := newMoveFixture(t)
	fixture.mover.Tier2 = mutatingStore{fixtureStore: fixture.mover.Tier2.(*fixtureStore), path: filepath.Join(fixture.root, "region", "r.0.0.mca")}
	if _, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key); err == nil || !strings.Contains(err.Error(), "changed while Tier 2 was being staged") {
		t.Fatalf("move error = %v, want staged-source race detection", err)
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.Tier != index.India || region.State != index.Active || region.RemoteReady || region.PendingReady {
		t.Fatalf("region after source mutation = %#v, err=%v", region, err)
	}
	if _, err := fixture.db.GetReservation(reservationID(fixture.key)); err != nil {
		t.Fatalf("reservation lost: %v", err)
	}
	if _, err := fixture.store.Verify(context.Background(), fixture.key, region.SHA256); err != nil {
		t.Fatalf("staged object lost: %v", err)
	}
	files, err := bundle.ScanRegion(context.Background(), fixture.root, fixture.key)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := fixture.db.Manifest(fixture.key)
	if err != nil || sameBundleFiles(files, manifest) {
		t.Fatalf("original manifest changed after race: files=%#v manifest=%#v err=%v", files, manifest, err)
	}
}

func TestMoveAbortsIfAccessChangesBeforeReadyMarker(t *testing.T) {
	fixture := newMoveFixture(t)
	fixture.mover.Index = touchingIndex{
		Index:    fixture.db,
		store:    fixture.db,
		key:      fixture.key,
		accessed: fixture.now.Add(-time.Minute),
	}
	if _, err := fixture.mover.Move(context.Background(), fixture.root, fixture.key); err == nil {
		t.Fatal("move succeeded after the region access timestamp changed")
	}
	region, err := fixture.db.Get(fixture.key)
	if err != nil || region.Tier != index.India || region.State != index.Active || region.RemoteReady || region.PendingReady {
		t.Fatalf("region after access race = %#v, err=%v", region, err)
	}
	if _, err := fixture.db.GetReservation(reservationID(fixture.key)); err != nil {
		t.Fatalf("reservation lost: %v", err)
	}
	if _, err := fixture.store.Verify(context.Background(), fixture.key, region.SHA256); err != nil {
		t.Fatalf("staged Tier 2 copy lost: %v", err)
	}
}

type trackedGuard struct {
	base     Guard
	held     bool
	closeErr error
}

type trackedPermit struct {
	Permit
	guard *trackedGuard
}

func (g *trackedGuard) Acquire(ctx context.Context, key index.Key, paths []string) (Permit, error) {
	p, err := g.base.Acquire(ctx, key, paths)
	if err != nil {
		return nil, err
	}
	g.held = true
	return trackedPermit{Permit: p, guard: g}, nil
}

func (p trackedPermit) Close() error {
	p.guard.held = false
	return errors.Join(p.Permit.Close(), p.guard.closeErr)
}

type checkedCleanupStore struct {
	Tier2Store
	removals *int
}

func (s checkedCleanupStore) RemoveVerified(ctx context.Context, key index.Key, hash string) error {
	*s.removals++
	return s.Tier2Store.RemoveVerified(ctx, key, hash)
}

func TestAbandonedMoveReleasesGateAndRetainsCopy(t *testing.T) {
	for _, closeFails := range []bool{false, true} {
		t.Run(fmt.Sprint(closeFails), func(t *testing.T) {
			f := newMoveFixture(t)
			guard := &trackedGuard{base: f.mover.Guard}
			if closeFails {
				guard.closeErr = errors.New("injected gate release failure")
			}
			f.mover.Guard = guard
			f.guard.evidence.Players = []eviction.Position{{X: 10, Z: 10}}
			removals := 0
			f.mover.Tier2 = checkedCleanupStore{Tier2Store: f.mover.Tier2, removals: &removals}
			_, err := f.mover.Move(context.Background(), f.root, f.key)
			if err == nil || guard.held {
				t.Fatalf("move error = %v, gate held = %v", err, guard.held)
			}
			if removals != 0 {
				t.Fatalf("remote removal attempted %d times before offline recovery", removals)
			}
			if _, err = f.db.GetReservation(reservationID(f.key)); err != nil {
				t.Fatalf("reservation lost after gate close: %v", err)
			}
		})
	}
}

type moveFixture struct {
	root      string
	dbPath    string
	storeRoot string
	key       index.Key
	db        *index.Store
	store     *objectstore.Store
	guard     *testGuard
	source    *testSourceRemover
	mover     *Mover
	now       time.Time
}

func newMoveFixture(t *testing.T) *moveFixture {
	t.Helper()
	return newMoveFixtureWithLimit(t, 0)
}

func newMoveFixtureWithLimit(t *testing.T, limit int64) *moveFixture {
	t.Helper()
	limits, err := index.Tier2LimitsFor(limit)
	if err != nil {
		t.Fatal(err)
	}
	proof, config := moverQuotaProof(t, limits.Hard)
	now := time.Now().UTC()
	key := index.Key{Dimension: "overworld", RegionX: 0, RegionZ: 0}
	root := filepath.Join(t.TempDir(), "world")
	regionPath := filepath.Join(root, "region", "r.0.0.mca")
	if err := os.MkdirAll(filepath.Dir(regionPath), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(regionPath, make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(t.TempDir(), "index", "region_index.db")
	db, err := index.OpenWithOptions(dbPath, index.Options{Tier2LimitBytes: limit})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close test index: %v", err)
		}
	})
	region := index.Region{
		Key:          key,
		Filename:     "r.0.0.mca",
		Tier:         index.India,
		State:        index.Active,
		RawBytes:     8192,
		StoredBytes:  8192,
		SHA256:       strings.Repeat("0", 64),
		LastAccessed: now.Add(-5 * time.Hour),
		LastModified: now.Add(-5 * time.Hour),
		TierChanged:  now.Add(-time.Hour),
	}
	if err := db.InsertLocal(region); err != nil {
		t.Fatal(err)
	}
	if err := db.ConfigureQuota(index.USA, limits.Hard, limits.High, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.ReconcileExternalUsage(index.USA, 0, now.Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	storeRoot := filepath.Join(t.TempDir(), "tier2")
	store, err := objectstore.New(storeRoot)
	if err != nil {
		t.Fatal(err)
	}
	evidence := eviction.Evidence{
		Now:                    now,
		IdleTTL:                4 * time.Hour,
		AccessSnapshotAt:       now,
		AccessVerified:         true,
		TrackingStartedAt:      now.Add(-6 * time.Hour),
		RegionAccessAt:         now.Add(-5 * time.Hour),
		ProximityBarrierAt:     now.Add(-3 * time.Second),
		PlayerSnapshotAt:       now.Add(-2 * time.Second),
		PlayerSnapshotVerified: true,
		ProximityBarrierHeld:   true,
		Players:                []eviction.Position{{X: 100_000, Z: 100_000}},
		EvictionGateAt:         now.Add(-3 * time.Second),
		FDScanAt:               now.Add(-2 * time.Second),
		FDScanVerified:         true,
		EvictionGateHeld:       true,
		OSQuota:                proof,
		OSQuotaPath:            "/srv/fiesta",
		ChunkyBarrierAt:        now.Add(-3 * time.Second),
		ChunkyBarrierHeld:      true,
	}
	guard := &testGuard{evidence: evidence}
	source := &testSourceRemover{}
	mover := &Mover{
		Index:   db,
		Tier2:   &fixtureStore{Store: store, config: config},
		Guard:   guard,
		Source:  source,
		IdleTTL: 4 * time.Hour,
		Now:     func() time.Time { return now },
	}
	return &moveFixture{root: root, dbPath: dbPath, storeRoot: storeRoot, key: key, db: db, store: store, guard: guard, source: source, mover: mover, now: now}
}

type testGuard struct{ evidence eviction.Evidence }

func (g *testGuard) Acquire(context.Context, index.Key, []string) (Permit, error) {
	return testPermit{evidence: g.evidence}, nil
}

type testPermit struct{ evidence eviction.Evidence }

func (p testPermit) Snapshot(context.Context) (eviction.Evidence, error) { return p.evidence, nil }
func (testPermit) Close() error                                          { return nil }

type testSourceRemover struct {
	failAfterFirstRemoval bool
	failed                bool
}

func (r *testSourceRemover) RemoveIfUnchanged(_ context.Context, root string, key index.Key, expected []index.BundleFile, allowMissing bool) error {
	paths := make([]string, len(expected))
	for i, file := range expected {
		paths[i] = filepath.Join(root, file.Component, file.Filename)
		info, err := os.Lstat(paths[i])
		if errors.Is(err, os.ErrNotExist) && allowMissing {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() != file.RawBytes {
			return errors.New("source member changed before unlink")
		}
		data, err := os.ReadFile(paths[i])
		if err != nil {
			return err
		}
		hash := sha256.Sum256(data)
		if hex.EncodeToString(hash[:]) != file.SHA256 {
			return errors.New("source member hash changed before unlink")
		}
	}
	if r.failAfterFirstRemoval && !r.failed {
		for _, path := range paths {
			if err := os.Remove(path); err != nil {
				return err
			}
			r.failed = true
			return errors.New("injected interruption after first source unlink")
		}
	}
	for _, path := range paths {
		if err := os.Remove(path); err != nil && !(allowMissing && errors.Is(err, os.ErrNotExist)) {
			return err
		}
	}
	return nil
}

type fixtureStore struct {
	*objectstore.Store
	config sftptransport.Config
}

func (s *fixtureStore) HoldVerified(ctx context.Context, ref localspace.Reference) (localspace.SourceLease, error) {
	ref.Source = "local"
	return s.Store.HoldVerified(ctx, ref)
}

func (s *fixtureStore) RemoteLocation() (string, string, string) {
	return s.config.Authority(), s.config.Root, "/srv/fiesta"
}

type mutatingStore struct {
	*fixtureStore
	path string
}

type touchingIndex struct {
	Index
	store    *index.Store
	key      index.Key
	accessed time.Time
}

func (i touchingIndex) ReadyMoveIdle(key index.Key, tier index.Tier, bytes int64, sourceHash, storedHash, reservation string, lastAccessed, cutoff time.Time) error {
	if err := i.store.SetLastAccessed(i.key, i.accessed); err != nil {
		return err
	}
	return i.Index.ReadyMoveIdle(key, tier, bytes, sourceHash, storedHash, reservation, lastAccessed, cutoff)
}

func (s mutatingStore) Put(ctx context.Context, root string, key index.Key) (objectstore.Manifest, error) {
	manifest, err := s.fixtureStore.Put(ctx, root, key)
	if err != nil {
		return manifest, err
	}
	if err := os.WriteFile(s.path, bytesWithMarker(8192, 8191), 0600); err != nil {
		return objectstore.Manifest{}, err
	}
	return manifest, nil
}

func (s mutatingStore) Verify(ctx context.Context, key index.Key, hash string) (objectstore.Manifest, error) {
	return s.fixtureStore.Verify(ctx, key, hash)
}

func (s mutatingStore) RemoveVerified(ctx context.Context, key index.Key, hash string) error {
	return s.fixtureStore.RemoveVerified(ctx, key, hash)
}

func bytesWithMarker(size, position int) []byte {
	data := make([]byte, size)
	data[position] = 1
	return data
}
