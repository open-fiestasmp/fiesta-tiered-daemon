package startup

import (
	"context"
	"errors"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"time"
)

type stageRegionReader struct {
	region index.Region
}

func TestRecoverStagesWithVerifiedObjectAndIndex(t *testing.T) {
	ctx := context.Background()
	base := testutil.PrivateDir(t)
	world := filepath.Join(base, "world")
	if err := os.MkdirAll(filepath.Join(world, "region"), 0700); err != nil {
		t.Fatal(err)
	}
	key := index.Key{Dimension: "overworld", RegionX: 0, RegionZ: 0}
	if err := os.WriteFile(filepath.Join(world, "region", "r.0.0.mca"), make([]byte, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	files, err := bundle.ScanRegion(ctx, world, key)
	if err != nil {
		t.Fatal(err)
	}
	objects, err := objectstore.New(filepath.Join(base, "objects"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := objects.Put(ctx, world, key)
	if err != nil {
		t.Fatal(err)
	}
	db, err := index.Open(filepath.Join(base, "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().UTC()
	if err := db.InsertLocal(index.Region{Key: key, Filename: "r.0.0.mca", Tier: index.India, State: index.Active, SHA256: manifest.BundleSHA256, LastAccessed: now, LastModified: now}); err != nil {
		t.Fatal(err)
	}
	if err := db.ReplaceManifest(key, files); err != nil {
		t.Fatal(err)
	}
	if err := db.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.ReconcileExternalUsage(index.USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := db.TryReserve(index.USA, "fixture", manifest.RawBytes, false, now); err != nil {
		t.Fatal(err)
	}
	if err := db.BeginMove(key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	if err := db.ReadyMove(key, index.USA, manifest.RawBytes, manifest.BundleSHA256, manifest.BundleSHA256, "fixture"); err != nil {
		t.Fatal(err)
	}
	if err := db.CommitMove(key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	stageRoot := filepath.Join(base, "stage")
	if err := os.Mkdir(stageRoot, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(base, "space.db")
	ledger, err := localspace.Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := ledger.NewStage(ctx, stageRoot, 8192, localspace.Reference{Source: "local", Dimension: key.Dimension, BundleSHA256: manifest.BundleSHA256})
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.Abandon(); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}
	owner, err := AcquireOwner(filepath.Join(privateOwnerDir(t), "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if err := RecoverStages(ctx, owner, path, 1, db, map[string]localspace.SourceVerifier{"local": objects.HoldVerified}); err != nil {
		t.Fatal(err)
	}
	if _, err := objects.Verify(ctx, key, manifest.BundleSHA256); err != nil {
		t.Fatalf("authoritative object changed: %v", err)
	}
}

func (r *stageRegionReader) Get(index.Key) (index.Region, error) { return r.region, nil }

type stageSourceLease struct{ closed bool }

func (l *stageSourceLease) Close() error { l.closed = true; return nil }

func TestRecoverStagesRequiresMatchingMarkerAndHeldSource(t *testing.T) {
	ctx := context.Background()
	base := testutil.PrivateDir(t)
	stageRoot := filepath.Join(base, "staging")
	if err := os.Mkdir(stageRoot, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(base, "space.db")
	ledger, err := localspace.Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	ref := localspace.Reference{Source: "tier2", Dimension: "overworld", RegionX: -1, RegionZ: 2, BundleSHA256: strings.Repeat("a", 64)}
	stage, err := ledger.NewStage(ctx, stageRoot, 8192, ref)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage.Path(), "partial"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := stage.Abandon(); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}
	owner, err := AcquireOwner(filepath.Join(privateOwnerDir(t), "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	key := index.Key{Dimension: ref.Dimension, RegionX: ref.RegionX, RegionZ: ref.RegionZ}
	reader := &stageRegionReader{region: index.Region{Key: key, Tier: index.USA, State: index.Warm, RemoteReady: true, SHA256: ref.BundleSHA256, StoredSHA256: ref.BundleSHA256}}
	lease := &stageSourceLease{}
	called := 0
	sources := map[string]localspace.SourceVerifier{"tier2": func(context.Context, localspace.Reference) (localspace.SourceLease, error) {
		called++
		return lease, nil
	}}
	reader.region.SHA256 = strings.Repeat("b", 64)
	if err := RecoverStages(ctx, owner, path, 1, reader, sources); err == nil || called != 0 {
		t.Fatalf("mismatched marker accepted: %v, calls %d", err, called)
	}
	reader.region.SHA256 = ref.BundleSHA256
	offline := errors.New("offline")
	failed := map[string]localspace.SourceVerifier{"tier2": func(context.Context, localspace.Reference) (localspace.SourceLease, error) { return nil, offline }}
	if err := RecoverStages(ctx, owner, path, 1, reader, failed); !errors.Is(err, offline) {
		t.Fatalf("source outage: %v", err)
	}
	changed := map[string]localspace.SourceVerifier{"tier2": func(context.Context, localspace.Reference) (localspace.SourceLease, error) {
		reader.region.RemoteReady = false
		return lease, nil
	}}
	if err := RecoverStages(ctx, owner, path, 1, reader, changed); err == nil || !lease.closed {
		t.Fatalf("changed marker: %v, closed %v", err, lease.closed)
	}
	reader.region.RemoteReady = true
	lease.closed = false
	if err := RecoverStages(ctx, owner, path, 1, reader, sources); err != nil || !lease.closed || called != 1 {
		t.Fatalf("recovery: %v, closed %v, calls %d", err, lease.closed, called)
	}
	ledger, err = localspace.Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	records, err := ledger.List(ctx)
	if err != nil || len(records) != 0 {
		t.Fatalf("remaining reservations: %v, %v", records, err)
	}
}
