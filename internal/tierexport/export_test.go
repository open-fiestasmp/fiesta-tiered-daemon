package tierexport

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

type fixture struct {
	roots                 map[string]string
	key                   index.Key
	store                 *objectstore.Store
	db                    *index.Store
	ledger                *localspace.Ledger
	stage, output, dbPath string
	want                  map[string][]byte
}

func setup(t *testing.T) *fixture {
	t.Helper()
	base := testutil.PrivateDir(t)
	f := &fixture{roots: map[string]string{}, key: index.Key{Dimension: "overworld", RegionX: -1, RegionZ: -1},
		stage: filepath.Join(base, "stage"), output: filepath.Join(base, "output"), dbPath: filepath.Join(base, "index.db")}
	for _, dir := range []string{f.stage, f.output} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, dim := range dimensions {
		root := filepath.Join(base, dim)
		if err := os.MkdirAll(filepath.Join(root, "region"), 0700); err != nil {
			t.Fatal(err)
		}
		f.roots[dim] = root
	}
	terrain := make([]byte, 3*4096)
	terrain[31*4+2], terrain[31*4+3] = 2, 1
	binary.BigEndian.PutUint32(terrain[8192:8196], 1)
	terrain[8196] = 0x82
	f.want = map[string][]byte{"region/r.-1.-1.mca": terrain, "region/c.-1.-32.mcc": []byte("sidecar"),
		"entities/r.-1.-1.mca": make([]byte, 8192), "poi/r.-1.-1.mca": make([]byte, 8192)}
	for name, data := range f.want {
		path := filepath.Join(f.roots["overworld"], name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	files, err := bundle.ScanRegion(context.Background(), f.roots["overworld"], f.key)
	if err != nil {
		t.Fatal(err)
	}
	f.store, err = objectstore.New(filepath.Join(base, "remote"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := f.store.Put(context.Background(), f.roots["overworld"], f.key)
	if err != nil {
		t.Fatal(err)
	}
	f.db, err = index.Open(f.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := f.db.InsertLocalBundle(f.key, files, now); err != nil {
		t.Fatal(err)
	}
	if err := f.db.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.db.ReconcileExternalUsage(index.USA, 0, now); err != nil {
		t.Fatal(err)
	}
	if err := f.db.BeginMove(f.key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	if err := f.db.TryReserve(index.USA, "test", manifest.RawBytes, false, now); err != nil {
		t.Fatal(err)
	}
	if err := f.db.ReadyMove(f.key, index.USA, manifest.RawBytes, manifest.BundleSHA256, manifest.BundleSHA256, "test"); err != nil {
		t.Fatal(err)
	}
	if err := f.db.CommitMove(f.key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	for name := range f.want {
		if err := os.Remove(filepath.Join(f.roots["overworld"], name)); err != nil {
			t.Fatal(err)
		}
	}
	f.ledger, err = localspace.Open(filepath.Join(base, "space.db"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.db.Close(); _ = f.ledger.Close() })
	return f
}

func TestExportIncludesAllRemoteMembersWithoutChangingWorld(t *testing.T) {
	f := setup(t)
	plan, err := Plan(context.Background(), f.db, f.roots)
	if err != nil || len(plan) != 1 {
		t.Fatalf("plan %v: %v", plan, err)
	}
	if err := Export(context.Background(), plan, f.store, f.ledger, f.stage, f.output); err != nil {
		t.Fatal(err)
	}
	for name, want := range f.want {
		got, err := os.ReadFile(filepath.Join(f.output, "overworld", name))
		if err != nil || string(got) != string(want) {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err := os.Stat(filepath.Join(f.roots["overworld"], name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("export changed world %s: %v", name, err)
		}
	}
	data, err := os.ReadFile(filepath.Join(f.output, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil || manifest.Version != 1 || len(manifest.Records) != 1 || len(manifest.Records[0].Files) != len(f.want) {
		t.Fatalf("manifest %+v: %v", manifest, err)
	}
	if pending, err := f.ledger.List(context.Background()); err != nil || len(pending) != 0 {
		t.Fatalf("stages %v: %v", pending, err)
	}
	final := f.output + "-complete"
	if err := Publish(f.output, final); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(f.output, 0700); err != nil {
		t.Fatal(err)
	}
	if err := Publish(f.output, final); err == nil {
		t.Fatal("replaced an existing export")
	}
}

func TestPlanRejectsLocalCollisionAndPendingMove(t *testing.T) {
	f := setup(t)
	path := filepath.Join(f.roots["overworld"], "region", "r.-1.-1.mca")
	if err := os.WriteFile(path, f.want["region/r.-1.-1.mca"], 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Plan(context.Background(), f.db, f.roots); err == nil {
		t.Fatal("accepted overlapping local and remote data")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := f.db.BeginRecall(f.key, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := Plan(context.Background(), f.db, f.roots); err == nil {
		t.Fatal("accepted pending recall")
	}
}

type badFetcher struct{}

func (badFetcher) Fetch(context.Context, index.Key, string, string, *localspace.Ledger) (objectstore.Prepared, error) {
	return objectstore.Prepared{}, errors.New("remote unavailable")
}

func TestExportFailureDoesNotPublishManifest(t *testing.T) {
	f := setup(t)
	plan, err := Plan(context.Background(), f.db, f.roots)
	if err != nil {
		t.Fatal(err)
	}
	if err := Export(context.Background(), plan, badFetcher{}, f.ledger, f.stage, f.output); err == nil {
		t.Fatal("missing remote accepted")
	}
	if _, err := os.Stat(filepath.Join(f.output, "manifest.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("failure published manifest")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Export(ctx, plan, f.store, f.ledger, f.stage, f.output); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}

type corruptFetcher struct{ source Fetcher }

func (f corruptFetcher) Fetch(ctx context.Context, key index.Key, stage, hash string, ledger *localspace.Ledger) (objectstore.Prepared, error) {
	p, err := f.source.Fetch(ctx, key, stage, hash, ledger)
	if err != nil {
		return p, err
	}
	file := p.Manifest.Files[0]
	path := filepath.Join(p.Path, file.Component, file.Filename)
	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 {
		return objectstore.Prepared{}, errors.Join(err, p.Cleanup())
	}
	data[0] ^= 0xff
	if err := os.WriteFile(path, data, 0600); err != nil {
		return objectstore.Prepared{}, errors.Join(err, p.Cleanup())
	}
	return p, nil
}

func TestExportRejectsChangedFetchedBytes(t *testing.T) {
	f := setup(t)
	plan, err := Plan(context.Background(), f.db, f.roots)
	if err != nil {
		t.Fatal(err)
	}
	if err := Export(context.Background(), plan, corruptFetcher{f.store}, f.ledger, f.stage, f.output); err == nil {
		t.Fatal("accepted corrupted fetched data")
	}
	if _, err := os.Stat(filepath.Join(f.output, "manifest.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("corrupt export published a manifest")
	}
	if pending, err := f.ledger.List(context.Background()); err != nil || len(pending) != 0 {
		t.Fatalf("staging reservations: %v, %v", pending, err)
	}
}

func TestPlanRejectsLegacyRemoteState(t *testing.T) {
	f := setup(t)
	tier := filepath.Join(f.roots["nether"], ".world-tier", "remote")
	if err := os.MkdirAll(tier, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := Plan(context.Background(), f.db, f.roots); err == nil {
		t.Fatal("accepted legacy remote markers without an index")
	}
}

func TestMountCheckRejectsHiddenSubtrees(t *testing.T) {
	mounts := "1 0 8:1 / / rw - ext4 /dev/root rw\n2 1 0:2 / /world/a\\040b/region rw - fuse.test test rw\n"
	if err := checkMounts(mounts, map[string]string{"overworld": "/world/a b"}); err == nil {
		t.Fatal("accepted a mount hiding world files")
	}
	if err := checkMounts(mounts, map[string]string{"overworld": "/world/other"}); err != nil {
		t.Fatal(err)
	}
	if err := checkMounts("broken", map[string]string{"overworld": "/world"}); err == nil {
		t.Fatal("accepted invalid mount table")
	}
}
