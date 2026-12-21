//go:build linux

package tierdaemon

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/startup"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
)

type testStore struct {
	*objectstore.Store
	usage sftpstore.Usage
}

func (s *testStore) MeasureAccountUsage(context.Context, string) (sftpstore.Usage, error) {
	return s.usage, nil
}
func (s *testStore) RemoteLocation() (string, string, string) {
	return "test", "/account/tier2", "/account"
}
func (s *testStore) PutBounded(ctx context.Context, root string, key index.Key, max int64) (objectstore.Manifest, error) {
	files, err := bundle.ScanRegion(ctx, root, key)
	if err != nil {
		return objectstore.Manifest{}, err
	}
	var size int64
	for _, file := range files {
		size += file.RawBytes
	}
	if size > max {
		return objectstore.Manifest{}, errors.New("too large")
	}
	return s.Put(ctx, root, key)
}

type testOffline struct {
	roots  map[string]string
	closed bool
}

func (s *testOffline) AcquireOffline(ctx context.Context, root string, key index.Key) (io.Closer, error) {
	if s.closed || s.roots[key.Dimension] != root || ctx.Err() != nil {
		return nil, errors.New("invalid offline lease")
	}
	return testClose{}, nil
}
func (s *testOffline) Close() error { s.closed = true; return nil }

type testClose struct{}

func (testClose) Close() error { return nil }

type testMount struct {
	fail   bool
	closed bool
}

func (m *testMount) Close() error {
	if m.fail {
		m.fail = false
		return errors.New("busy mount")
	}
	m.closed = true
	return nil
}

type fixture struct {
	cfg         Config
	deps        dependencies
	mount       *testMount
	specs       []startup.MountSpec
	sessions    []*testOffline
	denyOffline bool
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	base := t.TempDir()
	cfg := Config{
		StateDirectory: filepath.Join(base, "state"), StagingRoot: filepath.Join(base, "stage"),
		ControlDirectory: filepath.Join(base, "control"), ChunkyLock: filepath.Join(base, "chunky.lock"),
		PaperService: "test-paper.service", Backing: map[string]string{}, Visible: map[string]string{},
		AccountRoot: "/account", MinFreeBytes: 15 << 30,
		Remote: sftptransport.Config{Address: "localhost:22", Username: "test", IdentityFile: "/test/key",
			HostKeySHA256:    "SHA256:" + base64.RawStdEncoding.EncodeToString(make([]byte, 32)),
			HostKeyAlgorithm: "ssh-ed25519", Root: "/account/tier2", ConnectTimeout: time.Second},
	}
	mkdir := func(path string) {
		t.Helper()
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{cfg.StateDirectory, cfg.StagingRoot, cfg.ControlDirectory} {
		mkdir(path)
	}
	for _, dim := range dimensions {
		cfg.Backing[dim] = filepath.Join(base, "back", dim)
		cfg.Visible[dim] = filepath.Join(base, "visible", dim)
		for _, comp := range components {
			mkdir(filepath.Join(cfg.Backing[dim], comp))
			mkdir(filepath.Join(cfg.Visible[dim], comp))
		}
		data := make([]byte, 8192)
		copy(data[4096:], []byte(dim))
		if err := os.WriteFile(filepath.Join(cfg.Backing[dim], "region", "r.0.0.mca"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{cfg.ChunkyLock, filepath.Join(cfg.ControlDirectory, "control.lock")} {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	db, err := index.Open(filepath.Join(cfg.StateDirectory, "region-index.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := objectstore.New(filepath.Join(base, "objects"))
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{cfg: cfg, mount: &testMount{}}
	f.deps = dependencies{
		quota: func(context.Context, Config) error { return nil },
		store: func(Config) (remoteStore, error) {
			return &testStore{Store: store, usage: sftpstore.Usage{MeasuredAt: time.Now()}}, nil
		},
		offline: func(ctx context.Context, g *transfer.OfflinePaperGuard) (offlineSession, error) {
			if f.denyOffline {
				return nil, errors.New("Paper still running")
			}
			s := &testOffline{roots: g.Roots}
			f.sessions = append(f.sessions, s)
			return s, nil
		},
		mount: func(ctx context.Context, owner *startup.Owner, specs []startup.MountSpec) (io.Closer, error) {
			if err := owner.Verify(); err != nil {
				return nil, err
			}
			f.specs = specs
			return f.mount, nil
		},
	}
	return f
}

func TestRuntimeLifecycleAndInventory(t *testing.T) {
	f := newFixture(t)
	r, err := start(context.Background(), f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.specs) != 9 || len(f.sessions) != 1 || !f.sessions[0].closed {
		t.Fatal("mount or barrier lifecycle incorrect")
	}
	for _, dim := range dimensions {
		if _, err := r.index.Get(index.Key{Dimension: dim}); !errors.Is(err, index.ErrNotFound) {
			t.Fatalf("unindexed %s was accepted for eviction: %v", dim, err)
		}
	}
	if _, err := r.Pilot(context.Background(), index.Key{Dimension: "overworld"}); err == nil {
		t.Fatal("disabled pilot accepted")
	}
	if _, err := r.Retire(context.Background(), index.Key{Dimension: "overworld"}); err == nil {
		t.Fatal("disabled retirement accepted")
	}
	f.denyOffline = true
	if err := r.Close(); err == nil || f.mount.closed {
		t.Fatal("unmounted while Paper running")
	}
	if _, err := startup.AcquireOwner(filepath.Join(f.cfg.StateDirectory, "owner.lock")); err == nil {
		t.Fatal("owner released while mounted")
	}
	f.denyOffline = false
	f.mount.fail = true
	if err := r.Close(); err == nil || f.mount.closed {
		t.Fatal("unmount failure ignored")
	}
	if _, err := startup.AcquireOwner(filepath.Join(f.cfg.StateDirectory, "owner.lock")); err == nil {
		t.Fatal("owner released after failed unmount")
	}
	if err := r.Close(); err != nil || !f.mount.closed {
		t.Fatalf("retry close: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	owner, err := startup.AcquireOwner(filepath.Join(f.cfg.StateDirectory, "owner.lock"))
	if err != nil {
		t.Fatal(err)
	}
	_ = owner.Close()
}

func TestRetirementRequiresExplicitAuthorization(t *testing.T) {
	f := newFixture(t)
	f.cfg.AllowRetirement = true
	if _, err := start(context.Background(), f.cfg, f.deps); err == nil {
		t.Fatal("retirement accepted without pilot authorization")
	}
	f.cfg.AllowPilot = true
	r, err := start(context.Background(), f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.Retire(context.Background(), index.Key{Dimension: "invalid"}); err == nil {
		t.Fatal("invalid dimension accepted")
	}
	if _, err := r.Retire(context.Background(), index.Key{Dimension: "overworld"}); !errors.Is(err, index.ErrNotFound) {
		t.Fatalf("missing retirement: %v", err)
	}
}

func TestRuntimeFailsClosedBeforeMount(t *testing.T) {
	for _, scenario := range []string{"quota", "missing index", "staging", "symlink", "local missing", "legacy visible", "legacy backing", "offline"} {
		t.Run(scenario, func(t *testing.T) {
			f := newFixture(t)
			switch scenario {
			case "quota":
				f.deps.quota = func(context.Context, Config) error { return errors.New("quota unavailable") }
			case "missing index":
				if err := os.Remove(filepath.Join(f.cfg.StateDirectory, "region-index.db")); err != nil {
					t.Fatal(err)
				}
			case "staging":
				if err := os.Mkdir(filepath.Join(f.cfg.StagingRoot, ".fiesta-recall-orphan"), 0700); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				f.cfg.Backing["end"] = filepath.Join(f.cfg.Backing["end"], "link")
				if err := os.Symlink(f.cfg.Backing["nether"], f.cfg.Backing["end"]); err != nil {
					t.Fatal(err)
				}
			case "local missing":
				db, err := index.Open(filepath.Join(f.cfg.StateDirectory, "region-index.db"))
				if err != nil {
					t.Fatal(err)
				}
				files, err := bundle.ScanRegion(context.Background(), f.cfg.Backing["end"], index.Key{Dimension: "end"})
				if err != nil {
					t.Fatal(err)
				}
				if err := db.InsertLocalBundle(index.Key{Dimension: "end"}, files, time.Now()); err != nil {
					t.Fatal(err)
				}
				_ = db.Close()
				if err := os.Remove(filepath.Join(f.cfg.Backing["end"], "region", "r.0.0.mca")); err != nil {
					t.Fatal(err)
				}
			case "legacy visible", "legacy backing":
				root := f.cfg.Visible["nether"]
				if scenario == "legacy backing" {
					root = f.cfg.Backing["nether"]
				}
				if err := os.MkdirAll(filepath.Join(root, ".world-tier", "remote"), 0700); err != nil {
					t.Fatal(err)
				}
			case "offline":
				f.denyOffline = true
			}
			r, err := start(context.Background(), f.cfg, f.deps)
			if err == nil || r != nil || len(f.specs) != 0 {
				t.Fatalf("unsafe startup: %v %v", r, err)
			}
			owner, err := startup.AcquireOwner(filepath.Join(f.cfg.StateDirectory, "owner.lock"))
			if err != nil {
				t.Fatalf("owner leaked: %v", err)
			}
			_ = owner.Close()
		})
	}
}

func TestRuntimeRecoversUnpublishedCopyBeforeMount(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	store, err := f.deps.store(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	key := index.Key{Dimension: "nether"}
	root := f.cfg.Backing[key.Dimension]
	files, err := bundle.ScanRegion(ctx, root, key)
	if err != nil {
		t.Fatal(err)
	}
	db, err := index.Open(filepath.Join(f.cfg.StateDirectory, "region-index.db"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := db.InsertLocalBundle(key, files, now); err != nil {
		t.Fatal(err)
	}
	if err := db.ConfigureQuota(index.USA, index.Tier2HardLimit, index.Tier2HighWater, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.ReconcileExternalUsage(index.USA, 0, now); err != nil {
		t.Fatal(err)
	}
	manifest, err := store.Put(ctx, root, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.BeginMove(key, index.USA, now); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := start(ctx, f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	row, err := r.index.Get(key)
	if err != nil || row.State != index.Active || row.Tier != index.India || row.RemoteReady {
		t.Fatalf("recovery did not retain local authority: %+v, %v", row, err)
	}
	if _, err := store.Verify(ctx, key, manifest.BundleSHA256); !errors.Is(err, objectstore.ErrObjectAbsent) {
		t.Fatalf("unpublished copy not removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "region", "r.0.0.mca")); err != nil {
		t.Fatalf("local copy missing: %v", err)
	}
}

func TestRuntimeRetainsOwnerAfterPartialMountFailure(t *testing.T) {
	f := newFixture(t)
	f.mount.fail = true
	f.deps.mount = func(context.Context, *startup.Owner, []startup.MountSpec) (io.Closer, error) {
		return f.mount, errors.New("partial mount")
	}
	r, err := start(context.Background(), f.cfg, f.deps)
	if err == nil || r == nil {
		t.Fatal("partial mount cleanup failure was lost")
	}
	if _, err := startup.AcquireOwner(filepath.Join(f.cfg.StateDirectory, "owner.lock")); err == nil {
		t.Fatal("owner released with a mount still active")
	}
	if err := r.Close(); err != nil || !f.mount.closed {
		t.Fatalf("retry close: %v", err)
	}
}

func TestRuntimeResetsOldLocalAccessEvidence(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	key := index.Key{Dimension: "end"}
	files, err := bundle.ScanRegion(ctx, f.cfg.Backing["end"], key)
	if err != nil {
		t.Fatal(err)
	}
	db, err := index.Open(filepath.Join(f.cfg.StateDirectory, "region-index.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertLocalBundle(key, files, time.Now().Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := start(ctx, f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	row, err := r.index.Get(key)
	if err != nil || time.Since(row.LastAccessed) > time.Minute {
		t.Fatalf("old idle evidence retained: %+v %v", row, err)
	}
}

func TestRuntimeLeavesUnindexedContentForGuardedDiscovery(t *testing.T) {
	f := newFixture(t)
	f.cfg.AllowPilot = true
	key := index.Key{Dimension: "overworld"}
	path := filepath.Join(f.cfg.Backing[key.Dimension], "region", "r.0.0.mca")
	data := make([]byte, 8192)
	data[2], data[3] = 3, 1
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	r, err := start(context.Background(), f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.index.Get(key); !errors.Is(err, index.ErrNotFound) {
		t.Fatalf("unvalidated region was indexed: %v", err)
	}
	if _, err := bundle.ScanRegion(context.Background(), f.cfg.Backing[key.Dimension], key); err == nil {
		t.Fatal("invalid region passed bundle validation")
	}
	if _, err := r.Pilot(context.Background(), key); err == nil {
		t.Fatal("unindexed region was eligible for offload")
	}
}

func TestPilotRejectsFreshAndPinnedRegions(t *testing.T) {
	f := newFixture(t)
	f.cfg.AllowPilot = true
	r, err := start(context.Background(), f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	key := index.Key{Dimension: "overworld"}
	files, err := bundle.ScanRegion(context.Background(), f.cfg.Backing[key.Dimension], key)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.index.InsertLocalBundle(key, files, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Pilot(context.Background(), key); err == nil {
		t.Fatal("fresh region was accepted")
	}
	if err := r.index.SetPinned(key, true); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Pilot(context.Background(), key); err == nil {
		t.Fatal("pinned region was accepted")
	}
	if _, err := r.index.GetQuota(index.USA); !errors.Is(err, index.ErrNotFound) {
		t.Fatalf("rejected pilot changed quota: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Pilot(context.Background(), key); err == nil {
		t.Fatal("closed runtime accepted a pilot")
	}
}

func TestRuntimeDisposableMounts(t *testing.T) {
	if os.Getenv("FIESTA_TEST_FUSE") != "1" {
		t.Skip("requires FUSE")
	}
	f := newFixture(t)
	f.deps.mount = func(ctx context.Context, owner *startup.Owner, specs []startup.MountSpec) (io.Closer, error) {
		set, err := startup.StartMounts(ctx, owner, specs)
		if set == nil {
			return nil, err
		}
		f.specs = specs
		return set, err
	}
	r, err := start(context.Background(), f.cfg, f.deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, dim := range dimensions {
		file := filepath.Join("region", "r.0.0.mca")
		got, err := os.ReadFile(filepath.Join(f.cfg.Visible[dim], file))
		if err != nil {
			t.Fatal(err)
		}
		want, err := os.ReadFile(filepath.Join(f.cfg.Backing[dim], file))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s read mismatch: %v", dim, err)
		}
	}
}
