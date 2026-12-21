//go:build linux

// Package tierdaemon assembles the guarded recovery and mount lifecycle.
// Transfers require an explicitly enabled pilot or automatic run.
package tierdaemon

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/catalog"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/recall"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/startup"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tierexport"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"
)

// Config names already-prepared backing directories and empty visible
// component directories. Preparing or moving a live world is outside Start.
type Config struct {
	StateDirectory, StagingRoot, ControlDirectory, ChunkyLock, PaperService string
	Backing, Visible                                                        map[string]string
	Remote                                                                  sftptransport.Config
	AccountRoot                                                             string
	Tier2LimitBytes                                                         int64
	MinFreeBytes                                                            uint64
	AllowPilot                                                              bool
	AllowRetirement                                                         bool
	Automatic                                                               *AutomaticConfig
}

type remoteStore interface {
	transfer.Tier2Store
	recall.Fetcher
	HoldVerified(context.Context, localspace.Reference) (localspace.SourceLease, error)
	CheckStaging(context.Context) error
	MeasureAccountUsage(context.Context, string) (sftpstore.Usage, error)
	RemoteLocation() (string, string, string)
	PutBounded(context.Context, string, index.Key, int64) (objectstore.Manifest, error)
}

type offlineSession interface {
	transfer.OfflineGuard
	io.Closer
}

type dependencies struct {
	quota   func(context.Context, Config) error
	store   func(Config) (remoteStore, error)
	offline func(context.Context, *transfer.OfflinePaperGuard) (offlineSession, error)
	mount   func(context.Context, *startup.Owner, []startup.MountSpec) (io.Closer, error)
}

// Runtime retains the lifecycle lock and all state until its mounts close.
// A non-nil Runtime returned with an error must be closed again if cleanup
// failed. Do not stop the process while a mount remains active.
type Runtime struct {
	lifetime     sync.RWMutex
	pilot        sync.Mutex
	automatic    sync.Mutex
	stopOnce     sync.Once
	done         chan struct{}
	closing      bool
	cfg          Config
	store        remoteStore
	chunky       *chunkylock.Lock
	roots        map[string]map[string]*regionfs.Root
	owner        *startup.Owner
	index        *index.Store
	ledger       *localspace.Ledger
	offline      offlineSession
	mounts       io.Closer
	guard        *transfer.OfflinePaperGuard
	beginOffline func(context.Context, *transfer.OfflinePaperGuard) (offlineSession, error)
}

// Start requires stopped Paper and Chunky writers, a valid index, a
// dedicated verified remote quota and prearranged mount directories. The
// caller must keep all world writers managed by the Paper startup gate.
func Start(ctx context.Context, cfg Config) (*Runtime, error) {
	return start(ctx, cfg, productionDependencies())
}

func productionDependencies() dependencies {
	return dependencies{
		quota: func(ctx context.Context, c Config) error {
			limits, err := index.Tier2LimitsFor(c.Tier2LimitBytes)
			if err != nil {
				return err
			}
			_, err = osquota.CollectRemoteQuota(ctx, c.Remote, c.AccountRoot, limits.Hard)
			return err
		},
		store: func(c Config) (remoteStore, error) {
			return sftpstore.NewWithLimit(c.Remote, c.AccountRoot, c.Tier2LimitBytes)
		},
		offline: func(ctx context.Context, g *transfer.OfflinePaperGuard) (offlineSession, error) {
			return g.Begin(ctx)
		},
		mount: func(ctx context.Context, owner *startup.Owner, specs []startup.MountSpec) (io.Closer, error) {
			set, err := startup.StartMounts(ctx, owner, specs)
			if set == nil {
				return nil, err
			}
			return set, err
		},
	}
}

func start(ctx context.Context, cfg Config, deps dependencies) (_ *Runtime, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg.Backing = clonePaths(cfg.Backing)
	cfg.Visible = clonePaths(cfg.Visible)
	if cfg.Automatic != nil {
		automatic := *cfg.Automatic
		cfg.Automatic = &automatic
	}
	if err := validate(cfg); err != nil {
		return nil, err
	}
	if err := deps.quota(ctx, cfg); err != nil {
		return nil, fmt.Errorf("verify remote quota: %w", err)
	}
	store, err := deps.store(cfg)
	if err != nil {
		return nil, err
	}
	r := &Runtime{cfg: cfg, store: store, roots: make(map[string]map[string]*regionfs.Root), done: make(chan struct{})}
	fail := func(cause error) (*Runtime, error) {
		if closeErr := r.Close(); closeErr != nil {
			return r, errors.Join(cause, closeErr)
		}
		return nil, cause
	}
	r.owner, err = startup.AcquireOwner(filepath.Join(cfg.StateDirectory, "owner.lock"))
	if err != nil {
		return fail(err)
	}
	lock, err := chunkylock.Open(cfg.ChunkyLock)
	if err != nil {
		return fail(err)
	}
	r.chunky = lock
	guard := &transfer.OfflinePaperGuard{Owner: r.owner, ControlDirectory: cfg.ControlDirectory,
		Roots: cfg.Backing, Chunky: lock, Service: cfg.PaperService}
	r.guard, r.beginOffline = guard, deps.offline
	r.offline, err = deps.offline(ctx, guard)
	if err != nil {
		return fail(err)
	}
	if r.offline == nil {
		return fail(errors.New("offline barrier is missing"))
	}
	// Legacy remote markers live at the visible dimension root, outside the
	// relocated components. The new index cannot restore those regions.
	for _, dimension := range dimensions {
		for _, root := range []string{cfg.Visible[dimension], cfg.Backing[dimension]} {
			if err := tierexport.CheckLegacyTierState(ctx, root); err != nil {
				return fail(fmt.Errorf("%s legacy tier preflight: %w", dimension, err))
			}
		}
	}
	indexPath := filepath.Join(cfg.StateDirectory, "region-index.db")
	if err := privateDatabase(indexPath); err != nil {
		return fail(err)
	}
	r.index, err = index.OpenWithOptions(indexPath, index.Options{Tier2LimitBytes: cfg.Tier2LimitBytes})
	if err != nil {
		return fail(err)
	}
	ledgerPath := filepath.Join(cfg.StateDirectory, "space.db")
	if _, statErr := os.Lstat(ledgerPath); statErr == nil {
		if err := startup.RecoverStages(ctx, r.owner, ledgerPath, cfg.MinFreeBytes, r.index,
			map[string]localspace.SourceVerifier{"tier2": store.HoldVerified}); err != nil {
			return fail(err)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fail(statErr)
	} else if err := requireNoStages(cfg.StagingRoot); err != nil {
		return fail(err)
	}
	r.ledger, err = localspace.Open(ledgerPath, cfg.MinFreeBytes)
	if err != nil {
		return fail(err)
	}
	restorer := &recall.Restorer{Index: r.index, Source: store, Ledger: r.ledger,
		StagingRoot: cfg.StagingRoot, Roots: cfg.Backing}
	mover := &transfer.Mover{Index: r.index, Tier2: store, Offline: r.offline,
		Source: transfer.FilesystemSourceRemover{}}
	reconcile := &transfer.StartupReconciler{Index: r.index, Mover: mover,
		Recall: restorer, Offline: r.offline, Roots: cfg.Backing}
	if err := reconcile.Reconcile(ctx); err != nil {
		return fail(err)
	}
	if err := requireNoStages(cfg.StagingRoot); err != nil {
		return fail(err)
	}
	if err := verifyInventory(ctx, r.index, r.offline, cfg.Backing); err != nil {
		return fail(err)
	}
	var specs []startup.MountSpec
	for _, dimension := range dimensions {
		r.roots[dimension] = make(map[string]*regionfs.Root)
		for _, component := range components {
			base, err := catalog.New(r.index, restorer, dimension, component)
			if err != nil {
				return fail(err)
			}
			root, err := regionfs.NewRoot(filepath.Join(cfg.Backing[dimension], component), base)
			if err != nil {
				return fail(err)
			}
			r.roots[dimension][component] = root
			specs = append(specs, startup.MountSpec{Path: filepath.Join(cfg.Visible[dimension], component), Root: root})
		}
	}
	r.mounts, err = deps.mount(ctx, r.owner, specs)
	if err != nil {
		return fail(err)
	}
	if r.mounts == nil {
		return fail(errors.New("mount set is missing"))
	}
	// Paper may start only after every component is mounted and validated.
	offline := r.offline
	r.offline = nil
	if err := offline.Close(); err != nil {
		return fail(err)
	}
	return r, nil
}

// Close leaves the owner, index and ledger open if unmounting fails.
// Stop Paper before closing the runtime.
func (r *Runtime) Close() error {
	if r == nil {
		return nil
	}
	r.stopOnce.Do(func() {
		if r.done != nil {
			close(r.done)
		}
	})
	r.lifetime.Lock()
	defer r.lifetime.Unlock()
	r.closing = true
	if r.mounts != nil {
		if r.offline == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			offline, err := r.beginOffline(ctx, r.guard)
			if err != nil || offline == nil {
				return errors.Join(errors.New("stop Paper before unmounting"), err)
			}
			r.offline = offline
		}
		if err := r.mounts.Close(); err != nil {
			return fmt.Errorf("close mounts: %w", err)
		}
		r.mounts = nil
	}
	var errs []error
	if r.offline != nil {
		errs = append(errs, r.offline.Close())
		r.offline = nil
	}
	if r.ledger != nil {
		if err := r.ledger.Close(); err != nil {
			return errors.Join(append(errs, err)...)
		}
		r.ledger = nil
	}
	if r.index != nil {
		errs = append(errs, r.index.Close())
		r.index = nil
	}
	if r.owner != nil {
		errs = append(errs, r.owner.Close())
		r.owner = nil
	}
	return errors.Join(errs...)
}

func clonePaths(paths map[string]string) map[string]string {
	result := make(map[string]string, len(paths))
	for name, path := range paths {
		result[name] = path
	}
	return result
}

var dimensions = []string{"overworld", "nether", "end"}
var components = []string{"region", "entities", "poi"}

func privateDatabase(path string) error {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Mode&0022 != 0 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return errors.New("a bootstrapped, owned index is required")
	}
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}).String())
	if err != nil {
		return err
	}
	defer db.Close()
	var integrity string
	if err := db.QueryRow("PRAGMA quick_check").Scan(&integrity); err != nil || integrity != "ok" {
		return errors.New("index integrity check failed")
	}
	var version, count int
	if err := db.QueryRow("SELECT version FROM schema_meta").Scan(&version); err != nil || version != 3 {
		return errors.New("unsupported or incomplete index")
	}
	if err := db.QueryRow("SELECT count(*) FROM schema_meta").Scan(&count); err != nil || count != 1 {
		return errors.New("invalid index version record")
	}
	for _, query := range []string{
		"SELECT dimension,region_x,region_z,filename,tier,state,pinned,remote_ready,pending_ready,raw_bytes,stored_bytes,sha256,stored_sha256,pending_bytes,pending_stored_sha256,last_accessed,last_modified,tier_changed_at FROM regions LIMIT 0",
		"SELECT dimension,region_x,region_z,component,filename,raw_bytes,sha256,mode,modified_at FROM bundle_files LIMIT 0",
		"SELECT tier,hard_limit,high_water,used_bytes,reserved_bytes,external_bytes,external_measured_at FROM tier_quota LIMIT 0",
		"SELECT reservation_id,tier,bytes,critical,created_at FROM quota_reservations LIMIT 0",
		"SELECT dimension,region_x,region_z,tier,stored_bytes,stored_sha256,created_at FROM remote_retirements LIMIT 0",
	} {
		rows, err := db.Query(query)
		if err != nil {
			return errors.New("incomplete index schema")
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return nil
}

func requireNoStages(root string) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".fiesta-recall-") {
			return errors.New("unreconciled recall stage requires review")
		}
	}
	return nil
}

func validate(c Config) error {
	if _, err := index.Tier2LimitsFor(c.Tier2LimitBytes); err != nil {
		return err
	}
	if len(c.Backing) != len(dimensions) || len(c.Visible) != len(dimensions) ||
		c.PaperService == "" || c.MinFreeBytes < 15<<30 ||
		!filepath.IsAbs(c.ChunkyLock) || filepath.Clean(c.ChunkyLock) != c.ChunkyLock {
		return errors.New("all dimensions, Paper service, Chunky lock and a 15 GiB minimum reserve are required")
	}
	if c.AllowRetirement && !c.AllowPilot {
		return errors.New("retirement requires explicit pilot authorization")
	}
	if c.Automatic != nil {
		if !c.AllowPilot {
			return errors.New("automatic transfers require explicit pilot authorization")
		}
		if c.Automatic.RetireRetained && !c.AllowRetirement {
			return errors.New("automatic retirement requires explicit retirement authorization")
		}
		if err := c.Automatic.validate(c.MinFreeBytes); err != nil {
			return err
		}
		_, capacity, err := filesystemSpace(c.StagingRoot)
		if err != nil || c.Automatic.TargetFreeBytes > capacity {
			return errors.New("automatic free-space target exceeds or cannot verify filesystem capacity")
		}
	}
	if err := c.Remote.Validate(); err != nil {
		return err
	}
	if !filepath.IsAbs(c.AccountRoot) || filepath.Clean(c.AccountRoot) != c.AccountRoot ||
		c.AccountRoot == "/" || (c.Remote.Root != c.AccountRoot && !strings.HasPrefix(c.Remote.Root, c.AccountRoot+"/")) {
		return errors.New("remote account must contain the Tier 2 root")
	}
	dirs := []string{c.StateDirectory, c.StagingRoot, c.ControlDirectory}
	for _, dimension := range dimensions {
		dirs = append(dirs, c.Backing[dimension], c.Visible[dimension])
	}
	seen := make(map[[2]uint64]bool)
	var stageDev uint64
	for i, dir := range dirs {
		st, err := directory(dir)
		if err != nil {
			return fmt.Errorf("directory %d: %w", i, err)
		}
		id := [2]uint64{uint64(st.Dev), st.Ino}
		if seen[id] {
			return errors.New("directories must have distinct identities")
		}
		seen[id] = true
		if i < 3 && (st.Mode&0777 != 0700 || st.Uid != uint32(os.Geteuid())) {
			return errors.New("state, staging and control directories must be private and owned")
		}
		if i == 1 {
			stageDev = uint64(st.Dev)
		}
		if i >= 3 && (i-3)%2 == 0 && uint64(st.Dev) != stageDev {
			return errors.New("recall staging and backing dimensions must share a filesystem")
		}
		for _, previous := range dirs[:i] {
			if dir == previous || strings.HasPrefix(dir, previous+"/") || strings.HasPrefix(previous, dir+"/") {
				return errors.New("state, staging, control and dimension roots must be disjoint")
			}
		}
	}
	for _, dimension := range dimensions {
		for _, component := range components {
			back := filepath.Join(c.Backing[dimension], component)
			st, err := directory(back)
			if err != nil || uint64(st.Dev) != stageDev {
				return errors.New("all backing components must be real directories on the staging filesystem")
			}
			id := [2]uint64{uint64(st.Dev), st.Ino}
			if seen[id] {
				return errors.New("backing component aliases another directory")
			}
			seen[id] = true
			visible := filepath.Join(c.Visible[dimension], component)
			st, err = directory(visible)
			if err != nil {
				return errors.New("visible components must be real directories")
			}
			id = [2]uint64{uint64(st.Dev), st.Ino}
			if seen[id] {
				return errors.New("visible component aliases another directory")
			}
			seen[id] = true
			entries, err := os.ReadDir(visible)
			if err != nil || len(entries) != 0 {
				return errors.New("visible components must be empty before mounting")
			}
		}
	}
	return nil
}

func directory(path string) (unix.Stat_t, error) {
	var st unix.Stat_t
	if !filepath.IsAbs(path) || path == "/" || filepath.Clean(path) != path {
		return st, errors.New("clean absolute directory required")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path || unix.Lstat(path, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return st, errors.New("real directory required")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(path, &fs); err != nil || fs.Type == unix.FUSE_SUPER_MAGIC {
		return st, errors.New("local non-FUSE directory required")
	}
	return st, nil
}

// Inventory runs while all writers are excluded. Unindexed local regions remain
// ineligible for eviction until guarded discovery records their contents.
func verifyInventory(ctx context.Context, db *index.Store, offline transfer.OfflineGuard, roots map[string]string) error {
	for _, dimension := range dimensions {
		permit, err := offline.AcquireOffline(ctx, roots[dimension], index.Key{Dimension: dimension})
		if err != nil {
			return err
		}
		err = verifyDimension(ctx, db, roots[dimension], dimension)
		if err = errors.Join(err, permit.Close()); err != nil {
			return err
		}
	}
	return nil
}

func verifyDimension(ctx context.Context, db *index.Store, root, dimension string) error {
	inventory, err := bundle.Discover(ctx, root, dimension)
	if err != nil {
		return err
	}
	present := make(map[index.Key]bool)
	for _, key := range inventory.Keys() {
		present[key] = true
		region, err := db.Get(key)
		if errors.Is(err, index.ErrNotFound) {
			continue
		}
		if err != nil || region.Tier != index.India || region.State != index.Active ||
			region.RemoteReady || region.PendingReady {
			return fmt.Errorf("%s region %d,%d has no matching active local marker", dimension, key.RegionX, key.RegionZ)
		}
	}
	local, err := db.LocalRegions(dimension)
	if err != nil {
		return err
	}
	for _, region := range local {
		if !present[region.Key] {
			return fmt.Errorf("%s region %d,%d is missing locally", dimension, region.RegionX, region.RegionZ)
		}
	}
	return db.MarkLocalObserved(dimension, time.Now().UTC())
}
