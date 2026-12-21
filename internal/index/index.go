package index

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type Tier int

const (
	India Tier = iota + 1
	USA
	Drive
)

type State string

const (
	Active      State = "ACTIVE"
	MigratingT2 State = "MIGRATING_T2"
	Warm        State = "WARM"
	MigratingT3 State = "MIGRATING_T3"
	Cold        State = "COLD"
	RecallingT1 State = "RECALLING_T1"
)

var (
	ErrNotFound           = errors.New("region not found")
	ErrConflict           = errors.New("region state changed")
	ErrHardLimit          = errors.New("storage hard limit would be exceeded")
	ErrHighWater          = errors.New("storage high-water mark blocks noncritical growth")
	ErrTier3Disabled      = errors.New("Tier 3 is disabled")
	ErrExternalUsageStale = errors.New("Tier 2 external usage measurement is missing or stale")
)

const Tier2HardLimit int64 = 30_000_000_000
const Tier2HighWater int64 = 28_000_000_000
const Tier3HardLimit int64 = 3_000_000_000_000
const ExternalUsageFreshness = 60 * time.Second

type Tier2Limits struct {
	Hard int64
	High int64
}

// Tier2LimitsFor defaults to the temporary 30 GB allocation. Larger
// allocations require an explicit setting and a matching OS quota proof.
func Tier2LimitsFor(hard int64) (Tier2Limits, error) {
	switch {
	case hard == 0 || hard == Tier2HardLimit:
		return Tier2Limits{Tier2HardLimit, Tier2HighWater}, nil
	case hard >= 80_000_000_000 && hard <= 100_000_000_000:
		return Tier2Limits{hard, hard - 5_000_000_000}, nil
	default:
		return Tier2Limits{}, errors.New("Tier 2 limit must be 30 GB or explicitly approved between 80 and 100 GB")
	}
}

func validateTier2Limits(tier Tier, hard, high int64, limits Tier2Limits) error {
	if tier == USA && (hard != limits.Hard || high != limits.High) {
		return errors.New("Tier 2 quota must use the configured hard limit and high-water mark")
	}
	return nil
}

func (s *Store) checkTier2Limits(tx *sql.Tx, tier Tier) error {
	if tier != USA {
		return nil
	}
	var hard, high int64
	if err := tx.QueryRow(`SELECT hard_limit,high_water FROM tier_quota WHERE tier=?`, int(tier)).Scan(&hard, &high); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	return validateTier2Limits(tier, hard, high, s.tier2Limits)
}

type Key struct {
	Dimension string
	RegionX   int64
	RegionZ   int64
}

type Region struct {
	Key
	Filename            string
	Tier                Tier
	State               State
	Pinned              bool
	RemoteReady         bool
	PendingReady        bool
	RawBytes            int64
	StoredBytes         int64
	SHA256              string
	StoredSHA256        string
	PendingBytes        int64
	PendingStoredSHA256 string
	LastAccessed        time.Time
	LastModified        time.Time
	TierChanged         time.Time
}

type BundleFile struct {
	Component string
	Filename  string
	RawBytes  int64
	SHA256    string
	Mode      uint32
	ModTime   time.Time
}

type RemoteFile struct {
	Region Region
	File   BundleFile
}

// Retirement retains the identity and quota charge of a recalled remote copy
// until a separate, guarded cleanup verifies and removes it.
type Retirement struct {
	Key
	Tier         Tier
	StoredBytes  int64
	StoredSHA256 string
	CreatedAt    time.Time
}

type Store struct {
	db           *sql.DB
	tier3Enabled bool
	tier2Limits  Tier2Limits
}

func Open(path string) (*Store, error) {
	return OpenWithOptions(path, Options{})
}

type Options struct {
	Tier3Enabled    bool
	Tier2LimitBytes int64
}

func OpenWithOptions(path string, options Options) (*Store, error) {
	limits, err := Tier2LimitsFor(options.Tier2LimitBytes)
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(path) {
		return nil, errors.New("index path must be absolute")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	dsn := (&url.URL{Scheme: "file", Path: path}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	store := &Store{db: db, tier3Enabled: options.Tier3Enabled, tier2Limits: limits}
	if err := store.init(); err != nil {
		_ = db.Close()
		return nil, err
	}
	if quota, err := store.GetQuota(USA); err == nil {
		if err := validateTier2Limits(USA, quota.HardLimit, quota.HighWater, limits); err != nil {
			_ = db.Close()
			return nil, err
		}
	} else if !errors.Is(err, ErrNotFound) {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) Close() error             { return s.db.Close() }
func (s *Store) Tier2Limits() Tier2Limits { return s.tier2Limits }

func (s *Store) init() error {
	for _, statement := range []string{
		`PRAGMA busy_timeout=5000`,
		`PRAGMA journal_mode=WAL`,
		`PRAGMA synchronous=FULL`,
		`PRAGMA foreign_keys=ON`,
		`CREATE TABLE IF NOT EXISTS schema_meta (version INTEGER NOT NULL)`,
		`INSERT INTO schema_meta(version) SELECT 2 WHERE NOT EXISTS (SELECT 1 FROM schema_meta)`,
		`CREATE TABLE IF NOT EXISTS regions (
			dimension TEXT NOT NULL CHECK (dimension IN ('overworld','nether','end')),
			region_x INTEGER NOT NULL,
			region_z INTEGER NOT NULL,
			filename TEXT NOT NULL,
			tier INTEGER NOT NULL CHECK (tier BETWEEN 1 AND 3),
			state TEXT NOT NULL CHECK (state IN ('ACTIVE','MIGRATING_T2','WARM','MIGRATING_T3','COLD','RECALLING_T1')),
			pinned INTEGER NOT NULL CHECK (pinned IN (0,1)),
			remote_ready INTEGER NOT NULL CHECK (remote_ready IN (0,1)),
			pending_ready INTEGER NOT NULL CHECK (pending_ready IN (0,1)),
			raw_bytes INTEGER NOT NULL CHECK (raw_bytes >= 0),
			stored_bytes INTEGER NOT NULL CHECK (stored_bytes >= 0),
			sha256 TEXT NOT NULL,
			stored_sha256 TEXT NOT NULL,
			pending_bytes INTEGER NOT NULL DEFAULT 0 CHECK (pending_bytes >= 0),
			pending_stored_sha256 TEXT NOT NULL DEFAULT '',
			last_accessed INTEGER NOT NULL,
			last_modified INTEGER NOT NULL,
			tier_changed_at INTEGER NOT NULL,
			PRIMARY KEY (dimension, region_x, region_z),
			UNIQUE (dimension, filename)
		)`,
		`CREATE INDEX IF NOT EXISTS regions_eviction ON regions(tier,state,pinned,last_accessed,raw_bytes DESC)`,
		`CREATE TABLE IF NOT EXISTS bundle_files (
			dimension TEXT NOT NULL,
			region_x INTEGER NOT NULL,
			region_z INTEGER NOT NULL,
			component TEXT NOT NULL CHECK (component IN ('region','entities','poi')),
			filename TEXT NOT NULL,
			raw_bytes INTEGER NOT NULL CHECK (raw_bytes > 0),
			sha256 TEXT NOT NULL,
			mode INTEGER NOT NULL CHECK (mode BETWEEN 0 AND 511),
			modified_at INTEGER NOT NULL,
			PRIMARY KEY (dimension,region_x,region_z,component,filename),
			FOREIGN KEY (dimension,region_x,region_z) REFERENCES regions(dimension,region_x,region_z) ON DELETE CASCADE
		)`,
		`CREATE TABLE IF NOT EXISTS tier_quota (
			tier INTEGER PRIMARY KEY CHECK (tier BETWEEN 1 AND 3),
			hard_limit INTEGER NOT NULL CHECK (hard_limit > 0),
			high_water INTEGER NOT NULL CHECK (high_water >= 0 AND high_water <= hard_limit),
			used_bytes INTEGER NOT NULL CHECK (used_bytes >= 0),
			reserved_bytes INTEGER NOT NULL DEFAULT 0 CHECK (reserved_bytes >= 0),
			external_bytes INTEGER NOT NULL DEFAULT 0 CHECK (external_bytes >= 0),
			external_measured_at INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS quota_reservations (
			reservation_id TEXT PRIMARY KEY,
			tier INTEGER NOT NULL REFERENCES tier_quota(tier),
			bytes INTEGER NOT NULL CHECK (bytes > 0),
			critical INTEGER NOT NULL CHECK (critical IN (0,1)),
			created_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS remote_retirements (
			dimension TEXT NOT NULL,
			region_x INTEGER NOT NULL,
			region_z INTEGER NOT NULL,
			tier INTEGER NOT NULL CHECK (tier IN (2,3)),
			stored_bytes INTEGER NOT NULL CHECK (stored_bytes > 0),
			stored_sha256 TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			PRIMARY KEY (dimension,region_x,region_z)
		)`,
	} {
		if _, err := s.db.Exec(statement); err != nil {
			return err
		}
	}
	var version int
	if err := s.db.QueryRow(`SELECT version FROM schema_meta LIMIT 1`).Scan(&version); err != nil {
		return err
	}
	if version == 1 {
		columns, err := s.db.Query(`PRAGMA table_info(tier_quota)`)
		if err != nil {
			return err
		}
		found := map[string]bool{}
		for columns.Next() {
			var cid, notnull, primaryKey int
			var name, columnType string
			var defaultValue any
			if err := columns.Scan(&cid, &name, &columnType, &notnull, &defaultValue, &primaryKey); err != nil {
				_ = columns.Close()
				return err
			}
			found[name] = true
		}
		if err := columns.Close(); err != nil {
			return err
		}
		if !found["external_bytes"] {
			if _, err := s.db.Exec(`ALTER TABLE tier_quota ADD COLUMN external_bytes INTEGER NOT NULL DEFAULT 0 CHECK (external_bytes >= 0)`); err != nil {
				return err
			}
		}
		if !found["external_measured_at"] {
			if _, err := s.db.Exec(`ALTER TABLE tier_quota ADD COLUMN external_measured_at INTEGER NOT NULL DEFAULT 0`); err != nil {
				return err
			}
		}
		if _, err := s.db.Exec(`UPDATE schema_meta SET version=2`); err != nil {
			return err
		}
		version = 2
	}
	if version == 2 {
		if _, err := s.db.Exec(`UPDATE schema_meta SET version=3`); err != nil {
			return err
		}
		version = 3
	}
	if version != 3 {
		return fmt.Errorf("unsupported index schema version %d", version)
	}
	return nil
}

func (s *Store) InsertLocal(region Region) error {
	if err := validate(region); err != nil {
		return err
	}
	if region.Tier != India || region.State != Active {
		return errors.New("new local entries must start active on Tier 1")
	}
	if region.TierChanged.IsZero() {
		region.TierChanged = time.Now()
	}
	if region.StoredSHA256 == "" {
		region.StoredSHA256 = region.SHA256
	}
	if !validHash(region.StoredSHA256) {
		return errors.New("invalid stored SHA-256")
	}
	_, err := s.db.Exec(`INSERT INTO regions(dimension,region_x,region_z,filename,tier,state,pinned,remote_ready,pending_ready,raw_bytes,stored_bytes,sha256,stored_sha256,pending_bytes,pending_stored_sha256,last_accessed,last_modified,tier_changed_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		region.Dimension, region.RegionX, region.RegionZ, region.Filename,
		int(region.Tier), string(region.State), boolInt(region.Pinned), boolInt(region.RemoteReady), boolInt(region.PendingReady),
		region.RawBytes, region.StoredBytes, strings.ToLower(region.SHA256), strings.ToLower(region.StoredSHA256), region.PendingBytes, region.PendingStoredSHA256,
		unix(region.LastAccessed), unix(region.LastModified), unix(region.TierChanged))
	return err
}

func (s *Store) Get(key Key) (Region, error) {
	if err := validateKey(key); err != nil {
		return Region{}, err
	}
	region, err := scanRegion(s.db.QueryRow(`SELECT dimension,region_x,region_z,filename,tier,state,pinned,remote_ready,pending_ready,raw_bytes,stored_bytes,sha256,stored_sha256,pending_bytes,pending_stored_sha256,last_accessed,last_modified,tier_changed_at FROM regions WHERE dimension=? AND region_x=? AND region_z=?`, key.Dimension, key.RegionX, key.RegionZ))
	if errors.Is(err, sql.ErrNoRows) {
		return Region{}, ErrNotFound
	}
	return region, err
}

func validateManifest(key Key, files []BundleFile) (int64, time.Time, string, error) {
	if err := validateKey(key); err != nil {
		return 0, time.Time{}, "", err
	}
	if len(files) == 0 || len(files) > 4096 {
		return 0, time.Time{}, "", errors.New("bundle manifest must contain between 1 and 4096 files")
	}
	seen := make(map[string]struct{}, len(files))
	var total int64
	var newest time.Time
	for _, file := range files {
		if !validBundleFile(key, file) {
			return 0, time.Time{}, "", errors.New("invalid bundle file metadata")
		}
		identity := file.Component + "\x00" + file.Filename
		if _, ok := seen[identity]; ok {
			return 0, time.Time{}, "", errors.New("duplicate bundle file")
		}
		seen[identity] = struct{}{}
		if total > int64(^uint64(0)>>1)-file.RawBytes {
			return 0, time.Time{}, "", errors.New("bundle size overflows int64")
		}
		total += file.RawBytes
		if file.ModTime.After(newest) {
			newest = file.ModTime
		}
	}
	mainName := fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ)
	if _, ok := seen["region\x00"+mainName]; !ok {
		return 0, time.Time{}, "", errors.New("bundle manifest is missing its terrain region file")
	}
	return total, newest, BundleManifestHash(files), nil

}

// InsertLocalBundle atomically creates an active region and its complete manifest.
// Unknown access history starts at observation time, never at the file's mtime.
// Existing rows are never changed.
func (s *Store) InsertLocalBundle(key Key, files []BundleFile, observed time.Time) error {
	total, newest, hash, err := validateManifest(key, files)
	if err != nil {
		return err
	}
	if observed.IsZero() || newest.IsZero() {
		return errors.New("observation time and file modification times are required")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.Exec(`INSERT INTO regions(dimension,region_x,region_z,filename,tier,state,pinned,remote_ready,pending_ready,raw_bytes,stored_bytes,sha256,stored_sha256,pending_bytes,pending_stored_sha256,last_accessed,last_modified,tier_changed_at)
		VALUES(?,?,?,?,1,'ACTIVE',0,0,0,?,?,?,?,0,'',?,?,?) ON CONFLICT(dimension,region_x,region_z) DO NOTHING`,
		key.Dimension, key.RegionX, key.RegionZ, fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ),
		total, total, hash, hash, unix(observed), unix(newest), unix(observed))
	if err := requireOne(result, err); err != nil {
		return err
	}
	for _, file := range files {
		if _, err := tx.Exec(`INSERT INTO bundle_files(dimension,region_x,region_z,component,filename,raw_bytes,sha256,mode,modified_at) VALUES(?,?,?,?,?,?,?,?,?)`,
			key.Dimension, key.RegionX, key.RegionZ, file.Component, file.Filename, file.RawBytes, strings.ToLower(file.SHA256), file.Mode&0777, unix(file.ModTime)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) ReplaceManifest(key Key, files []BundleFile) error {
	total, newest, bundleHash, err := validateManifest(key, files)
	if err != nil {
		return err
	}

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var tier int
	var state string
	var remoteReady, pendingReady int
	if err := tx.QueryRow(`SELECT tier,state,remote_ready,pending_ready FROM regions WHERE dimension=? AND region_x=? AND region_z=?`, key.Dimension, key.RegionX, key.RegionZ).
		Scan(&tier, &state, &remoteReady, &pendingReady); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if tier != int(India) || state != string(Active) || remoteReady != 0 || pendingReady != 0 {
		return ErrConflict
	}
	var retiring int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM remote_retirements WHERE dimension=? AND region_x=? AND region_z=?`,
		key.Dimension, key.RegionX, key.RegionZ).Scan(&retiring); err != nil {
		return err
	}
	if retiring != 0 {
		return ErrConflict
	}
	if _, err := tx.Exec(`DELETE FROM bundle_files WHERE dimension=? AND region_x=? AND region_z=?`, key.Dimension, key.RegionX, key.RegionZ); err != nil {
		return err
	}
	for _, file := range files {
		if _, err := tx.Exec(`INSERT INTO bundle_files(dimension,region_x,region_z,component,filename,raw_bytes,sha256,mode,modified_at) VALUES(?,?,?,?,?,?,?,?,?)`,
			key.Dimension, key.RegionX, key.RegionZ, file.Component, file.Filename, file.RawBytes, strings.ToLower(file.SHA256), file.Mode&0777, unix(file.ModTime)); err != nil {
			return err
		}
	}
	result, err := tx.Exec(`UPDATE regions SET raw_bytes=?,stored_bytes=?,sha256=?,stored_sha256=?,last_modified=? WHERE dimension=? AND region_x=? AND region_z=? AND tier=1 AND state='ACTIVE' AND remote_ready=0 AND pending_ready=0`,
		total, total, bundleHash, bundleHash, unix(newest), key.Dimension, key.RegionX, key.RegionZ)
	if err := requireOne(result, err); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Manifest(key Key) ([]BundleFile, error) {
	if err := validateKey(key); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(`SELECT component,filename,raw_bytes,sha256,mode,modified_at FROM bundle_files WHERE dimension=? AND region_x=? AND region_z=? ORDER BY component,filename`, key.Dimension, key.RegionX, key.RegionZ)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var files []BundleFile
	for rows.Next() {
		var file BundleFile
		var modified int64
		if err := rows.Scan(&file.Component, &file.Filename, &file.RawBytes, &file.SHA256, &file.Mode, &modified); err != nil {
			return nil, err
		}
		file.ModTime = fromUnix(modified)
		files = append(files, file)
	}
	return files, rows.Err()
}

func (s *Store) FindBundleFile(key Key, component, filename string) (Region, BundleFile, bool, error) {
	region, err := s.Get(key)
	if errors.Is(err, ErrNotFound) {
		return Region{}, BundleFile{}, false, nil
	}
	if err != nil {
		return Region{}, BundleFile{}, false, err
	}
	var file BundleFile
	var modified int64
	err = s.db.QueryRow(`SELECT component,filename,raw_bytes,sha256,mode,modified_at FROM bundle_files WHERE dimension=? AND region_x=? AND region_z=? AND component=? AND filename=?`,
		key.Dimension, key.RegionX, key.RegionZ, component, filename).Scan(&file.Component, &file.Filename, &file.RawBytes, &file.SHA256, &file.Mode, &modified)
	if errors.Is(err, sql.ErrNoRows) {
		return region, BundleFile{}, false, nil
	}
	if err != nil {
		return Region{}, BundleFile{}, false, err
	}
	file.ModTime = fromUnix(modified)
	return region, file, true, nil
}

// RemoteRegions includes markers even when their member manifest is missing.
func (s *Store) RemoteRegions(dimension string) ([]Region, error) {
	if err := validateKey(Key{Dimension: dimension}); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(`SELECT dimension,region_x,region_z,filename,tier,state,pinned,remote_ready,pending_ready,raw_bytes,stored_bytes,sha256,stored_sha256,pending_bytes,pending_stored_sha256,last_accessed,last_modified,tier_changed_at
		FROM regions WHERE dimension=? AND (tier<>1 OR remote_ready<>0 OR pending_ready<>0) ORDER BY region_x,region_z`, dimension)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var regions []Region
	for rows.Next() {
		var region Region
		var tier, pinned, remoteReady, pendingReady int
		var state string
		var accessed, modified, changed int64
		if err := rows.Scan(&region.Dimension, &region.RegionX, &region.RegionZ, &region.Filename,
			&tier, &state, &pinned, &remoteReady, &pendingReady, &region.RawBytes, &region.StoredBytes,
			&region.SHA256, &region.StoredSHA256, &region.PendingBytes, &region.PendingStoredSHA256,
			&accessed, &modified, &changed); err != nil {
			return nil, err
		}
		region.Tier, region.State = Tier(tier), State(state)
		region.Pinned, region.RemoteReady, region.PendingReady = pinned != 0, remoteReady != 0, pendingReady != 0
		region.LastAccessed, region.LastModified, region.TierChanged = fromUnix(accessed), fromUnix(modified), fromUnix(changed)
		regions = append(regions, region)
	}
	return regions, rows.Err()
}

func (s *Store) RemoteFiles(dimension, component string) ([]RemoteFile, error) {
	if err := validateKey(Key{Dimension: dimension}); err != nil {
		return nil, err
	}
	if component != "region" && component != "entities" && component != "poi" {
		return nil, errors.New("invalid bundle component")
	}
	rows, err := s.db.Query(`SELECT r.dimension,r.region_x,r.region_z,r.filename,r.tier,r.state,r.pinned,r.remote_ready,r.pending_ready,r.raw_bytes,r.stored_bytes,r.sha256,r.stored_sha256,r.pending_bytes,r.pending_stored_sha256,r.last_accessed,r.last_modified,r.tier_changed_at,
		f.component,f.filename,f.raw_bytes,f.sha256,f.mode,f.modified_at
		FROM regions r JOIN bundle_files f ON f.dimension=r.dimension AND f.region_x=r.region_x AND f.region_z=r.region_z
		WHERE r.dimension=? AND f.component=? AND (r.remote_ready=1 OR r.pending_ready=1) ORDER BY f.filename`, dimension, component)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []RemoteFile
	for rows.Next() {
		var remote RemoteFile
		var tier, pinned, remoteReady, pendingReady int
		var state string
		var accessed, modified, changed, fileModified int64
		if err := rows.Scan(&remote.Region.Dimension, &remote.Region.RegionX, &remote.Region.RegionZ, &remote.Region.Filename,
			&tier, &state, &pinned, &remoteReady, &pendingReady, &remote.Region.RawBytes, &remote.Region.StoredBytes,
			&remote.Region.SHA256, &remote.Region.StoredSHA256, &remote.Region.PendingBytes, &remote.Region.PendingStoredSHA256,
			&accessed, &modified, &changed, &remote.File.Component, &remote.File.Filename, &remote.File.RawBytes,
			&remote.File.SHA256, &remote.File.Mode, &fileModified); err != nil {
			return nil, err
		}
		remote.Region.Tier, remote.Region.State = Tier(tier), State(state)
		remote.Region.Pinned, remote.Region.RemoteReady, remote.Region.PendingReady = pinned != 0, remoteReady != 0, pendingReady != 0
		remote.Region.LastAccessed, remote.Region.LastModified, remote.Region.TierChanged = fromUnix(accessed), fromUnix(modified), fromUnix(changed)
		remote.File.ModTime = fromUnix(fileModified)
		result = append(result, remote)
	}
	return result, rows.Err()
}

func (s *Store) SetLastAccessed(key Key, at time.Time) error {
	if err := validateKey(key); err != nil {
		return err
	}
	result, err := s.db.Exec(`UPDATE regions SET last_accessed=MAX(last_accessed,?) WHERE dimension=? AND region_x=? AND region_z=? AND tier=1 AND state IN ('ACTIVE','MIGRATING_T2') AND pending_ready=0`, unix(at), key.Dimension, key.RegionX, key.RegionZ)
	return requireOne(result, err)
}

// MarkLocalObserved resets idle evidence after an offline inventory. A world
// may have been used without the tier mounts before this startup.
func (s *Store) MarkLocalObserved(dimension string, at time.Time) error {
	if err := validateKey(Key{Dimension: dimension}); err != nil || at.IsZero() {
		return errors.New("valid dimension and observation time are required")
	}
	_, err := s.db.Exec(`UPDATE regions SET last_accessed=MAX(last_accessed,?)
		WHERE dimension=? AND tier=1 AND state='ACTIVE' AND remote_ready=0 AND pending_ready=0`,
		unix(at), dimension)
	return err
}

func (s *Store) SetPinned(key Key, pinned bool) error {
	if err := validateKey(key); err != nil {
		return err
	}
	var result sql.Result
	var err error
	if pinned {
		result, err = s.db.Exec(`UPDATE regions SET pinned=1 WHERE dimension=? AND region_x=? AND region_z=? AND tier=1 AND state='ACTIVE' AND remote_ready=0`, key.Dimension, key.RegionX, key.RegionZ)
	} else {
		result, err = s.db.Exec(`UPDATE regions SET pinned=0 WHERE dimension=? AND region_x=? AND region_z=? AND state IN ('ACTIVE','WARM','COLD')`, key.Dimension, key.RegionX, key.RegionZ)
	}
	return requireOne(result, err)
}

func (s *Store) EvictionCandidates(cutoff time.Time, limit int) ([]Region, error) {
	return s.BoundedEvictionCandidates(cutoff, limit, 1<<63-1)
}

// BoundedEvictionCandidates excludes pending and retiring copies and limits
// candidates by their indexed bundle size. The mover must still recheck them.
func (s *Store) BoundedEvictionCandidates(cutoff time.Time, limit int, maxBytes int64) ([]Region, error) {
	if limit < 1 || maxBytes < 8192 {
		return nil, errors.New("positive candidate limit and at least 8192 bytes are required")
	}
	rows, err := s.db.Query(`SELECT dimension,region_x,region_z,filename,tier,state,pinned,remote_ready,pending_ready,raw_bytes,stored_bytes,sha256,stored_sha256,pending_bytes,pending_stored_sha256,last_accessed,last_modified,tier_changed_at
		FROM regions WHERE tier=1 AND state='ACTIVE' AND pinned=0 AND remote_ready=0 AND pending_ready=0
		AND last_accessed>0 AND last_accessed<=? AND raw_bytes BETWEEN 8192 AND ?
		AND length(sha256)=64 AND sha256 NOT GLOB '*[^0-9a-fA-F]*'
		AND NOT EXISTS (SELECT 1 FROM remote_retirements x WHERE x.dimension=regions.dimension
			AND x.region_x=regions.region_x AND x.region_z=regions.region_z)
		ORDER BY last_accessed ASC, raw_bytes DESC, dimension, region_x, region_z LIMIT ?`, unix(cutoff), maxBytes, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Region
	for rows.Next() {
		region, err := scanRegion(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, region)
	}
	return result, rows.Err()
}

// LocalRegions lists active local markers for offline inventory reconciliation.
func (s *Store) LocalRegions(dimension string) ([]Region, error) {
	if err := validateKey(Key{Dimension: dimension}); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(`SELECT dimension,region_x,region_z,filename,tier,state,pinned,remote_ready,pending_ready,raw_bytes,stored_bytes,sha256,stored_sha256,pending_bytes,pending_stored_sha256,last_accessed,last_modified,tier_changed_at
		FROM regions WHERE dimension=? AND tier=1 AND state='ACTIVE' ORDER BY region_x,region_z`, dimension)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var regions []Region
	for rows.Next() {
		region, err := scanRegion(rows)
		if err != nil {
			return nil, err
		}
		regions = append(regions, region)
	}
	return regions, rows.Err()
}

// InFlightMoves returns every row that must be reconciled before the world
// filesystem can be mounted. Stable ACTIVE/WARM/COLD rows are omitted.
func (s *Store) InFlightMoves() ([]Region, error) {
	rows, err := s.db.Query(`SELECT dimension,region_x,region_z,filename,tier,state,pinned,remote_ready,pending_ready,raw_bytes,stored_bytes,sha256,stored_sha256,pending_bytes,pending_stored_sha256,last_accessed,last_modified,tier_changed_at
		FROM regions WHERE state IN ('MIGRATING_T2','MIGRATING_T3','RECALLING_T1') OR pending_ready=1 OR pending_bytes>0 OR pending_stored_sha256<>''
		ORDER BY dimension,region_x,region_z`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var regions []Region
	for rows.Next() {
		region, err := scanRegion(rows)
		if err != nil {
			return nil, err
		}
		regions = append(regions, region)
	}
	return regions, rows.Err()
}

func (s *Store) BeginMove(key Key, destination Tier, at time.Time) error {
	if err := validateKey(key); err != nil {
		return err
	}
	var from Tier
	var state, next string
	switch destination {
	case USA:
		if _, err := s.GetQuota(USA); err != nil {
			return err
		}
		from, state, next = India, string(Active), string(MigratingT2)
	case Drive:
		if !s.tier3Enabled {
			return ErrTier3Disabled
		}
		if _, err := s.GetQuota(Drive); err != nil {
			return err
		}
		from, state, next = USA, string(Warm), string(MigratingT3)
	default:
		return errors.New("invalid move destination")
	}
	var sourceReady int
	if destination == Drive {
		sourceReady = 1
	}
	result, err := s.db.Exec(`UPDATE regions SET state=?,tier_changed_at=? WHERE dimension=? AND region_x=? AND region_z=? AND tier=? AND state=? AND pinned=0 AND remote_ready=? AND pending_ready=0 AND pending_bytes=0 AND raw_bytes>=8192 AND length(sha256)=64 AND sha256 NOT GLOB '*[^0-9a-fA-F]*'
		AND NOT EXISTS (SELECT 1 FROM remote_retirements x WHERE x.dimension=regions.dimension AND x.region_x=regions.region_x AND x.region_z=regions.region_z)`,
		next, unix(at), key.Dimension, key.RegionX, key.RegionZ, int(from), state, sourceReady)
	return requireOne(result, err)
}

// ReadyMove records a copied destination only after both destination hashes
// have been checked. The source remains authoritative until CommitMove.
func (s *Store) ReadyMove(key Key, destination Tier, storedBytes int64, sha256, storedSHA256, reservationID string) error {
	return s.readyMove(key, destination, storedBytes, sha256, storedSHA256, reservationID, nil)
}

// ReadyMoveIdle publishes the destination marker only if the region's access
// timestamp still matches the value checked under the held eviction gate.
func (s *Store) ReadyMoveIdle(key Key, destination Tier, storedBytes int64, sha256, storedSHA256, reservationID string, lastAccessed, idleCutoff time.Time) error {
	if lastAccessed.IsZero() || idleCutoff.IsZero() || lastAccessed.After(idleCutoff) {
		return errors.New("verified idle access timestamp and cutoff are required")
	}
	return s.readyMove(key, destination, storedBytes, sha256, storedSHA256, reservationID, &idleCondition{lastAccessed: lastAccessed, cutoff: idleCutoff})
}

type idleCondition struct {
	lastAccessed time.Time
	cutoff       time.Time
}

func (s *Store) readyMove(key Key, destination Tier, storedBytes int64, sha256, storedSHA256, reservationID string, idle *idleCondition) error {
	if err := validateKey(key); err != nil {
		return err
	}
	if storedBytes <= 0 || !validHash(sha256) || !validHash(storedSHA256) || reservationID == "" {
		return errors.New("stored size, both SHA-256 hashes, and a quota reservation are required")
	}
	var tier int
	var state string
	switch destination {
	case USA:
		tier, state = int(India), string(MigratingT2)
	case Drive:
		if !s.tier3Enabled {
			return ErrTier3Disabled
		}
		tier, state = int(USA), string(MigratingT3)
	default:
		return errors.New("invalid move destination")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.checkTier2Limits(tx, destination); err != nil {
		return err
	}
	var reservedTier int
	var reservedBytes int64
	if err := tx.QueryRow(`SELECT tier,bytes FROM quota_reservations WHERE reservation_id=?`, reservationID).Scan(&reservedTier, &reservedBytes); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if reservedTier != int(destination) || storedBytes > reservedBytes {
		return ErrHardLimit
	}
	statement := `UPDATE regions SET pending_ready=1,pending_bytes=?,pending_stored_sha256=? WHERE dimension=? AND region_x=? AND region_z=? AND tier=? AND state=? AND pinned=0 AND pending_ready=0 AND pending_bytes=0 AND lower(sha256)=lower(?)`
	args := []any{storedBytes, strings.ToLower(storedSHA256), key.Dimension, key.RegionX, key.RegionZ, tier, state, sha256}
	if idle != nil {
		statement += ` AND last_accessed=? AND last_accessed<=?`
		args = append(args, unix(idle.lastAccessed), unix(idle.cutoff))
	}
	result, err := tx.Exec(statement, args...)
	if err := requireOne(result, err); err != nil {
		return err
	}
	result, err = tx.Exec(`UPDATE tier_quota SET used_bytes=used_bytes+?,reserved_bytes=reserved_bytes-? WHERE tier=? AND reserved_bytes>=? AND used_bytes+external_bytes+(reserved_bytes-?)+?<=hard_limit`, storedBytes, reservedBytes, int(destination), reservedBytes, reservedBytes, storedBytes)
	if err := requireOne(result, err); err != nil {
		if errors.Is(err, ErrConflict) {
			return ErrHardLimit
		}
		return err
	}
	result, err = tx.Exec(`DELETE FROM quota_reservations WHERE reservation_id=?`, reservationID)
	if err := requireOne(result, err); err != nil {
		return err
	}
	return tx.Commit()
}

// CommitMove is called only after the verified destination marker is durable,
// Paper handles are clear, and the source path has been unlinked.
func (s *Store) CommitMove(key Key, destination Tier, at time.Time) error {
	if err := validateKey(key); err != nil {
		return err
	}
	var from int
	var migrating, stable string
	switch destination {
	case USA:
		from, migrating, stable = int(India), string(MigratingT2), string(Warm)
	case Drive:
		from, migrating, stable = int(USA), string(MigratingT3), string(Cold)
	default:
		return errors.New("invalid move destination")
	}
	result, err := s.db.Exec(`UPDATE regions SET tier=?,state=?,remote_ready=1,pending_ready=0,stored_bytes=pending_bytes,stored_sha256=pending_stored_sha256,pending_bytes=0,pending_stored_sha256='',tier_changed_at=? WHERE dimension=? AND region_x=? AND region_z=? AND tier=? AND state=? AND pinned=0 AND pending_ready=1 AND pending_bytes>0 AND length(pending_stored_sha256)=64`,
		int(destination), stable, unix(at), key.Dimension, key.RegionX, key.RegionZ, from, migrating)
	return requireOne(result, err)
}

func (s *Store) AbortMove(key Key, destination Tier, at time.Time) error {
	return s.abortMove(key, destination, at, false)
}

// AbortReadyMove rolls back ReadyMove after the caller has removed the verified
// destination object. If that object cannot be removed, leave the ready marker
// in place so reads can still recall the authoritative copy.
func (s *Store) AbortReadyMove(key Key, destination Tier, at time.Time) error {
	return s.abortMove(key, destination, at, true)
}

func (s *Store) abortMove(key Key, destination Tier, at time.Time, ready bool) error {
	if err := validateKey(key); err != nil {
		return err
	}
	var tier int
	var migrating, stable string
	switch destination {
	case USA:
		tier, migrating, stable = int(India), string(MigratingT2), string(Active)
	case Drive:
		tier, migrating, stable = int(USA), string(MigratingT3), string(Warm)
	default:
		return errors.New("invalid move destination")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var pendingReady int
	var pendingBytes int64
	if err := tx.QueryRow(`SELECT pending_ready,pending_bytes FROM regions WHERE dimension=? AND region_x=? AND region_z=? AND tier=? AND state=?`,
		key.Dimension, key.RegionX, key.RegionZ, tier, migrating).Scan(&pendingReady, &pendingBytes); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrConflict
		}
		return err
	}
	if (pendingReady != 0) != ready {
		return ErrConflict
	}
	if pendingReady != 0 {
		if pendingBytes <= 0 {
			return ErrConflict
		}
		result, err := tx.Exec(`UPDATE tier_quota SET used_bytes=used_bytes-? WHERE tier=? AND used_bytes>=?`, pendingBytes, int(destination), pendingBytes)
		if err := requireOne(result, err); err != nil {
			return err
		}
	}
	result, err := tx.Exec(`UPDATE regions SET state=?,pending_ready=0,pending_bytes=0,pending_stored_sha256='',tier_changed_at=? WHERE dimension=? AND region_x=? AND region_z=? AND tier=? AND state=?`,
		stable, unix(at), key.Dimension, key.RegionX, key.RegionZ, tier, migrating)
	if err := requireOne(result, err); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) BeginRecall(key Key, at time.Time) error {
	if err := validateKey(key); err != nil {
		return err
	}
	result, err := s.db.Exec(`UPDATE regions SET state='RECALLING_T1',tier_changed_at=? WHERE dimension=? AND region_x=? AND region_z=? AND remote_ready=1 AND pending_ready=0 AND ((tier=2 AND state='WARM') OR (tier=3 AND state='COLD'))`, unix(at), key.Dimension, key.RegionX, key.RegionZ)
	return requireOne(result, err)
}

func (s *Store) CommitRecall(key Key, rawBytes int64, sha256 string, at time.Time) error {
	if err := validateKey(key); err != nil {
		return err
	}
	if rawBytes < 8192 || !validHash(sha256) {
		return errors.New("raw size and SHA-256 are required")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// The old copy remains on disk after recall. Keep its identity and charge
	// until a separate cleanup confirms removal.
	result, err := tx.Exec(`INSERT INTO remote_retirements(dimension,region_x,region_z,tier,stored_bytes,stored_sha256,created_at)
		SELECT dimension,region_x,region_z,tier,stored_bytes,stored_sha256,? FROM regions
		WHERE dimension=? AND region_x=? AND region_z=? AND state='RECALLING_T1'
		AND tier IN (2,3) AND remote_ready=1 AND pending_ready=0 AND lower(sha256)=lower(?)
		AND stored_bytes>0 AND length(stored_sha256)=64`, unix(at), key.Dimension, key.RegionX, key.RegionZ, sha256)
	if err := requireOne(result, err); err != nil {
		return err
	}
	result, err = tx.Exec(`UPDATE regions SET tier=1,state='ACTIVE',remote_ready=0,pending_ready=0,raw_bytes=?,stored_bytes=?,sha256=?,stored_sha256=?,pending_bytes=0,pending_stored_sha256='',last_accessed=MAX(last_accessed,?),tier_changed_at=? WHERE dimension=? AND region_x=? AND region_z=? AND state='RECALLING_T1' AND lower(sha256)=lower(?)`,
		rawBytes, rawBytes, strings.ToLower(sha256), strings.ToLower(sha256), unix(at), unix(at), key.Dimension, key.RegionX, key.RegionZ, sha256)
	if err := requireOne(result, err); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Retirements() ([]Retirement, error) {
	rows, err := s.db.Query(`SELECT dimension,region_x,region_z,tier,stored_bytes,stored_sha256,created_at
		FROM remote_retirements ORDER BY created_at,dimension,region_x,region_z`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Retirement
	for rows.Next() {
		var retirement Retirement
		var tier int
		var created int64
		if err := rows.Scan(&retirement.Dimension, &retirement.RegionX, &retirement.RegionZ, &tier,
			&retirement.StoredBytes, &retirement.StoredSHA256, &created); err != nil {
			return nil, err
		}
		retirement.Tier, retirement.CreatedAt = Tier(tier), fromUnix(created)
		result = append(result, retirement)
	}
	return result, rows.Err()
}

// NextRetirementCandidate returns one idle, unpinned local copy with a retained
// Tier 2 object. The caller must verify the actual files under the writer guard.
func (s *Store) NextRetirementCandidate(cutoff time.Time, maxBytes int64, after Key) (Retirement, error) {
	if cutoff.IsZero() || maxBytes < 8192 {
		return Retirement{}, errors.New("retirement cutoff and size limit are required")
	}
	query := `SELECT x.dimension,x.region_x,x.region_z,x.tier,x.stored_bytes,x.stored_sha256,x.created_at
		FROM remote_retirements x JOIN regions r USING (dimension,region_x,region_z)
		WHERE x.tier=2 AND r.tier=1 AND r.state='ACTIVE' AND r.pinned=0
		AND r.remote_ready=0 AND r.pending_ready=0 AND r.last_accessed>0 AND r.last_accessed<=?
		AND x.stored_bytes BETWEEN 8192 AND ? AND lower(r.sha256)=lower(x.stored_sha256)`
	args := []any{unix(cutoff), maxBytes}
	if after != (Key{}) {
		if err := validateKey(after); err != nil {
			return Retirement{}, err
		}
		query += ` AND (x.dimension,x.region_x,x.region_z) > (?,?,?)`
		args = append(args, after.Dimension, after.RegionX, after.RegionZ)
	}
	query += ` ORDER BY x.dimension,x.region_x,x.region_z LIMIT 1`
	var record Retirement
	var tier int
	var created int64
	err := s.db.QueryRow(query, args...).Scan(&record.Dimension, &record.RegionX, &record.RegionZ,
		&tier, &record.StoredBytes, &record.StoredSHA256, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return Retirement{}, ErrNotFound
	}
	if err != nil {
		return Retirement{}, err
	}
	record.Tier, record.CreatedAt = Tier(tier), fromUnix(created)
	return record, nil
}

func (s *Store) GetRetirement(key Key) (Retirement, error) {
	if err := validateKey(key); err != nil {
		return Retirement{}, err
	}
	var record Retirement
	var tier int
	var created int64
	err := s.db.QueryRow(`SELECT tier,stored_bytes,stored_sha256,created_at FROM remote_retirements
		WHERE dimension=? AND region_x=? AND region_z=?`, key.Dimension, key.RegionX, key.RegionZ).
		Scan(&tier, &record.StoredBytes, &record.StoredSHA256, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return Retirement{}, ErrNotFound
	}
	if err != nil {
		return Retirement{}, err
	}
	record.Key, record.Tier, record.CreatedAt = key, Tier(tier), fromUnix(created)
	return record, nil
}

func (s *Store) HasRetirement(key Key) (bool, error) {
	if err := validateKey(key); err != nil {
		return false, err
	}
	var exists bool
	err := s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM remote_retirements WHERE dimension=? AND region_x=? AND region_z=?)`,
		key.Dimension, key.RegionX, key.RegionZ).Scan(&exists)
	return exists, err
}

// CompleteRetirement is called only after the matching remote object has
// been durably removed. Invalidate the quota sample until it is refreshed.
func (s *Store) CompleteRetirement(retirement Retirement) error {
	if err := validateKey(retirement.Key); err != nil {
		return err
	}
	if (retirement.Tier != USA && retirement.Tier != Drive) ||
		retirement.StoredBytes <= 0 || !validHash(retirement.StoredSHA256) {
		return errors.New("invalid remote retirement")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.Exec(`DELETE FROM remote_retirements WHERE dimension=? AND region_x=? AND region_z=?
		AND tier=? AND stored_bytes=? AND stored_sha256=?
		AND EXISTS (SELECT 1 FROM regions r WHERE r.dimension=remote_retirements.dimension
		AND r.region_x=remote_retirements.region_x AND r.region_z=remote_retirements.region_z
		AND r.tier=1 AND r.state='ACTIVE' AND r.remote_ready=0 AND r.pending_ready=0)`,
		retirement.Dimension, retirement.RegionX, retirement.RegionZ, int(retirement.Tier),
		retirement.StoredBytes, strings.ToLower(retirement.StoredSHA256))
	if err := requireOne(result, err); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE tier_quota SET external_measured_at=0 WHERE tier=?`, int(retirement.Tier)); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) AbortRecall(key Key, at time.Time) error {
	if err := validateKey(key); err != nil {
		return err
	}
	result, err := s.db.Exec(`UPDATE regions SET state=CASE tier WHEN 2 THEN 'WARM' WHEN 3 THEN 'COLD' ELSE state END,remote_ready=1,pending_ready=0,tier_changed_at=? WHERE dimension=? AND region_x=? AND region_z=? AND state='RECALLING_T1' AND tier IN (2,3)`,
		unix(at), key.Dimension, key.RegionX, key.RegionZ)
	return requireOne(result, err)
}

func (s *Store) TierUsage(tier Tier) (int64, error) {
	if tier < India || tier > Drive {
		return 0, errors.New("invalid tier")
	}
	var bytes int64
	err := s.db.QueryRow(`SELECT (SELECT COALESCE(SUM(stored_bytes),0) FROM regions WHERE tier=?)
		+ (SELECT COALESCE(SUM(stored_bytes),0) FROM remote_retirements WHERE tier=?)`, int(tier), int(tier)).Scan(&bytes)
	return bytes, err
}

type Quota struct {
	Tier               Tier
	HardLimit          int64
	HighWater          int64
	UsedBytes          int64
	ReservedBytes      int64
	ExternalBytes      int64
	ExternalMeasuredAt time.Time
}

type Reservation struct {
	ID        string
	Tier      Tier
	Bytes     int64
	CreatedAt time.Time
}

func (s *Store) Reservations(tier Tier) ([]Reservation, error) {
	if tier < India || tier > Drive {
		return nil, errors.New("invalid reservation tier")
	}
	rows, err := s.db.Query(`SELECT reservation_id,bytes,created_at FROM quota_reservations WHERE tier=? ORDER BY reservation_id`, int(tier))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var reservations []Reservation
	for rows.Next() {
		r := Reservation{Tier: tier}
		var created int64
		if err := rows.Scan(&r.ID, &r.Bytes, &created); err != nil {
			return nil, err
		}
		r.CreatedAt = fromUnix(created)
		reservations = append(reservations, r)
	}
	return reservations, rows.Err()
}

// MatchRegionKeys scans keys without loading the entire region index into memory.
func (s *Store) MatchRegionKeys(match func(Key) bool) ([]Key, error) {
	if match == nil {
		return nil, errors.New("region matcher is required")
	}
	rows, err := s.db.Query(`SELECT dimension,region_x,region_z FROM regions ORDER BY dimension,region_x,region_z`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []Key
	for rows.Next() {
		var key Key
		if err := rows.Scan(&key.Dimension, &key.RegionX, &key.RegionZ); err != nil {
			return nil, err
		}
		if match(key) {
			keys = append(keys, key)
		}
	}
	return keys, rows.Err()
}

func (s *Store) GetReservation(id string) (Reservation, error) {
	if id == "" {
		return Reservation{}, errors.New("reservation id is required")
	}
	var reservation Reservation
	var tier int
	var createdAt int64
	err := s.db.QueryRow(`SELECT reservation_id,tier,bytes,created_at FROM quota_reservations WHERE reservation_id=?`, id).
		Scan(&reservation.ID, &tier, &reservation.Bytes, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Reservation{}, ErrNotFound
	}
	if err != nil {
		return Reservation{}, err
	}
	reservation.Tier = Tier(tier)
	reservation.CreatedAt = fromUnix(createdAt)
	return reservation, nil
}

func (s *Store) ConfigureQuota(tier Tier, hardLimit, highWater, observedBytes int64) error {
	if tier < India || tier > Drive || hardLimit <= 0 || highWater < 0 || highWater > hardLimit || observedBytes < 0 {
		return errors.New("invalid quota configuration or observed usage")
	}
	if err := validateTier2Limits(tier, hardLimit, highWater, s.tier2Limits); err != nil {
		return err
	}
	if tier == Drive && (hardLimit != Tier3HardLimit || highWater != Tier3HardLimit) {
		return errors.New("Tier 3 quota must use the configured 3 TB hard limit")
	}
	_, err := s.db.Exec(`INSERT INTO tier_quota(tier,hard_limit,high_water,used_bytes,reserved_bytes) VALUES(?,?,?,?,0)
		ON CONFLICT(tier) DO UPDATE SET hard_limit=excluded.hard_limit,high_water=excluded.high_water,used_bytes=excluded.used_bytes`,
		int(tier), hardLimit, highWater, observedBytes)
	return err
}

func (s *Store) GetQuota(tier Tier) (Quota, error) {
	var quota Quota
	quota.Tier = tier
	var measuredAt int64
	err := s.db.QueryRow(`SELECT hard_limit,high_water,used_bytes,reserved_bytes,external_bytes,external_measured_at FROM tier_quota WHERE tier=?`, int(tier)).Scan(
		&quota.HardLimit, &quota.HighWater, &quota.UsedBytes, &quota.ReservedBytes, &quota.ExternalBytes, &measuredAt)
	quota.ExternalMeasuredAt = fromUnix(measuredAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Quota{}, ErrNotFound
	}
	return quota, err
}

func (s *Store) ReconcileUsage(tier Tier, observedBytes int64) (Quota, error) {
	if observedBytes < 0 {
		return Quota{}, errors.New("observed usage cannot be negative")
	}
	result, err := s.db.Exec(`UPDATE tier_quota SET used_bytes=? WHERE tier=?`, observedBytes, int(tier))
	if err := requireOne(result, err); err != nil {
		return Quota{}, err
	}
	quota, err := s.GetQuota(tier)
	if err != nil {
		return Quota{}, err
	}
	if exceeds(quota.HardLimit, quota.UsedBytes, quota.ReservedBytes, quota.ExternalBytes) {
		return quota, ErrHardLimit
	}
	return quota, nil
}

// ReconcileExternalUsage records storage owned by another writer in the same
// quota domain, such as archive and Git staging files.
func (s *Store) ReconcileExternalUsage(tier Tier, externalBytes int64, at time.Time) error {
	if tier < India || tier > Drive || externalBytes < 0 || at.IsZero() {
		return errors.New("invalid external usage measurement")
	}
	result, err := s.db.Exec(`UPDATE tier_quota SET external_bytes=?,external_measured_at=? WHERE tier=?`, externalBytes, unix(at), int(tier))
	if err := requireOne(result, err); err != nil {
		return err
	}
	quota, err := s.GetQuota(tier)
	if err != nil {
		return err
	}
	if exceeds(quota.HardLimit, quota.UsedBytes, quota.ReservedBytes, quota.ExternalBytes) {
		return ErrHardLimit
	}
	return nil
}

// ReconcileTierUsage records the tier's own files and other usage sharing the
// provider quota in one transaction. Drive measurements can use the remote
// region prefix for usedBytes and the rest of the account for externalBytes.
func (s *Store) ReconcileTierUsage(tier Tier, usedBytes, externalBytes int64, at time.Time) error {
	if tier < India || tier > Drive || usedBytes < 0 || externalBytes < 0 || at.IsZero() {
		return errors.New("invalid tier usage measurement")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.Exec(`UPDATE tier_quota SET used_bytes=?,external_bytes=?,external_measured_at=? WHERE tier=?`, usedBytes, externalBytes, unix(at), int(tier))
	if err := requireOne(result, err); err != nil {
		return err
	}
	var hardLimit, reserved int64
	if err := tx.QueryRow(`SELECT hard_limit,reserved_bytes FROM tier_quota WHERE tier=?`, int(tier)).Scan(&hardLimit, &reserved); err != nil {
		return err
	}
	if usedBytes > hardLimit || externalBytes > hardLimit-usedBytes || reserved > hardLimit-usedBytes-externalBytes {
		if err := tx.Commit(); err != nil {
			return err
		}
		return ErrHardLimit
	}
	return tx.Commit()
}

// SettleExternalReservation replaces a remote tier's usage snapshot and
// releases one completed transfer reservation atomically.
func (s *Store) SettleExternalReservation(id string, usedBytes, externalBytes int64, at time.Time) error {
	if id == "" || usedBytes < 0 || externalBytes < 0 || at.IsZero() {
		return errors.New("invalid external reservation settlement")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var tier int
	var reservedBytes int64
	if err := tx.QueryRow(`SELECT tier,bytes FROM quota_reservations WHERE reservation_id=?`, id).Scan(&tier, &reservedBytes); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if tier != int(Drive) {
		return errors.New("external reservation settlement is only valid for Tier 3")
	}
	var hardLimit, totalReserved int64
	if err := tx.QueryRow(`SELECT hard_limit,reserved_bytes FROM tier_quota WHERE tier=?`, tier).Scan(&hardLimit, &totalReserved); err != nil {
		return err
	}
	if totalReserved < reservedBytes {
		return ErrConflict
	}
	otherReserved := totalReserved - reservedBytes
	if usedBytes > hardLimit || externalBytes > hardLimit-usedBytes || otherReserved > hardLimit-usedBytes-externalBytes {
		return ErrHardLimit
	}
	result, err := tx.Exec(`UPDATE tier_quota SET used_bytes=?,external_bytes=?,external_measured_at=?,reserved_bytes=reserved_bytes-? WHERE tier=? AND reserved_bytes>=?`,
		usedBytes, externalBytes, unix(at), reservedBytes, tier, reservedBytes)
	if err := requireOne(result, err); err != nil {
		return err
	}
	result, err = tx.Exec(`DELETE FROM quota_reservations WHERE reservation_id=?`, id)
	if err := requireOne(result, err); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) TryReserve(tier Tier, id string, bytes int64, critical bool, at time.Time) error {
	if tier < India || tier > Drive || id == "" || bytes <= 0 {
		return errors.New("invalid quota reservation")
	}
	if tier == Drive && !s.tier3Enabled {
		return ErrTier3Disabled
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.checkTier2Limits(tx, tier); err != nil {
		return err
	}
	if tier == USA || tier == Drive {
		var measuredAt int64
		if err := tx.QueryRow(`SELECT external_measured_at FROM tier_quota WHERE tier=?`, int(tier)).Scan(&measuredAt); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		observed := fromUnix(measuredAt)
		if measuredAt == 0 || observed.After(at) || at.Sub(observed) > ExternalUsageFreshness {
			return ErrExternalUsageStale
		}
	}
	result, err := tx.Exec(`UPDATE tier_quota SET reserved_bytes=reserved_bytes+? WHERE tier=? AND used_bytes+reserved_bytes+external_bytes+?<=hard_limit AND (?=1 OR used_bytes+reserved_bytes+external_bytes+?<=high_water)`,
		bytes, int(tier), bytes, boolInt(critical), bytes)
	if err != nil {
		return err
	}
	if count, err := result.RowsAffected(); err != nil {
		return err
	} else if count != 1 {
		var hard, high, used, reserved, external int64
		if err := tx.QueryRow(`SELECT hard_limit,high_water,used_bytes,reserved_bytes,external_bytes FROM tier_quota WHERE tier=?`, int(tier)).Scan(&hard, &high, &used, &reserved, &external); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if exceeds(hard, used, reserved, external, bytes) {
			return ErrHardLimit
		}
		if !critical && exceeds(high, used, reserved, external, bytes) {
			return ErrHighWater
		}
		return ErrHardLimit
	}
	if _, err := tx.Exec(`INSERT INTO quota_reservations(reservation_id,tier,bytes,critical,created_at) VALUES(?,?,?,?,?)`, id, int(tier), bytes, boolInt(critical), unix(at)); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) CommitReservation(id string, actualBytes int64) error {
	if id == "" || actualBytes <= 0 {
		return errors.New("invalid reservation commit")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var tier int
	var reserved int64
	if err := tx.QueryRow(`SELECT tier,bytes FROM quota_reservations WHERE reservation_id=?`, id).Scan(&tier, &reserved); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if actualBytes > reserved {
		return ErrHardLimit
	}
	if err := s.checkTier2Limits(tx, Tier(tier)); err != nil {
		return err
	}
	result, err := tx.Exec(`UPDATE tier_quota SET used_bytes=used_bytes+?,reserved_bytes=reserved_bytes-? WHERE tier=? AND reserved_bytes>=? AND used_bytes+external_bytes+(reserved_bytes-?)+?<=hard_limit`, actualBytes, reserved, tier, reserved, reserved, actualBytes)
	if err != nil {
		return err
	}
	if count, err := result.RowsAffected(); err != nil {
		return err
	} else if count != 1 {
		return ErrHardLimit
	}
	if _, err := tx.Exec(`DELETE FROM quota_reservations WHERE reservation_id=?`, id); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ReleaseUsage(tier Tier, bytes int64) error {
	if tier < India || tier > Drive || bytes <= 0 {
		return errors.New("invalid quota usage release")
	}
	result, err := s.db.Exec(`UPDATE tier_quota SET used_bytes=used_bytes-? WHERE tier=? AND used_bytes>=?`, bytes, int(tier), bytes)
	return requireOne(result, err)
}

func (s *Store) ReleaseReservation(id string) error {
	if id == "" {
		return errors.New("reservation id is required")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var tier int
	var bytes int64
	if err := tx.QueryRow(`SELECT tier,bytes FROM quota_reservations WHERE reservation_id=?`, id).Scan(&tier, &bytes); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if _, err := tx.Exec(`UPDATE tier_quota SET reserved_bytes=reserved_bytes-? WHERE tier=? AND reserved_bytes>=?`, bytes, tier, bytes); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM quota_reservations WHERE reservation_id=?`, id); err != nil {
		return err
	}
	return tx.Commit()
}

func validate(region Region) error {
	if err := validateKey(region.Key); err != nil {
		return err
	}
	if !validFilename(region.Filename, region.RegionX, region.RegionZ) {
		return errors.New("filename does not match region coordinates")
	}
	if region.Tier < India || region.Tier > Drive || region.RawBytes < 0 || region.StoredBytes < 0 || region.PendingBytes < 0 {
		return errors.New("invalid tier or byte count")
	}
	if region.RemoteReady || region.PendingReady || region.PendingBytes != 0 || region.PendingStoredSHA256 != "" {
		return errors.New("new local entries cannot have pending remote state")
	}
	if region.SHA256 != "" && !validHash(region.SHA256) {
		return errors.New("invalid SHA-256")
	}
	return nil
}

func validateKey(key Key) error {
	if key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end" {
		return errors.New("invalid dimension")
	}
	return nil
}

func validBundleFile(key Key, file BundleFile) bool {
	if (file.Component != "region" && file.Component != "entities" && file.Component != "poi") ||
		file.RawBytes <= 0 || !validHash(file.SHA256) || file.Mode&^0777 != 0 || file.Filename == "" ||
		filepath.Base(file.Filename) != file.Filename || strings.ContainsAny(file.Filename, "/\\\x00") {
		return false
	}
	if strings.HasSuffix(file.Filename, ".mca") {
		return validFilename(file.Filename, key.RegionX, key.RegionZ) &&
			file.Filename == fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ) && file.RawBytes >= 8192
	}
	if !strings.HasPrefix(file.Filename, "c.") || !strings.HasSuffix(file.Filename, ".mcc") {
		return false
	}
	parts := strings.Split(file.Filename[:len(file.Filename)-4], ".")
	if len(parts) != 3 || parts[0] != "c" {
		return false
	}
	chunkX, errX := strconv.ParseInt(parts[1], 10, 64)
	chunkZ, errZ := strconv.ParseInt(parts[2], 10, 64)
	return errX == nil && errZ == nil && file.Filename == fmt.Sprintf("c.%d.%d.mcc", chunkX, chunkZ) &&
		floorDiv(chunkX, 32) == key.RegionX && floorDiv(chunkZ, 32) == key.RegionZ
}

func floorDiv(value, divisor int64) int64 {
	quotient := value / divisor
	if value%divisor < 0 {
		quotient--
	}
	return quotient
}

func BundleManifestHash(files []BundleFile) string {
	ordered := append([]BundleFile(nil), files...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Component == ordered[j].Component {
			return ordered[i].Filename < ordered[j].Filename
		}
		return ordered[i].Component < ordered[j].Component
	})
	hash := sha256.New()
	for _, file := range ordered {
		_, _ = fmt.Fprintf(hash, "%s\x00%s\x00%d\x00%s\x00%o\x00%d\n", file.Component, file.Filename, file.RawBytes, strings.ToLower(file.SHA256), file.Mode&0777, unix(file.ModTime))
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func validFilename(name string, x, z int64) bool {
	if filepath.Base(name) != name || !strings.HasPrefix(name, "r.") || !strings.HasSuffix(name, ".mca") {
		return false
	}
	parts := strings.Split(name[:len(name)-4], ".")
	if len(parts) != 3 || parts[0] != "r" {
		return false
	}
	fileX, errX := strconv.ParseInt(parts[1], 10, 64)
	fileZ, errZ := strconv.ParseInt(parts[2], 10, 64)
	return errX == nil && errZ == nil && fileX == x && fileZ == z && name == fmt.Sprintf("r.%d.%d.mca", x, z)
}

func validHash(hash string) bool {
	if len(hash) != 64 {
		return false
	}
	for _, char := range hash {
		if !('0' <= char && char <= '9') && !('a' <= char && char <= 'f') && !('A' <= char && char <= 'F') {
			return false
		}
	}
	return true
}

func exceeds(limit int64, values ...int64) bool {
	var total int64
	for _, value := range values {
		if value < 0 || total > limit-value {
			return true
		}
		total += value
	}
	return total > limit
}

type scanner interface{ Scan(...any) error }

func scanRegion(row scanner) (Region, error) {
	var region Region
	var tier int
	var state string
	var pinned int
	var remoteReady int
	var pendingReady int
	var accessed, modified, changed int64
	err := row.Scan(&region.Dimension, &region.RegionX, &region.RegionZ, &region.Filename,
		&tier, &state, &pinned, &remoteReady, &pendingReady, &region.RawBytes, &region.StoredBytes, &region.SHA256, &region.StoredSHA256, &region.PendingBytes, &region.PendingStoredSHA256,
		&accessed, &modified, &changed)
	if err != nil {
		return Region{}, err
	}
	region.Tier, region.State, region.Pinned, region.RemoteReady, region.PendingReady = Tier(tier), State(state), pinned != 0, remoteReady != 0, pendingReady != 0
	region.LastAccessed, region.LastModified, region.TierChanged = fromUnix(accessed), fromUnix(modified), fromUnix(changed)
	return region, nil
}

func requireOne(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrConflict
	}
	return nil
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func unix(value time.Time) int64 { return value.UnixNano() }

func fromUnix(value int64) time.Time { return time.Unix(0, value) }
