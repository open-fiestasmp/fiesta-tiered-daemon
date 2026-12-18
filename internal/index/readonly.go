//go:build linux

package index

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	sysunix "golang.org/x/sys/unix"
)

// OpenReadOnly opens a closed index without creating journals or changing its
// schema. The caller must hold the daemon lifecycle lock.
func OpenReadOnly(path string, hardLimit int64) (*Store, error) {
	limits, err := Tier2LimitsFor(hardLimit)
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, errors.New("index path must be clean and absolute")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return nil, errors.New("index path must not traverse symlinks")
	}
	var st sysunix.Stat_t
	if err := sysunix.Lstat(path, &st); err != nil || st.Mode&sysunix.S_IFMT != sysunix.S_IFREG ||
		st.Mode&0022 != 0 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return nil, errors.New("index must be an owned regular file protected from other writers")
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			return nil, errors.New("index has an unresolved journal or cannot be inspected")
		}
	}
	dsn := (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&immutable=1"}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	fail := func(err error) (*Store, error) {
		return nil, errors.Join(err, db.Close())
	}
	var integrity string
	if err := db.QueryRow("PRAGMA quick_check").Scan(&integrity); err != nil || integrity != "ok" {
		return fail(errors.New("index integrity check failed"))
	}
	var version, count int
	if err := db.QueryRow("SELECT version FROM schema_meta").Scan(&version); err != nil || version != 3 {
		return fail(errors.New("unsupported index schema"))
	}
	if err := db.QueryRow("SELECT count(*) FROM schema_meta").Scan(&count); err != nil || count != 1 {
		return fail(errors.New("invalid index version record"))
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
			return fail(fmt.Errorf("incomplete index schema: %w", err))
		}
		if err := rows.Close(); err != nil {
			return fail(err)
		}
	}
	if err := db.QueryRow("SELECT count(*) FROM quota_reservations").Scan(&count); err != nil || count != 0 {
		return fail(errors.New("index has unresolved quota reservations"))
	}
	if err := db.QueryRow(`SELECT count(*) FROM regions WHERE NOT (
		(tier=1 AND state='ACTIVE' AND remote_ready=0 AND pending_ready=0 AND pending_bytes=0 AND pending_stored_sha256='') OR
		(tier=2 AND state='WARM' AND remote_ready=1 AND pending_ready=0 AND pending_bytes=0 AND pending_stored_sha256='')
	)`).Scan(&count); err != nil || count != 0 {
		return fail(errors.New("index contains an unsupported or incomplete region state"))
	}
	rows, err := db.Query("PRAGMA foreign_key_check")
	if err != nil {
		return fail(err)
	}
	broken := rows.Next()
	rowErr := rows.Err()
	closeErr := rows.Close()
	if broken || rowErr != nil || closeErr != nil {
		return fail(errors.New("index has invalid foreign keys"))
	}
	store := &Store{db: db, tier2Limits: limits}
	if quota, err := store.GetQuota(USA); err == nil {
		if err := validateTier2Limits(USA, quota.HardLimit, quota.HighWater, limits); err != nil {
			return fail(err)
		}
	} else if !errors.Is(err, ErrNotFound) {
		return fail(err)
	}
	return store, nil
}

// CheckBundleManifest validates the same metadata used by the index writer.
func CheckBundleManifest(key Key, files []BundleFile) (int64, string, error) {
	size, _, hash, err := validateManifest(key, files)
	return size, hash, err
}
