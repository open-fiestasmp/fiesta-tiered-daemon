// Package localspace tracks conservative, durable reservations for recall staging.
package localspace

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"
)

var ErrInsufficient = errors.New("local disk reserve blocks recall")

type Reference struct {
	Source           string
	Dimension        string
	RegionX, RegionZ int64
	BundleSHA256     string
}

var hashPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (r Reference) valid() bool {
	return (r.Source == "local" || r.Source == "tier2" || r.Source == "tier3") &&
		(r.Dimension == "overworld" || r.Dimension == "nether" || r.Dimension == "end") &&
		hashPattern.MatchString(r.BundleSHA256)
}

type Reservation struct {
	ID         string
	Root       string
	Device     string
	Inode      string
	StageInode string
	Reference  Reference
	Bytes      int64
	CreatedAt  time.Time
}

type Ledger struct {
	db        *sql.DB
	reserve   uint64
	free      func(int) (uint64, error)
	lock      *os.File
	recovery  bool
	mu        sync.Mutex
	recoverMu sync.Mutex
	stages    int
	closed    bool
}

// Open requires a private database shared by all cooperating recall writers.
// Reservations survive process crashes and are never expired automatically.
func Open(path string, minFree uint64) (*Ledger, error) {
	return open(path, minFree, false)
}

// OpenRecovery excludes all cooperating writers until the ledger is closed.
func OpenRecovery(path string, minFree uint64) (*Ledger, error) {
	return open(path, minFree, true)
}

func open(path string, minFree uint64, recovery bool) (*Ledger, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || minFree == 0 {
		return nil, errors.New("clean absolute ledger path and positive reserve are required")
	}
	parent := filepath.Dir(path)
	resolved, err := filepath.EvalSymlinks(parent)
	if err != nil || resolved != parent {
		return nil, errors.New("ledger parent must exist without symlinks")
	}
	var parentStat unix.Stat_t
	if err := unix.Lstat(parent, &parentStat); err != nil || parentStat.Mode&unix.S_IFMT != unix.S_IFDIR ||
		parentStat.Uid != uint32(os.Geteuid()) || parentStat.Mode&0022 != 0 {
		return nil, errors.New("ledger parent must be owned by the current user and protected from other writers")
	}
	lockFD, err := unix.Open(path+".lock", unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	lock := os.NewFile(uintptr(lockFD), path+".lock")
	lockMode := unix.LOCK_SH
	if recovery {
		lockMode = unix.LOCK_EX
	}
	var lockStat unix.Stat_t
	if err := unix.Fstat(lockFD, &lockStat); err != nil || lockStat.Mode&unix.S_IFMT != unix.S_IFREG ||
		lockStat.Mode&0077 != 0 || lockStat.Uid != parentStat.Uid || lockStat.Nlink != 1 {
		_ = lock.Close()
		return nil, errors.New("ledger lock must be a private regular file")
	}
	if err := unix.Flock(lockFD, lockMode|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("ledger is in use: %w", err)
	}
	var namedLock unix.Stat_t
	if err := unix.Lstat(path+".lock", &namedLock); err != nil || namedLock.Dev != lockStat.Dev || namedLock.Ino != lockStat.Ino {
		_ = lock.Close()
		return nil, errors.New("ledger lock changed while opening")
	}
	keepLock := false
	defer func() {
		if !keepLock {
			_ = lock.Close()
		}
	}()
	if !recovery {
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err == nil {
			if err := file.Close(); err != nil {
				return nil, err
			}
		} else if !errors.Is(err, os.ErrExist) {
			return nil, err
		}
	}
	var dbStat unix.Stat_t
	if err := unix.Lstat(path, &dbStat); err != nil || dbStat.Mode&unix.S_IFMT != unix.S_IFREG ||
		dbStat.Mode&0077 != 0 || dbStat.Uid != parentStat.Uid || dbStat.Nlink != 1 {
		return nil, errors.New("ledger must be a private regular file")
	}
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: path}).String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	fail := func(err error) (*Ledger, error) { _ = db.Close(); return nil, err }
	if recovery {
		var integrity string
		if err := db.QueryRow("PRAGMA quick_check").Scan(&integrity); err != nil || integrity != "ok" {
			return fail(errors.New("recovery ledger failed its integrity check"))
		}
		// Recovery must never create missing tables or settings. An incomplete
		// ledger could otherwise be mistaken for one with no pending stages.
		for _, query := range []string{
			"SELECT id,min_free,root,device,inode FROM settings LIMIT 0",
			"SELECT id,root,device,bytes,created,stage_inode,source,dimension,region_x,region_z,bundle_hash FROM reservations LIMIT 0",
		} {
			rows, err := db.Query(query)
			if err != nil {
				return fail(fmt.Errorf("invalid recovery ledger schema: %w", err))
			}
			if err := rows.Close(); err != nil {
				return fail(err)
			}
		}
		var stored string
		if err := db.QueryRow("SELECT min_free FROM settings WHERE id=1").Scan(&stored); err != nil || stored != strconv.FormatUint(minFree, 10) {
			return fail(errors.New("recovery ledger settings are missing or differ from the configured reserve"))
		}
	}
	queries := []string{"PRAGMA busy_timeout=5000", "PRAGMA journal_mode=WAL", "PRAGMA synchronous=FULL"}
	if !recovery {
		queries = append(queries,
			"CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY CHECK(id=1), min_free TEXT NOT NULL, root TEXT, device TEXT, inode TEXT)",
			"CREATE TABLE IF NOT EXISTS reservations (id TEXT PRIMARY KEY, root TEXT NOT NULL, device TEXT NOT NULL, bytes INTEGER NOT NULL CHECK(bytes>0), created INTEGER NOT NULL, stage_inode TEXT NOT NULL DEFAULT '', source TEXT NOT NULL, dimension TEXT NOT NULL, region_x INTEGER NOT NULL, region_z INTEGER NOT NULL, bundle_hash TEXT NOT NULL)")
	}
	for _, query := range queries {
		if _, err := db.Exec(query); err != nil {
			return fail(err)
		}
	}
	if !recovery {
		if _, err := db.Exec("INSERT OR IGNORE INTO settings(id,min_free) VALUES(1,?)", strconv.FormatUint(minFree, 10)); err != nil {
			return fail(err)
		}
	}
	var stored string
	if err := db.QueryRow("SELECT min_free FROM settings WHERE id=1").Scan(&stored); err != nil {
		return fail(err)
	}
	if stored != strconv.FormatUint(minFree, 10) {
		return fail(errors.New("ledger reserve differs from configured reserve"))
	}
	keepLock = true
	return &Ledger{db: db, reserve: minFree, free: availableBytes, lock: lock, recovery: recovery}, nil
}

func (l *Ledger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	if l.stages != 0 {
		return errors.New("cannot close ledger while recall stages are active")
	}
	l.closed = true
	return errors.Join(l.db.Close(), l.lock.Close())
}

func (l *Ledger) beginStage() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || l.recovery {
		return errors.New("writer ledger is not open")
	}
	l.stages++
	return nil
}

func (l *Ledger) endStage() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stages--
}

func (l *Ledger) MinFree() uint64 { return l.reserve }

func availableBytes(fd int) (uint64, error) {
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil {
		return 0, err
	}
	if fs.Bsize <= 0 || fs.Bavail > math.MaxUint64/uint64(fs.Bsize) {
		return 0, errors.New("invalid filesystem usage")
	}
	return fs.Bavail * uint64(fs.Bsize), nil
}

// reserveSpace accounts for the full outstanding allocation even after files have
// been written. One ledger is bound to one staging root, including its inode,
// so separate subvolumes cannot accidentally maintain independent budgets.
func (l *Ledger) reserveSpace(ctx context.Context, root string, bytes int64, ref Reference) (Reservation, error) {
	if l.recovery || !ref.valid() {
		return Reservation{}, errors.New("a valid recall reference and writer ledger are required")
	}
	if bytes <= 0 || !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return Reservation{}, errors.New("clean absolute staging root and positive bytes are required")
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil || resolved != root {
		return Reservation{}, errors.New("staging root must exist without symlinks")
	}
	fd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return Reservation{}, err
	}
	defer unix.Close(fd)
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return Reservation{}, err
	}
	device := strconv.FormatUint(uint64(stat.Dev), 10)
	inode := strconv.FormatUint(stat.Ino, 10)
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return Reservation{}, err
	}
	defer tx.Rollback()
	// Take the SQLite write lock before measuring free space or reading totals.
	if _, err := tx.ExecContext(ctx, "UPDATE settings SET min_free=min_free WHERE id=1"); err != nil {
		return Reservation{}, err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE settings SET root=?,device=?,inode=? WHERE id=1 AND root IS NULL", root, device, inode); err != nil {
		return Reservation{}, err
	}
	var storedRoot, storedDevice, storedInode string
	if err := tx.QueryRowContext(ctx, "SELECT root,device,inode FROM settings WHERE id=1").Scan(&storedRoot, &storedDevice, &storedInode); err != nil {
		return Reservation{}, err
	}
	if storedRoot != root || storedDevice != device || storedInode != inode {
		return Reservation{}, errors.New("ledger is bound to a different staging root")
	}
	var reserved int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(SUM(bytes),0) FROM reservations").Scan(&reserved); err != nil {
		return Reservation{}, err
	}
	free, err := l.free(fd)
	if err != nil {
		return Reservation{}, err
	}
	if reserved < 0 {
		return Reservation{}, errors.New("invalid reservation total")
	}
	for _, amount := range []uint64{l.reserve, uint64(reserved), uint64(bytes)} {
		if amount > free {
			return Reservation{}, ErrInsufficient
		}
		free -= amount
	}
	var current unix.Stat_t
	if err := unix.Lstat(root, &current); err != nil || current.Dev != stat.Dev || current.Ino != stat.Ino || current.Mode&unix.S_IFMT != unix.S_IFDIR {
		return Reservation{}, errors.New("staging root changed during reservation")
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return Reservation{}, err
	}
	r := Reservation{ID: hex.EncodeToString(random[:]), Root: root, Device: device, Inode: inode, Reference: ref, Bytes: bytes, CreatedAt: time.Now().UTC()}
	if _, err := tx.ExecContext(ctx, "INSERT INTO reservations(id,root,device,bytes,created,source,dimension,region_x,region_z,bundle_hash) VALUES(?,?,?,?,?,?,?,?,?,?)",
		r.ID, r.Root, r.Device, r.Bytes, r.CreatedAt.UnixNano(), ref.Source, ref.Dimension, ref.RegionX, ref.RegionZ, ref.BundleSHA256); err != nil {
		return Reservation{}, err
	}
	if err := tx.Commit(); err != nil {
		return Reservation{}, err
	}
	return r, nil
}

// releaseSpace is safe only after the caller has removed the associated staging
// files and synced their parent directory. A crash leaves the entry for review.
func (l *Ledger) releaseSpace(ctx context.Context, id string) error {
	if id == "" {
		return errors.New("reservation ID is required")
	}
	result, err := l.db.ExecContext(ctx, "DELETE FROM reservations WHERE id=?", id)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("reservation %q not found", id)
	}
	return nil
}

func (l *Ledger) List(ctx context.Context) ([]Reservation, error) {
	rows, err := l.db.QueryContext(ctx, "SELECT r.id,r.root,r.device,s.inode,r.bytes,r.created,r.stage_inode,r.source,r.dimension,r.region_x,r.region_z,r.bundle_hash FROM reservations r CROSS JOIN settings s WHERE s.id=1 ORDER BY r.created,r.id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Reservation
	for rows.Next() {
		var r Reservation
		var created int64
		if err := rows.Scan(&r.ID, &r.Root, &r.Device, &r.Inode, &r.Bytes, &created, &r.StageInode, &r.Reference.Source, &r.Reference.Dimension, &r.Reference.RegionX, &r.Reference.RegionZ, &r.Reference.BundleSHA256); err != nil {
			return nil, err
		}
		r.CreatedAt = time.Unix(0, created).UTC()
		result = append(result, r)
	}
	return result, rows.Err()
}
