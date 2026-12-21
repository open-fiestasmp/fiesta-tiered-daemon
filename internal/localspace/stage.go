package localspace

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"golang.org/x/sys/unix"
)

// StageSize includes room for the manifest, directory entries and allocation
// rounding in addition to the region members.
func StageSize(rawBytes int64, files int) (int64, error) {
	const overhead = int64(1 << 20)
	const perFile = int64(8192)
	if rawBytes <= 0 || files <= 0 || int64(files) > (math.MaxInt64-overhead)/perFile {
		return 0, errors.New("invalid recall size")
	}
	extra := overhead + int64(files)*perFile
	if rawBytes > math.MaxInt64-extra {
		return 0, errors.New("recall size overflows")
	}
	return rawBytes + extra, nil
}

type Stage struct {
	ledger    *Ledger
	record    Reservation
	root      *os.Root
	dir       *os.File
	stage     *os.File
	mu        sync.Mutex
	removed   bool
	done      bool
	abandoned bool
}

// NewStage records the reservation before creating any files. A crash leaves
// the record and a directory named for its ID for manual recovery.
func (l *Ledger) NewStage(ctx context.Context, path string, bytes int64, ref Reference) (created *Stage, err error) {
	if l == nil {
		return nil, errors.New("a shared local-space ledger is required")
	}
	if err := l.beginStage(); err != nil {
		return nil, err
	}
	defer func() {
		if created == nil {
			l.endStage()
		}
	}()
	record, err := l.reserveSpace(ctx, path, bytes, ref)
	if err != nil {
		return nil, err
	}
	release := func(cause error) error {
		return errors.Join(cause, l.releaseSpace(context.Background(), record.ID))
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, release(err)
	}
	dir, err := root.Open(".")
	if err != nil {
		_ = root.Close()
		return nil, release(err)
	}
	var stat unix.Stat_t
	err = unix.Fstat(int(dir.Fd()), &stat)
	if err != nil || strconv.FormatUint(uint64(stat.Dev), 10) != record.Device || strconv.FormatUint(stat.Ino, 10) != record.Inode {
		_ = dir.Close()
		_ = root.Close()
		return nil, release(errors.New("staging filesystem changed"))
	}
	stage := &Stage{ledger: l, record: record, root: root, dir: dir}
	if err := root.Mkdir(stage.name(), 0700); err != nil {
		_ = dir.Close()
		_ = root.Close()
		return nil, release(err)
	}
	stage.stage, err = root.Open(stage.name())
	if err == nil {
		opened, statErr := stage.stage.Stat()
		current, linkErr := root.Lstat(stage.name())
		if statErr != nil || linkErr != nil || !current.IsDir() || !os.SameFile(opened, current) {
			_ = stage.stage.Close()
			err = errors.New("recall stage changed while opening")
		}
	}
	if err != nil {
		// The directory may have been replaced. Keep the reservation for
		// manual recovery rather than deleting an unverified path.
		_ = dir.Close()
		_ = root.Close()
		return nil, fmt.Errorf("open recall stage, reservation %s retained: %w", record.ID, err)
	}
	if err := stage.syncRoot(); err != nil {
		_ = stage.stage.Close()
		_ = dir.Close()
		_ = root.Close()
		return nil, fmt.Errorf("sync recall stage, reservation %s retained: %w", record.ID, err)
	}
	info, err := stage.stage.Stat()
	if err != nil {
		_ = stage.stage.Close()
		_ = dir.Close()
		_ = root.Close()
		return nil, err
	}
	var stageStat unix.Stat_t
	err = unix.Fstat(int(stage.stage.Fd()), &stageStat)
	if err != nil || !info.IsDir() {
		_ = stage.stage.Close()
		_ = dir.Close()
		_ = root.Close()
		return nil, errors.New("unsupported recall stage metadata")
	}
	inode := strconv.FormatUint(stageStat.Ino, 10)
	result, err := l.db.ExecContext(ctx, "UPDATE reservations SET stage_inode=? WHERE id=? AND stage_inode=''", inode, record.ID)
	if err == nil {
		var count int64
		count, err = result.RowsAffected()
		if err == nil && count != 1 {
			err = errors.New("recall reservation changed")
		}
	}
	if err != nil {
		_ = stage.stage.Close()
		_ = dir.Close()
		_ = root.Close()
		return nil, fmt.Errorf("record recall stage, reservation %s retained: %w", record.ID, err)
	}
	stage.record.StageInode = inode
	return stage, nil
}

func (s *Stage) name() string { return ".fiesta-recall-" + s.record.ID }

// Path is valid in this process until Cleanup. It remains bound to the
// reserved directory even if its original pathname is renamed.
func (s *Stage) Path() string {
	return filepath.Join("/proc/self/fd", strconv.FormatUint(uint64(s.stage.Fd()), 10)) + "/."
}

// Cleanup removes the stage through the pinned directory handle, then syncs
// the parent before releasing the reservation. Failed cleanup retains it.
func (s *Stage) Cleanup() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return nil
	}
	if s.abandoned {
		return errors.New("recall stage was abandoned for offline recovery")
	}
	if !s.removed {
		current, err := s.root.Lstat(s.name())
		if err != nil {
			return fmt.Errorf("inspect recall stage before cleanup: %w", err)
		}
		original, err := s.stage.Stat()
		if err != nil {
			return err
		}
		if !current.IsDir() || !os.SameFile(current, original) {
			return errors.New("recall stage changed before cleanup")
		}
		if err := s.root.RemoveAll(s.name()); err != nil {
			return err
		}
		s.removed = true
	} else if _, err := s.root.Lstat(s.name()); !errors.Is(err, os.ErrNotExist) {
		return errors.New("recall stage reappeared after removal")
	}
	if err := s.syncRoot(); err != nil {
		return err
	}
	if err := s.ledger.releaseSpace(context.Background(), s.record.ID); err != nil {
		return fmt.Errorf("release recall reservation: %w", err)
	}
	s.done = true
	err := errors.Join(s.stage.Close(), s.dir.Close(), s.root.Close())
	s.ledger.endStage()
	return err
}

// Abandon closes the stage handles without removing files or releasing its
// durable reservation. Call it after a failed cleanup when no caller uses Path
// anymore. An exclusive recovery ledger can then verify and clean the stage.
func (s *Stage) Abandon() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done || s.abandoned {
		return nil
	}
	s.abandoned = true
	err := errors.Join(s.stage.Close(), s.dir.Close(), s.root.Close())
	s.ledger.endStage()
	return err
}

func (s *Stage) syncRoot() error {
	dir, err := s.root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
