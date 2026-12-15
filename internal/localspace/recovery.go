package localspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"golang.org/x/sys/unix"
)

// SourceLease keeps the authoritative bundle available until cleanup finishes.
// The verifier must check the complete bundle against the reference and prevent
// its deletion or replacement while the lease is held.
type SourceLease interface {
	Close() error
}

type SourceVerifier func(context.Context, Reference) (SourceLease, error)

// Recover removes one abandoned stage only while all cooperating writers are
// stopped and the authoritative source has been verified and held. Incomplete
// or replaced stages require manual inspection.
func (l *Ledger) Recover(ctx context.Context, id string, verify SourceVerifier) (err error) {
	if l == nil || !l.recovery || !hashID(id) || verify == nil {
		return errors.New("exclusive recovery ledger, valid ID and source verifier are required")
	}
	l.recoverMu.Lock()
	defer l.recoverMu.Unlock()
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return errors.New("recovery ledger is closed")
	}
	l.stages++
	l.mu.Unlock()
	defer l.endStage()
	records, err := l.List(ctx)
	if err != nil {
		return err
	}
	var record Reservation
	for _, candidate := range records {
		if candidate.ID == id {
			record = candidate
			break
		}
	}
	if record.ID == "" || !record.Reference.valid() {
		return errors.New("reservation or source reference is missing")
	}
	resolved, err := filepath.EvalSymlinks(record.Root)
	if err != nil || resolved != record.Root {
		return errors.New("recovery root must not traverse symlinks")
	}
	root, err := os.OpenRoot(record.Root)
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	var stat unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &stat); err != nil {
		return err
	}
	if strconv.FormatUint(uint64(stat.Dev), 10) != record.Device || strconv.FormatUint(stat.Ino, 10) != record.Inode {
		return errors.New("recovery root identity changed")
	}
	name := ".fiesta-recall-" + record.ID
	current, err := root.Lstat(name)
	missing := errors.Is(err, os.ErrNotExist)
	if err != nil && !missing {
		return fmt.Errorf("inspect abandoned stage: %w", err)
	}
	var opened os.FileInfo
	if !missing {
		if record.StageInode == "" || !current.IsDir() {
			return errors.New("recorded stage identity is missing or invalid")
		}
		stage, err := root.Open(name)
		if err != nil {
			return err
		}
		defer stage.Close()
		opened, err = stage.Stat()
		if err != nil || !os.SameFile(current, opened) {
			return errors.New("abandoned stage changed")
		}
		if err := unix.Fstat(int(stage.Fd()), &stat); err != nil {
			return err
		}
		if strconv.FormatUint(stat.Ino, 10) != record.StageInode {
			return errors.New("abandoned stage identity differs from the ledger")
		}
	}

	lease, err := verify(ctx, record.Reference)
	if err != nil {
		return fmt.Errorf("verify authoritative source: %w", err)
	}
	if lease == nil {
		return errors.New("source verification returned no lease")
	}
	defer func() { err = errors.Join(err, lease.Close()) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	current, err = root.Lstat(name)
	if missing {
		if !errors.Is(err, os.ErrNotExist) {
			return errors.New("missing stage appeared during verification")
		}
	} else {
		if err != nil || !os.SameFile(current, opened) {
			return errors.New("abandoned stage changed during verification")
		}
		if err := root.RemoveAll(name); err != nil {
			return err
		}
	}

	if err := dir.Sync(); err != nil {
		return err
	}
	return l.releaseSpace(context.Background(), id)
}

func hashID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
