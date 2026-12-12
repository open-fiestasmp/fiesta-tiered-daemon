package chunkylock

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

var ErrBusy = errors.New("Chunky task lock is held")

var opened struct {
	sync.Mutex
	locks map[string]*Lock
}

type Lock struct {
	path string
	fd   int
	mu   sync.Mutex
	bad  error
}

type Lease struct {
	mu         sync.Mutex
	lock       *Lock
	AcquiredAt time.Time
	closed     bool
}

// Open reuses one descriptor per path because POSIX record locks are
// process-owned, and closing another descriptor for the same file can release
// a lock held by this process.
func Open(path string) (*Lock, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("Chunky task lock path must be absolute")
	}
	path = filepath.Clean(path)
	opened.Lock()
	defer opened.Unlock()
	if lock := opened.locks[path]; lock != nil {
		return lock, nil
	}
	var before unix.Stat_t
	if err := unix.Lstat(path, &before); err != nil {
		return nil, err
	}
	if before.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, errors.New("Chunky task lock is not a regular file")
	}
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	var openedStat, current unix.Stat_t
	if err := unix.Fstat(fd, &openedStat); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	if err := unix.Lstat(path, &current); err != nil || current.Dev != openedStat.Dev || current.Ino != openedStat.Ino || before.Dev != current.Dev || before.Ino != current.Ino {
		_ = unix.Close(fd)
		if err != nil {
			return nil, err
		}
		return nil, errors.New("Chunky task lock changed while opening")
	}
	if opened.locks == nil {
		opened.locks = make(map[string]*Lock)
	}
	lock := &Lock{path: path, fd: fd}
	opened.locks[path] = lock
	return lock, nil
}

// TryAcquire uses the same whole-file POSIX record lock as Java FileChannel
// locks used by FiestaChunky and the Paper integration.
func (l *Lock) TryAcquire() (*Lease, error) {
	if l == nil {
		return nil, errors.New("Chunky task lock is not configured")
	}
	if !l.mu.TryLock() {
		return nil, ErrBusy
	}
	if l.bad != nil {
		l.mu.Unlock()
		return nil, l.bad
	}
	var current, openedStat unix.Stat_t
	if err := unix.Lstat(l.path, &current); err != nil {
		l.mu.Unlock()
		return nil, err
	}
	if err := unix.Fstat(l.fd, &openedStat); err != nil {
		l.mu.Unlock()
		return nil, err
	}
	if current.Mode&unix.S_IFMT != unix.S_IFREG || current.Dev != openedStat.Dev || current.Ino != openedStat.Ino {
		l.mu.Unlock()
		return nil, errors.New("Chunky task lock path no longer identifies the opened file")
	}
	lock := unix.Flock_t{Type: unix.F_WRLCK, Whence: int16(0), Start: 0, Len: 0}
	if err := unix.FcntlFlock(uintptr(l.fd), unix.F_SETLK, &lock); err != nil {
		l.mu.Unlock()
		if errors.Is(err, unix.EACCES) || errors.Is(err, unix.EAGAIN) {
			return nil, ErrBusy
		}
		return nil, fmt.Errorf("acquire Chunky task lock: %w", err)
	}
	return &Lease{lock: l, AcquiredAt: time.Now()}, nil
}

func (l *Lease) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lock == nil || l.closed {
		return nil
	}
	l.closed = true
	lock := unix.Flock_t{Type: unix.F_UNLCK, Whence: int16(0), Start: 0, Len: 0}
	err := unix.FcntlFlock(uintptr(l.lock.fd), unix.F_SETLK, &lock)
	if err != nil {
		l.lock.bad = fmt.Errorf("release Chunky task lock: %w", err)
		_ = unix.Close(l.lock.fd)
	}
	l.lock.mu.Unlock()
	return err
}
