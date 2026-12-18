package startup

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"
)

// Owner holds the daemon's exclusive lifecycle lock. Keep it open from before
// recovery until after every mount and writer has stopped. Never unlink the lock.
type Owner struct {
	lifetime sync.RWMutex
	mu       sync.Mutex
	dir      *os.File
	file     *os.File
	path     string
	closed   bool
}

// Hold keeps the lifecycle lock open until the returned lease is closed.
func (o *Owner) Hold() (io.Closer, error) {
	if o == nil {
		return nil, errors.New("daemon lifecycle lock is required")
	}
	// A pending Close must not deadlock a nested lease held during startup.
	if !o.lifetime.TryRLock() {
		return nil, errors.New("daemon lifecycle lock is closing")
	}
	if err := o.Verify(); err != nil {
		o.lifetime.RUnlock()
		return nil, err
	}
	return &ownerLease{owner: o}, nil
}

type ownerLease struct {
	owner *Owner
	once  sync.Once
}

func (l *ownerLease) Close() error {
	l.once.Do(l.owner.lifetime.RUnlock)
	return nil
}

func AcquireOwner(path string) (*Owner, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return nil, errors.New("a clean absolute lifecycle lock path is required")
	}
	parent := filepath.Dir(path)
	resolved, err := filepath.EvalSymlinks(parent)
	if err != nil || resolved != parent {
		return nil, errors.New("lifecycle lock directory must be a real directory")
	}
	dirFD, err := unix.Open(parent, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(dirFD), parent)
	var st unix.Stat_t
	if err := unix.Fstat(dirFD, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR ||
		st.Mode&0777 != 0700 || st.Uid != uint32(os.Geteuid()) {
		dir.Close()
		return nil, errors.New("lifecycle lock directory must be private and owned by the current user")
	}
	fd, err := unix.Openat(dirFD, filepath.Base(path), unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		dir.Close()
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	owner := &Owner{dir: dir, file: file, path: path}
	if err := owner.Verify(); err != nil {
		return nil, errors.Join(err, owner.Close())
	}
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("daemon lifecycle lock is held: %w", err), owner.Close())
	}
	if err := owner.Verify(); err != nil {
		return nil, errors.Join(err, owner.Close())
	}
	return owner, nil
}

// Verify checks that the named directory and file still identify the locked
// inodes. Replacement requires operator review before recovery can continue.
func (o *Owner) Verify() error {
	if o == nil {
		return errors.New("daemon lifecycle lock is required")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || o.dir == nil || o.file == nil {
		return errors.New("daemon lifecycle lock is not open")
	}
	var dir, namedDir, file, namedFile unix.Stat_t
	if unix.Fstat(int(o.dir.Fd()), &dir) != nil || unix.Lstat(filepath.Dir(o.path), &namedDir) != nil ||
		dir.Dev != namedDir.Dev || dir.Ino != namedDir.Ino || namedDir.Mode&unix.S_IFMT != unix.S_IFDIR ||
		dir.Mode&0777 != 0700 || dir.Uid != uint32(os.Geteuid()) {
		return errors.New("lifecycle lock directory changed")
	}
	if unix.Fstat(int(o.file.Fd()), &file) != nil ||
		unix.Fstatat(int(o.dir.Fd()), filepath.Base(o.path), &namedFile, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		file.Dev != namedFile.Dev || file.Ino != namedFile.Ino || file.Mode&unix.S_IFMT != unix.S_IFREG ||
		file.Mode&0777 != 0600 || file.Uid != dir.Uid || file.Nlink != 1 {
		return errors.New("lifecycle lock file changed or is unsafe")
	}
	return nil
}

func (o *Owner) Close() error {
	if o == nil {
		return nil
	}
	o.lifetime.Lock()
	defer o.lifetime.Unlock()
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return nil
	}
	o.closed = true
	if o.file == nil || o.dir == nil {
		return nil
	}
	return errors.Join(o.file.Close(), o.dir.Close())
}
