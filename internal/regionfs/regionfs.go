package regionfs

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

type FileMeta struct {
	Name    string
	Region  string
	Size    uint64
	Mode    uint32
	ModTime time.Time
}

var errInvalidMeta = errors.New("invalid remote file metadata")

// Catalog checks startup recovery, reads durable local markers, and restores
// the full region bundle containing a file. Lookup must not depend on remote storage.
type Catalog interface {
	// PrepareMount must reconcile incomplete restores and verify the index before FUSE is exposed.
	PrepareMount(context.Context) error
	Lookup(context.Context, string) (FileMeta, bool, error)
	List(context.Context) ([]FileMeta, error)
	Restore(context.Context, string) error
}

// WritePreparer restores a region before creating a new member that is not
// already in the remote manifest.
type WritePreparer interface {
	PrepareWrite(context.Context, string) error
}

type AccessRecorder interface {
	RecordAccess(context.Context, string) error
}

type RegionLister interface {
	RegionFiles(context.Context, string) ([]FileMeta, error)
}

func (r *Root) regionFiles(ctx context.Context, name, region string) ([]FileMeta, error) {
	if catalog, ok := r.catalog.(RegionLister); ok {
		return catalog.RegionFiles(ctx, region)
	}
	files, err := r.catalog.List(ctx)
	if err != nil {
		return nil, err
	}
	var matching []FileMeta
	for _, file := range files {
		if !validName(file.Name) || !validMeta(file.Name, file) {
			return nil, errInvalidMeta
		}
		if regionLockKey(file.Name) == regionLockKey(name) {
			matching = append(matching, file)
		}
	}
	return matching, nil
}

func (r *Root) recordAccess(ctx context.Context, name string) error {
	recorder, ok := r.catalog.(AccessRecorder)
	if !ok {
		return nil
	}
	err := recorder.RecordAccess(ctx, name)
	r.mu.Lock()
	key := regionLockKey(name)
	if err != nil {
		r.accessFailed[key] = true
	} else {
		delete(r.accessFailed, key)
	}
	r.mu.Unlock()
	return err
}

func (r *Root) prepareWrite(ctx context.Context, name string) error {
	if catalog, ok := r.catalog.(WritePreparer); ok {
		if err := catalog.PrepareWrite(ctx, name); err != nil {
			return err
		}
		// A successful preflight confirms the entire region is local.
		r.setBlocked(name, false)
	}
	return nil
}

type Root struct {
	fs.Inode
	mountMu      sync.Mutex
	mountPoint   string
	mountID      uint64
	backingDev   uint64
	backingIno   uint64
	handleMu     sync.Mutex
	handles      map[fileIdentity]int
	handleNames  map[string]int
	backing      string
	catalog      Catalog
	gate         sync.RWMutex
	mu           sync.Mutex
	restore      map[string]*regionLock
	blocked      map[string]bool
	accessFailed map[string]bool
}

type regionLock struct {
	mu   sync.Mutex
	refs int
}

func NewRoot(backing string, catalog Catalog) (*Root, error) {
	if !filepath.IsAbs(backing) || catalog == nil {
		return nil, errors.New("absolute backing directory and catalog are required")
	}
	if filepath.Clean(backing) != backing {
		return nil, errors.New("backing path must be clean")
	}
	resolved, err := filepath.EvalSymlinks(backing)
	if err != nil || resolved != backing {
		return nil, errors.New("backing path must not traverse symlinks")
	}
	st, err := os.Lstat(backing)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return nil, errors.New("backing path is not a directory")
	}
	raw, ok := st.Sys().(*syscall.Stat_t)
	if !ok {
		return nil, errors.New("backing directory identity unavailable")
	}
	return &Root{backing: backing, backingDev: uint64(raw.Dev), backingIno: raw.Ino, catalog: catalog, restore: make(map[string]*regionLock), blocked: make(map[string]bool), accessFailed: make(map[string]bool), handles: make(map[fileIdentity]int), handleNames: make(map[string]int)}, nil
}

// BackingDirectory returns the verified local directory used by this root.
func (r *Root) BackingDirectory() string { return r.backing }

// LockEviction blocks new lookups and opens while the caller checks file
// descriptors and publishes/removes a region. Existing Paper file handles
// must still be checked separately through /proc/<pid>/fd.
func (r *Root) LockEviction() func() {
	r.gate.Lock()
	return r.gate.Unlock
}

// LockEvictionContext waits for in-flight FUSE operations without leaving a
// blocked goroutine holding the gate after the caller's deadline.
func (r *Root) LockEvictionContext(ctx context.Context) (func(), error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if r.gate.TryLock() {
			return r.gate.Unlock, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func Mount(mountpoint string, root *Root) (*fuse.Server, error) {
	if root == nil {
		return nil, errors.New("FUSE root is required")
	}
	root.mountMu.Lock()
	defer root.mountMu.Unlock()
	if root.mountID != 0 {
		return nil, errors.New("FUSE root was already mounted")
	}
	if err := root.VerifyBacking(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(mountpoint) || filepath.Clean(mountpoint) != mountpoint || mountpoint == "/" {
		return nil, errors.New("mount point must be a clean absolute path")
	}
	resolved, err := filepath.EvalSymlinks(mountpoint)
	if err != nil || resolved != mountpoint || withinPath(mountpoint, root.backing) || withinPath(root.backing, mountpoint) {
		return nil, errors.New("unsafe FUSE mount point")
	}
	if err := root.catalog.PrepareMount(context.Background()); err != nil {
		return nil, fmt.Errorf("catalog pre-mount recovery check failed: %w", err)
	}
	if err := root.VerifyBacking(); err != nil {
		return nil, err
	}
	zero := time.Duration(0)
	server, err := fs.Mount(mountpoint, root, &fs.Options{
		EntryTimeout:    &zero,
		AttrTimeout:     &zero,
		NegativeTimeout: &zero,
		MountOptions: fuse.MountOptions{
			FsName: "fiesta-tiered",
			Name:   "fiesta-tiered",
		},
	})
	if err != nil {
		return nil, err
	}
	id, err := mountIdentity(mountpoint)
	if err != nil {
		if unmountErr := server.Unmount(); unmountErr != nil {
			return server, errors.Join(err, unmountErr)
		}
		return nil, err
	}
	root.mountPoint, root.mountID = mountpoint, id
	return server, nil
}

func (r *Root) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if !validName(name) {
		return nil, syscall.EINVAL
	}
	r.gate.RLock()
	defer r.gate.RUnlock()
	unlock := r.lockRegions(name)
	defer unlock()
	local, err := r.localFile(name)
	if err != nil {
		return nil, fs.ToErrno(err)
	}
	meta, remote, lookupErr := r.lookup(ctx, name)
	if lookupErr == nil && remote {
		node := &fileNode{root: r, name: name}
		metaAttr(meta, &out.Attr)
		return r.NewInode(ctx, node, fs.StableAttr{Mode: syscall.S_IFREG, Ino: inodeNumber(name)}), 0
	}
	if remote && lookupErr != nil {
		return unavailableNode(ctx, r, name, out), 0
	}
	if lookupErr != nil && regionDataName(name) {
		return unavailableNode(ctx, r, name, out), 0
	}
	if local != nil && !r.isBlocked(name) {
		node := &fileNode{root: r, name: name}
		out.Attr.FromStat(local)
		return r.NewInode(ctx, node, fs.StableAttr{Mode: syscall.S_IFREG, Ino: inodeNumber(name)}), 0
	}
	if r.isBlocked(name) || lookupErr != nil {
		if !regionDataName(name) {
			return nil, syscall.EIO
		}
		return unavailableNode(ctx, r, name, out), 0
	}
	if !remote {
		return nil, syscall.ENOENT
	}
	node := &fileNode{root: r, name: name}
	metaAttr(meta, &out.Attr)
	return r.NewInode(ctx, node, fs.StableAttr{Mode: syscall.S_IFREG, Ino: inodeNumber(name)}), 0
}

func (r *Root) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	r.gate.RLock()
	defer r.gate.RUnlock()
	entries := make(map[string]fuse.DirEntry)
	local, err := os.ReadDir(r.backing)
	if err != nil {
		return nil, fs.ToErrno(err)
	}
	for _, item := range local {
		if item.Type().IsRegular() {
			entries[item.Name()] = fuse.DirEntry{Name: item.Name(), Mode: syscall.S_IFREG}
		}
	}
	remote, err := r.catalog.List(ctx)
	if err != nil {
		return nil, syscall.EIO
	}
	for _, item := range remote {
		if validName(item.Name) {
			if !validMeta(item.Name, item) {
				return nil, syscall.EIO
			}
			entries[item.Name] = fuse.DirEntry{Name: item.Name, Mode: syscall.S_IFREG}
		}
	}
	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	sort.Strings(names)
	result := make([]fuse.DirEntry, 0, len(names))
	for _, name := range names {
		result = append(result, entries[name])
	}
	return fs.NewListDirStream(result), 0
}

func (r *Root) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	if !validName(name) {
		return nil, nil, 0, syscall.EINVAL
	}
	r.gate.RLock()
	defer r.gate.RUnlock()
	unlock := r.lockRegions(name)
	defer unlock()
	if _, err := r.localFile(name); err != nil {
		return nil, nil, 0, fs.ToErrno(err)
	}
	if err := r.prepareWrite(ctx, name); err != nil {
		return nil, nil, 0, syscall.EIO
	}
	_, remote, lookupErr := r.lookup(ctx, name)
	if lookupErr != nil {
		return nil, nil, 0, syscall.EIO
	} else if remote {
		if err := r.restoreFileLocked(ctx, name); err != nil {
			return nil, nil, 0, syscall.EIO
		}
	} else if r.isBlocked(name) {
		return nil, nil, 0, syscall.EIO
	}
	if err := r.recordAccess(ctx, name); err != nil {
		return nil, nil, 0, syscall.EIO
	}
	fd, err := syscall.Open(filepath.Join(r.backing, name), int(flags)|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, mode)
	if err != nil {
		return nil, nil, 0, fs.ToErrno(err)
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		_ = syscall.Close(fd)
		return nil, nil, 0, fs.ToErrno(err)
	}
	out.Attr.FromStat(&st)
	node := &fileNode{root: r, name: name}
	handle, err := r.trackFile(fd, name)
	if err != nil {
		return nil, nil, 0, fs.ToErrno(err)
	}
	return r.NewInode(ctx, node, fs.StableAttr{Mode: syscall.S_IFREG, Ino: inodeNumber(name)}), handle, fuse.FOPEN_DIRECT_IO, 0
}

func (r *Root) Unlink(ctx context.Context, name string) syscall.Errno {
	if !validName(name) {
		return syscall.EINVAL
	}
	r.gate.RLock()
	defer r.gate.RUnlock()
	unlock := r.lockRegions(name)
	defer unlock()
	if _, err := r.localFile(name); err != nil {
		return fs.ToErrno(err)
	}
	if err := r.prepareWrite(ctx, name); err != nil {
		return syscall.EIO
	}
	if _, remote, err := r.lookup(ctx, name); err != nil {
		return syscall.EIO
	} else if remote {
		if err := r.restoreFileLocked(ctx, name); err != nil {
			return syscall.EIO
		}
	}
	if r.isBlocked(name) {
		return syscall.EIO
	}
	if err := r.recordAccess(ctx, name); err != nil {
		return syscall.EIO
	}
	return unlinkAndSync(r.backing, name)
}

func unlinkAndSync(directory, name string) syscall.Errno {
	dirFD, err := unix.Open(directory, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return fs.ToErrno(err)
	}
	defer unix.Close(dirFD)
	var current unix.Stat_t
	if err := unix.Fstatat(dirFD, name, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fs.ToErrno(err)
	}
	if current.Mode&unix.S_IFMT != unix.S_IFREG {
		return syscall.EOPNOTSUPP
	}
	if err := unix.Unlinkat(dirFD, name, 0); err != nil {
		return fs.ToErrno(err)
	}
	if err := unix.Fsync(dirFD); err != nil {
		return fs.ToErrno(err)
	}
	return 0
}

func (r *Root) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if !validName(name) || !validName(newName) || newParent.EmbeddedInode() != &r.Inode {
		return syscall.EINVAL
	}
	if flags != 0 {
		return syscall.EOPNOTSUPP
	}
	r.gate.RLock()
	defer r.gate.RUnlock()
	unlock := r.lockRegions(name, newName)
	defer unlock()
	for _, file := range []string{name, newName} {
		if _, err := r.localFile(file); err != nil {
			return fs.ToErrno(err)
		}
		if err := r.prepareWrite(ctx, file); err != nil {
			return syscall.EIO
		}
		if _, remote, err := r.lookup(ctx, file); err != nil {
			return syscall.EIO
		} else if remote {
			if err := r.restoreFileLocked(ctx, file); err != nil {
				return syscall.EIO
			}
		}
		if r.isBlocked(file) {
			return syscall.EIO
		}
		if err := r.recordAccess(ctx, file); err != nil {
			return syscall.EIO
		}
	}
	return fs.ToErrno(os.Rename(filepath.Join(r.backing, name), filepath.Join(r.backing, newName)))
}

func (r *Root) Getattr(ctx context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	var st syscall.Stat_t
	if err := syscall.Stat(r.backing, &st); err != nil {
		return fs.ToErrno(err)
	}
	out.Attr.FromStat(&st)
	return 0
}

func (r *Root) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	var st syscall.Statfs_t
	if err := syscall.Statfs(r.backing, &st); err != nil {
		return fs.ToErrno(err)
	}
	out.FromStatfsT(&st)
	return 0
}

type fileNode struct {
	fs.Inode
	root *Root
	name string
}

func (n *fileNode) Getattr(ctx context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	r := n.root
	r.gate.RLock()
	defer r.gate.RUnlock()
	unlock := r.lockRegions(n.name)
	defer unlock()
	local, err := r.localFile(n.name)
	if err != nil {
		return fs.ToErrno(err)
	}
	meta, remote, lookupErr := r.lookup(ctx, n.name)
	if lookupErr == nil && remote {
		metaAttr(meta, &out.Attr)
		return 0
	}
	if remote && lookupErr != nil {
		metaAttr(unavailableMeta(n.name), &out.Attr)
		return 0
	}
	if lookupErr != nil && regionDataName(n.name) {
		metaAttr(unavailableMeta(n.name), &out.Attr)
		return 0
	}
	if local != nil && !r.isBlocked(n.name) {
		out.Attr.FromStat(local)
		return 0
	}
	if r.isBlocked(n.name) || lookupErr != nil {
		if !regionDataName(n.name) {
			return syscall.EIO
		}
		metaAttr(unavailableMeta(n.name), &out.Attr)
		return 0
	}
	return syscall.ENOENT
}

func (n *fileNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	r := n.root
	r.gate.RLock()
	defer r.gate.RUnlock()
	unlock := r.lockRegions(n.name)
	defer unlock()
	local, err := r.localFile(n.name)
	if err != nil {
		return nil, 0, fs.ToErrno(err)
	}
	_, remote, lookupErr := r.lookup(ctx, n.name)
	if lookupErr != nil {
		if remote || regionDataName(n.name) || local == nil || r.isBlocked(n.name) {
			return nil, 0, syscall.EIO
		}
	} else if remote {
		if err := r.restoreFileLocked(ctx, n.name); err != nil {
			return nil, 0, syscall.EIO
		}
	} else {
		// A local file absent from the remote manifest may be an interrupted
		// or conflicting restore. Check the region before exposing it.
		if local != nil {
			if err := r.prepareWrite(ctx, n.name); err != nil {
				return nil, 0, syscall.EIO
			}
		}
		if r.isBlocked(n.name) {
			return nil, 0, syscall.EIO
		}
		if local == nil {
			return nil, 0, syscall.ENOENT
		}
	}
	if err := r.recordAccess(ctx, n.name); err != nil {
		return nil, 0, syscall.EIO
	}
	fd, err := syscall.Open(filepath.Join(r.backing, n.name), int(flags)|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, 0, fs.ToErrno(err)
	}
	handle, err := r.trackFile(fd, n.name)
	if err != nil {
		return nil, 0, fs.ToErrno(err)
	}
	return handle, fuse.FOPEN_DIRECT_IO, 0
}

func (r *Root) restoreFileLocked(ctx context.Context, name string) (err error) {
	meta, remote, err := r.lookup(ctx, name)
	if err != nil {
		return err
	}
	if !remote {
		if r.isBlocked(name) {
			return errors.New("region remains blocked pending restore reconciliation")
		}
		return nil
	}
	expected := map[string]FileMeta{name: meta}
	files, err := r.regionFiles(ctx, name, meta.Region)
	if err != nil {
		return err
	}
	for _, file := range files {
		if !validName(file.Name) || !validMeta(file.Name, file) {
			return errInvalidMeta
		}
		if regionLockKey(file.Name) == regionLockKey(name) {
			expected[file.Name] = file
		}
	}
	wasBlocked := r.isBlocked(name)
	r.setBlocked(name, true)
	if !wasBlocked {
		defer func() {
			if err != nil {
				log.Printf("region restore failed for %s: %v", name, err)
			}
		}()
	}
	if err := r.catalog.Restore(ctx, meta.Region); err != nil {
		return err
	}
	for filename, want := range expected {
		local, err := r.localFile(filename)
		if err != nil {
			return err
		}
		if local == nil || uint64(local.Size) != want.Size {
			return fmt.Errorf("restore did not install the complete region member %s", filename)
		}
	}
	remaining, err := r.regionFiles(ctx, name, meta.Region)
	if err != nil {
		return err
	}
	for _, file := range remaining {
		if regionLockKey(file.Name) == regionLockKey(name) {
			return errors.New("restore completed but the region marker remains")
		}
	}
	if _, remote, err := r.lookup(ctx, name); err != nil || remote {
		if err != nil {
			return err
		}
		return errors.New("restore completed but the requested file marker remains")
	}
	r.setBlocked(name, false)
	return nil
}

func unavailableNode(ctx context.Context, root *Root, name string, out *fuse.EntryOut) *fs.Inode {
	node := &fileNode{root: root, name: name}
	metaAttr(unavailableMeta(name), &out.Attr)
	return root.NewInode(ctx, node, fs.StableAttr{Mode: syscall.S_IFREG, Ino: inodeNumber(name)})
}

func (r *Root) lockRegions(names ...string) func() {
	keys := make([]string, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		key := regionLockKey(name)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	r.mu.Lock()
	locks := make([]*regionLock, len(keys))
	for i, key := range keys {
		lock := r.restore[key]
		if lock == nil {
			lock = &regionLock{}
			r.restore[key] = lock
		}
		lock.refs++
		locks[i] = lock
	}
	r.mu.Unlock()
	for _, lock := range locks {
		lock.mu.Lock()
	}
	return func() {
		for i := len(locks) - 1; i >= 0; i-- {
			locks[i].mu.Unlock()
		}
		r.mu.Lock()
		for i, key := range keys {
			locks[i].refs--
			if locks[i].refs == 0 {
				delete(r.restore, key)
			}
		}
		r.mu.Unlock()
	}
}

func (r *Root) isBlocked(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.blocked[regionLockKey(name)]
}

func (r *Root) setBlocked(name string, blocked bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := regionLockKey(name)
	if blocked {
		r.blocked[key] = true
	} else {
		delete(r.blocked, key)
	}
}

func regionLockKey(name string) string {
	parts := strings.Split(name, ".")
	if len(parts) != 4 {
		return "file:" + name
	}
	first, errFirst := strconv.ParseInt(parts[1], 10, 64)
	second, errSecond := strconv.ParseInt(parts[2], 10, 64)
	if errFirst != nil || errSecond != nil {
		return "file:" + name
	}
	switch {
	case parts[0] == "r" && parts[3] == "mca":
		if name != fmt.Sprintf("r.%d.%d.mca", first, second) {
			break
		}
		return fmt.Sprintf("r.%d.%d", first, second)
	case parts[0] == "c" && parts[3] == "mcc":
		if name != fmt.Sprintf("c.%d.%d.mcc", first, second) {
			break
		}
		return fmt.Sprintf("r.%d.%d", floorDiv(first, 32), floorDiv(second, 32))
	}
	return "file:" + name
}

func floorDiv(value, divisor int64) int64 {
	quotient := value / divisor
	if value%divisor < 0 {
		quotient--
	}
	return quotient
}

func (r *Root) localFile(name string) (*syscall.Stat_t, error) {
	var st syscall.Stat_t
	err := syscall.Lstat(filepath.Join(r.backing, name), &st)
	if errors.Is(err, syscall.ENOENT) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return nil, syscall.EOPNOTSUPP
	}
	return &st, nil
}

func (r *Root) lookup(ctx context.Context, name string) (FileMeta, bool, error) {
	meta, remote, err := r.catalog.Lookup(ctx, name)
	if err != nil || !remote {
		return meta, remote, err
	}
	if !validMeta(name, meta) {
		return unavailableMeta(name), true, errInvalidMeta
	}
	return meta, true, nil
}

func validName(name string) bool {
	return name != "" && name != "." && name != ".." && filepath.Base(name) == name &&
		!strings.ContainsAny(name, "/\\\x00")
}

func regionDataName(name string) bool {
	return strings.HasSuffix(name, ".mca") || strings.HasSuffix(name, ".mcc")
}

func validMeta(name string, meta FileMeta) bool {
	if meta.Name != name || meta.Region == "" || meta.Size == 0 || meta.Mode&^0777 != 0 {
		return false
	}
	return !strings.HasSuffix(name, ".mca") || meta.Size >= 8192
}

func unavailableMeta(name string) FileMeta {
	return FileMeta{Name: name, Region: "unavailable", Size: 8192, Mode: 0644}
}

func metaAttr(meta FileMeta, out *fuse.Attr) {
	mode := meta.Mode & 0777
	if mode == 0 {
		mode = 0644
	}
	out.Mode = syscall.S_IFREG | mode
	out.Nlink = 1
	out.Size = meta.Size
	sec := meta.ModTime.Unix()
	if sec < 0 {
		sec = 0
	}
	out.Mtime = uint64(sec)
	out.Ctime = uint64(sec)
}

func inodeNumber(name string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	return h.Sum64() | 2
}

func withinPath(path, parent string) bool {
	return path == parent || strings.HasPrefix(path, parent+string(filepath.Separator))
}
