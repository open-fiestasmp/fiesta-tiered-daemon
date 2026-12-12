package regionfs

import (
	"context"
	"errors"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

type FileMeta struct {
	Name    string
	Region  string
	Size    uint64
	Mode    uint32
	ModTime time.Time
}

var errInvalidMeta = errors.New("invalid remote file metadata")

// Catalog reads durable local remote-file markers and can restore the full
// region bundle containing a file. Lookup must not depend on remote storage.
type Catalog interface {
	Lookup(context.Context, string) (FileMeta, bool, error)
	List(context.Context) ([]FileMeta, error)
	Restore(context.Context, string) error
}

type Root struct {
	fs.Inode
	backing string
	catalog Catalog
	gate    sync.RWMutex
	mu      sync.Mutex
	restore map[string]*sync.Mutex
}

func NewRoot(backing string, catalog Catalog) (*Root, error) {
	if !filepath.IsAbs(backing) || catalog == nil {
		return nil, errors.New("absolute backing directory and catalog are required")
	}
	st, err := os.Stat(backing)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return nil, errors.New("backing path is not a directory")
	}
	return &Root{backing: backing, catalog: catalog, restore: make(map[string]*sync.Mutex)}, nil
}

// LockEviction blocks new lookups and opens while the caller checks file
// descriptors and publishes/removes a region. Existing Paper file handles
// must still be checked separately through /proc/<pid>/fd.
func (r *Root) LockEviction() func() {
	r.gate.Lock()
	return r.gate.Unlock
}

func Mount(mountpoint string, root *Root) (*fuse.Server, error) {
	zero := time.Duration(0)
	return fs.Mount(mountpoint, root, &fs.Options{
		EntryTimeout:    &zero,
		AttrTimeout:     &zero,
		NegativeTimeout: &zero,
		MountOptions: fuse.MountOptions{
			FsName: "fiesta-tiered",
			Name:   "fiesta-tiered",
		},
	})
}

func (r *Root) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if !validName(name) {
		return nil, syscall.EINVAL
	}
	r.gate.RLock()
	defer r.gate.RUnlock()
	local, err := r.localFile(name)
	if err != nil {
		return nil, fs.ToErrno(err)
	}
	if local != nil {
		node := &fileNode{root: r, name: name}
		out.Attr.FromStat(local)
		return r.NewInode(ctx, node, fs.StableAttr{Mode: syscall.S_IFREG, Ino: inodeNumber(name)}), 0
	}
	meta, remote, err := r.lookup(ctx, name)
	if err != nil {
		if !regionDataName(name) {
			return nil, syscall.EIO
		}
		meta = unavailableMeta(name)
		node := &fileNode{root: r, name: name}
		metaAttr(meta, &out.Attr)
		return r.NewInode(ctx, node, fs.StableAttr{Mode: syscall.S_IFREG, Ino: inodeNumber(name)}), 0
	}
	var node *fileNode
	if remote {
		node = &fileNode{root: r, name: name}
		metaAttr(meta, &out.Attr)
	} else {
		return nil, syscall.ENOENT
	}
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
	if err == nil {
		for _, item := range remote {
			if validName(item.Name) {
				if !validMeta(item.Name, item) {
					return nil, syscall.EIO
				}
				entries[item.Name] = fuse.DirEntry{Name: item.Name, Mode: syscall.S_IFREG}
			}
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
	local, err := r.localFile(name)
	if err != nil {
		return nil, nil, 0, fs.ToErrno(err)
	}
	if local == nil {
		if _, remote, err := r.lookup(ctx, name); err != nil {
			return nil, nil, 0, syscall.EIO
		} else if remote {
			if err := r.restoreFile(ctx, name); err != nil {
				return nil, nil, 0, syscall.EIO
			}
		}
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
	return r.NewInode(ctx, node, fs.StableAttr{Mode: syscall.S_IFREG, Ino: inodeNumber(name)}), fs.NewLoopbackFile(fd), 0, 0
}

func (r *Root) Unlink(ctx context.Context, name string) syscall.Errno {
	if !validName(name) {
		return syscall.EINVAL
	}
	r.gate.RLock()
	defer r.gate.RUnlock()
	if _, remote, err := r.lookup(ctx, name); err != nil {
		return syscall.EIO
	} else if remote {
		if err := r.restoreFile(ctx, name); err != nil {
			return syscall.EIO
		}
	}
	return fs.ToErrno(os.Remove(filepath.Join(r.backing, name)))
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
	for _, file := range []string{name, newName} {
		if _, remote, err := r.lookup(ctx, file); err != nil {
			return syscall.EIO
		} else if remote {
			if err := r.restoreFile(ctx, file); err != nil {
				return syscall.EIO
			}
		}
	}
	return fs.ToErrno(os.Rename(filepath.Join(r.backing, name), filepath.Join(r.backing, newName)))
}

func (r *Root) Getattr(ctx context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	r.gate.RLock()
	defer r.gate.RUnlock()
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
	local, err := r.localFile(n.name)
	if err != nil {
		return fs.ToErrno(err)
	}
	if local != nil {
		out.Attr.FromStat(local)
		return 0
	}
	meta, remote, err := r.lookup(ctx, n.name)
	if err != nil {
		if !regionDataName(n.name) {
			return syscall.EIO
		}
		metaAttr(unavailableMeta(n.name), &out.Attr)
		return 0
	}
	if remote {
		metaAttr(meta, &out.Attr)
		return 0
	}
	return syscall.ENOENT
}

func (n *fileNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	r := n.root
	r.gate.RLock()
	defer r.gate.RUnlock()
	local, err := r.localFile(n.name)
	if err != nil {
		return nil, 0, fs.ToErrno(err)
	}
	if local == nil {
		meta, remote, err := r.lookup(ctx, n.name)
		if err != nil {
			return nil, 0, syscall.EIO
		}
		if !remote {
			return nil, 0, syscall.ENOENT
		}
		if err := r.restoreFile(ctx, meta.Name); err != nil {
			return nil, 0, syscall.EIO
		}
	}
	fd, err := syscall.Open(filepath.Join(r.backing, n.name), int(flags)|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, 0, fs.ToErrno(err)
	}
	return fs.NewLoopbackFile(fd), 0, 0
}

func (r *Root) restoreFile(ctx context.Context, name string) error {
	meta, remote, err := r.lookup(ctx, name)
	if err != nil {
		return err
	}
	if !remote {
		return nil
	}
	r.mu.Lock()
	lock := r.restore[meta.Region]
	if lock == nil {
		lock = &sync.Mutex{}
		r.restore[meta.Region] = lock
	}
	r.mu.Unlock()
	lock.Lock()
	defer lock.Unlock()
	if _, remote, err := r.lookup(ctx, name); err != nil {
		return err
	} else if !remote {
		return nil
	}
	if err := r.catalog.Restore(ctx, meta.Region); err != nil {
		return err
	}
	if _, remote, err := r.lookup(ctx, name); err != nil {
		return err
	} else if remote {
		return errors.New("restore completed but the durable marker remains")
	}
	local, err := r.localFile(name)
	if err != nil {
		return err
	}
	if local == nil {
		return errors.New("restore completed without installing the requested file")
	}
	return nil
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
