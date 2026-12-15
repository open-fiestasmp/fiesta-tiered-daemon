package regionfs

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

type fileIdentity struct {
	dev uint64
	ino uint64
}

// OpenFiles reports backing paths with live FUSE handles. Call it while the
// eviction gate is held, so no new handles or renames can race the check.
func (r *Root) OpenFiles(names []string) ([]string, error) {
	r.handleMu.Lock()
	defer r.handleMu.Unlock()
	var open []string
	for _, name := range names {
		if filepath.Base(name) != name || !validName(name) {
			return nil, errors.New("invalid FUSE file name")
		}
		r.mu.Lock()
		failed := r.accessFailed[regionLockKey(name)]
		r.mu.Unlock()
		if failed {
			return nil, errors.New("region access time could not be recorded")
		}
		path := filepath.Join(r.backing, name)
		if r.handleNames[name] > 0 {
			open = append(open, path)
			continue
		}
		var st unix.Stat_t
		if err := unix.Lstat(path, &st); errors.Is(err, unix.ENOENT) {
			continue
		} else if err != nil {
			return nil, fmt.Errorf("inspect backing file: %w", err)
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG {
			return nil, errors.New("backing file is not regular")
		}
		if r.handles[fileIdentity{uint64(st.Dev), st.Ino}] > 0 {
			open = append(open, path)
		}
	}
	return open, nil
}

func (r *Root) trackFile(fd int, name string) (fs.FileHandle, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	id := fileIdentity{uint64(st.Dev), st.Ino}
	r.handleMu.Lock()
	r.handles[id]++
	r.handleNames[name]++
	r.handleMu.Unlock()
	return &trackedFile{root: r, id: id, name: name, file: fs.NewLoopbackFile(fd)}, nil
}

type trackedFile struct {
	root *Root
	id   fileIdentity
	name string
	file fs.FileHandle
	once sync.Once
	err  syscall.Errno
}

func (f *trackedFile) Release(ctx context.Context) syscall.Errno {
	f.once.Do(func() {
		// Keep the handle visible to eviction until the final access time is
		// durable. A failed update blocks eviction of this region.
		f.root.gate.RLock()
		defer f.root.gate.RUnlock()
		if err := f.root.recordAccess(context.Background(), f.name); err != nil {
			f.err = syscall.EIO
		}
		if errno := f.file.(fs.FileReleaser).Release(ctx); errno != 0 {
			f.err = errno
		}
		f.root.handleMu.Lock()
		if f.root.handleNames[f.name] <= 1 {
			delete(f.root.handleNames, f.name)
		} else {
			f.root.handleNames[f.name]--
		}
		if f.root.handles[f.id] <= 1 {
			delete(f.root.handles, f.id)
		} else {
			f.root.handles[f.id]--
		}
		f.root.handleMu.Unlock()
	})
	return f.err
}

func (f *trackedFile) Read(ctx context.Context, buf []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	return f.file.(fs.FileReader).Read(ctx, buf, off)
}
func (f *trackedFile) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	return f.file.(fs.FileWriter).Write(ctx, data, off)
}
func (f *trackedFile) Getattr(ctx context.Context, out *fuse.AttrOut) syscall.Errno {
	return f.file.(fs.FileGetattrer).Getattr(ctx, out)
}
func (f *trackedFile) Setattr(ctx context.Context, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	return f.file.(fs.FileSetattrer).Setattr(ctx, in, out)
}
func (f *trackedFile) Flush(ctx context.Context) syscall.Errno {
	return f.file.(fs.FileFlusher).Flush(ctx)
}
func (f *trackedFile) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	return f.file.(fs.FileFsyncer).Fsync(ctx, flags)
}
func (f *trackedFile) Lseek(ctx context.Context, off uint64, whence uint32) (uint64, syscall.Errno) {
	return f.file.(fs.FileLseeker).Lseek(ctx, off, whence)
}
func (f *trackedFile) Allocate(ctx context.Context, off, size uint64, mode uint32) syscall.Errno {
	return f.file.(fs.FileAllocater).Allocate(ctx, off, size, mode)
}
func (f *trackedFile) Getlk(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32, out *fuse.FileLock) syscall.Errno {
	return f.file.(fs.FileGetlker).Getlk(ctx, owner, lk, flags, out)
}
func (f *trackedFile) Setlk(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno {
	return f.file.(fs.FileSetlker).Setlk(ctx, owner, lk, flags)
}
func (f *trackedFile) Setlkw(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno {
	return f.file.(fs.FileSetlkwer).Setlkw(ctx, owner, lk, flags)
}
