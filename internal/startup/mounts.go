//go:build linux

package startup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
	"golang.org/x/sys/unix"
)

type MountSpec struct {
	Path string
	Root *regionfs.Root
}

type mounted interface{ Unmount() error }

// MountSet retains the lifecycle lease until every mounted filesystem has
// been unmounted. If Close fails, keep the set and retry after resolving the
// cause. A failed StartMounts can also return a non-nil set for cleanup.
type MountSet struct {
	mu     sync.Mutex
	lease  io.Closer
	active []mounted
}

// StartMounts mounts only empty, disjoint directories. The caller must own
// the lifecycle lock and exclude all other world writers before calling it.
func StartMounts(ctx context.Context, owner *Owner, specs []MountSpec) (*MountSet, error) {
	return startMounts(ctx, owner, specs, func(path string, root *regionfs.Root) (mounted, error) {
		server, err := regionfs.Mount(path, root)
		if server == nil {
			return nil, err
		}
		return server, err
	})
}

func startMounts(ctx context.Context, owner *Owner, specs []MountSpec, mount func(string, *regionfs.Root) (mounted, error)) (*MountSet, error) {
	if len(specs) == 0 || mount == nil {
		return nil, errors.New("mount specifications are required")
	}
	lease, err := owner.Hold()
	if err != nil {
		return nil, err
	}
	set := &MountSet{lease: lease}
	fail := func(cause error) (*MountSet, error) {
		if err := set.Close(); err != nil {
			return set, errors.Join(cause, err)
		}
		return nil, cause
	}
	ordered := append([]MountSpec(nil), specs...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Path < ordered[j].Path })
	var paths []string
	for _, spec := range ordered {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		if spec.Root == nil {
			return fail(errors.New("mount root is required"))
		}
		if err := spec.Root.VerifyBacking(); err != nil {
			return fail(err)
		}
		for _, path := range []string{spec.Path, spec.Root.BackingDirectory()} {
			if !filepath.IsAbs(path) || path == "/" || filepath.Clean(path) != path {
				return fail(errors.New("mount and backing paths must be clean absolute directories"))
			}
			resolved, err := filepath.EvalSymlinks(path)
			if err != nil || resolved != path {
				return fail(fmt.Errorf("unsafe mount or backing path %s", path))
			}
			info, err := os.Lstat(path)
			var fs unix.Statfs_t
			if err != nil || !info.IsDir() || unix.Statfs(path, &fs) != nil || fs.Type == unix.FUSE_SUPER_MAGIC {
				return fail(fmt.Errorf("path must be a local directory without a FUSE mount: %s", path))
			}
			for _, other := range paths {
				if path == other || strings.HasPrefix(path, other+"/") || strings.HasPrefix(other, path+"/") {
					return fail(fmt.Errorf("overlapping mount or backing paths %s and %s", path, other))
				}
			}
			paths = append(paths, path)
		}
		entries, err := os.ReadDir(spec.Path)
		if err != nil || len(entries) != 0 {
			return fail(fmt.Errorf("mount point must be an empty directory: %s", spec.Path))
		}
	}
	for _, spec := range ordered {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		if err := owner.Verify(); err != nil {
			return fail(err)
		}
		server, err := mount(spec.Path, spec.Root)
		if server != nil {
			set.active = append(set.active, server)
		}
		if err != nil || server == nil {
			return fail(errors.Join(errors.New("mount failed"), err))
		}
	}
	return set, nil
}

func (s *MountSet) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	remaining := make([]mounted, 0, len(s.active))
	for i := len(s.active) - 1; i >= 0; i-- {
		if err := s.active[i].Unmount(); err != nil {
			errs = append(errs, fmt.Errorf("unmount filesystem: %w", err))
			remaining = append(remaining, s.active[i])
		}
	}
	// Preserve mount order for subsequent reverse-order retries.
	for i, j := 0, len(remaining)-1; i < j; i, j = i+1, j-1 {
		remaining[i], remaining[j] = remaining[j], remaining[i]
	}
	s.active = remaining
	if len(remaining) == 0 && s.lease != nil {
		errs = append(errs, s.lease.Close())
		s.lease = nil
	}
	return errors.Join(errs...)
}
