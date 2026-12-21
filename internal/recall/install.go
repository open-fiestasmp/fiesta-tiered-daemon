//go:build linux

package recall

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"golang.org/x/sys/unix"
)

type installer struct {
	key           index.Key
	files         []index.BundleFile
	target, stage map[string]*os.File
	owners        map[string]unix.Stat_t
}

func validRoot(path string) bool {
	return filepath.IsAbs(path) && path != "/" && filepath.Clean(path) == path
}

func openInstaller(root, stage string, key index.Key, files []index.BundleFile) (_ *installer, err error) {
	i := &installer{key: key, files: files, target: make(map[string]*os.File), stage: make(map[string]*os.File), owners: make(map[string]unix.Stat_t)}
	defer func() {
		if err != nil {
			i.Close()
		}
	}()
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil || resolved != root {
		return nil, errors.New("dimension root must not traverse symlinks")
	}
	rootFD, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	defer unix.Close(rootFD)
	// The stage is a pinned /proc/self/fd path supplied by the ledger.
	stageFD, err := unix.Open(stage, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	defer unix.Close(stageFD)
	var rootStat, stageStat unix.Stat_t
	if unix.Fstat(rootFD, &rootStat) != nil || unix.Fstat(stageFD, &stageStat) != nil || rootStat.Dev != stageStat.Dev {
		return nil, errors.New("recall stage and dimension must share a filesystem")
	}
	seen := make(map[string]bool)
	for _, f := range files {
		if f.Component != "region" && f.Component != "entities" && f.Component != "poi" {
			return nil, errors.New("invalid recall component")
		}
		member, err := bundle.IsRegionMember(f.Filename, key)
		id := f.Component + "/" + f.Filename
		if err != nil || !member || seen[id] {
			return nil, errors.New("invalid or duplicate recall member")
		}
		seen[id] = true
	}
	if !seen["region/"+fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ)] {
		return nil, errors.New("recall manifest lacks terrain")
	}
	for _, component := range []string{"region", "entities", "poi"} {
		fd, err := unix.Openat(rootFD, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return nil, fmt.Errorf("open target %s: %w", component, err)
		}
		i.target[component] = os.NewFile(uintptr(fd), component)
		var st unix.Stat_t
		if unix.Fstat(fd, &st) != nil || st.Dev != rootStat.Dev {
			return nil, errors.New("target component is on another filesystem")
		}
		i.owners[component] = st
		var needed bool
		for _, f := range files {
			needed = needed || f.Component == component
		}
		if needed {
			fd, err = unix.Openat(stageFD, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			if err != nil {
				return nil, fmt.Errorf("open staged %s: %w", component, err)
			}
			i.stage[component] = os.NewFile(uintptr(fd), component)
		}
	}
	return i, nil
}

func (i *installer) Close() {
	for _, dirs := range []map[string]*os.File{i.target, i.stage} {
		for _, dir := range dirs {
			_ = dir.Close()
		}
	}
}

func (i *installer) Install(ctx context.Context) error {
	wanted := make(map[string]bool, len(i.files))
	for _, f := range i.files {
		wanted[f.Component+"/"+f.Filename] = true
	}
	// Reject unexpected local members before linking anything.
	for component, dir := range i.target {
		entries, err := dir.ReadDir(-1)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			member, err := bundle.IsRegionMember(entry.Name(), i.key)
			if err != nil {
				return err
			}
			if member && !wanted[component+"/"+entry.Name()] {
				return fmt.Errorf("unexpected local member %s/%s", component, entry.Name())
			}
		}
	}
	// Verify and sync every staged member before modifying the world.
	for _, f := range i.files {
		if err := ctx.Err(); err != nil {
			return err
		}
		owner := i.owners[f.Component]
		if err := verifyMember(ctx, i.stage[f.Component], f, &owner, true); err != nil {
			return fmt.Errorf("verify stage %s/%s: %w", f.Component, f.Filename, err)
		}
		if err := verifyMember(ctx, i.target[f.Component], f, &owner, false); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("existing target %s/%s: %w", f.Component, f.Filename, err)
		}
	}
	for _, f := range i.files {
		if err := ctx.Err(); err != nil {
			return err
		}
		dst, src := int(i.target[f.Component].Fd()), int(i.stage[f.Component].Fd())
		err := unix.Linkat(src, f.Filename, dst, f.Filename, 0)
		if errors.Is(err, unix.EEXIST) {
			// An interrupted earlier install may already have this exact file.
			owner := i.owners[f.Component]
			if err := verifyMember(ctx, i.target[f.Component], f, &owner, false); err != nil {
				return err
			}
		} else if err != nil {
			return fmt.Errorf("link %s/%s: %w", f.Component, f.Filename, err)
		}
		if err := unix.Fsync(dst); err != nil {
			return err
		}
	}
	for _, f := range i.files {
		owner := i.owners[f.Component]
		if err := verifyMember(ctx, i.target[f.Component], f, &owner, false); err != nil {
			return fmt.Errorf("verify installed %s/%s: %w", f.Component, f.Filename, err)
		}
	}
	return nil
}

func verifyMember(ctx context.Context, dir *os.File, expected index.BundleFile, owner *unix.Stat_t, prepare bool) error {
	if dir == nil {
		return errors.New("component directory is missing")
	}
	fd, err := unix.Openat(int(dir.Fd()), expected.Filename, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), expected.Filename)
	defer file.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size != expected.RawBytes {
		return errors.New("member type or size differs")
	}
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := file.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	if hex.EncodeToString(h.Sum(nil)) != strings.ToLower(expected.SHA256) {
		return errors.New("member hash differs")
	}
	if prepare {
		// The world component directory defines the owner used by Paper.
		if (st.Uid != owner.Uid || st.Gid != owner.Gid) && unix.Fchown(fd, int(owner.Uid), int(owner.Gid)) != nil {
			return errors.New("cannot set world file ownership")
		}
		if err := file.Chmod(os.FileMode(expected.Mode & 0777)); err != nil {
			return err
		}
		// Use the open descriptor so a path replacement cannot redirect metadata.
		if err := os.Chtimes("/proc/self/fd/"+strconv.Itoa(fd), expected.ModTime, expected.ModTime); err != nil {
			return err
		}
		if err := file.Sync(); err != nil {
			return err
		}
	}
	var after unix.Stat_t
	if err := unix.Fstat(fd, &after); err != nil {
		return err
	}
	if after.Mode&0777 != expected.Mode&0777 || after.Mtim.Sec != expected.ModTime.Unix() ||
		after.Mtim.Nsec != int64(expected.ModTime.Nanosecond()) || after.Uid != owner.Uid || after.Gid != owner.Gid {
		return errors.New("member ownership, mode or timestamp differs")
	}
	if !prepare && (st.Dev != after.Dev || st.Ino != after.Ino || st.Size != after.Size || st.Mtim != after.Mtim || st.Ctim != after.Ctim) {
		return errors.New("member changed during verification")
	}
	return nil
}
