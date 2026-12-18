//go:build linux

package tierexport

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"golang.org/x/sys/unix"
)

type LocalFile struct {
	Dimension string    `json:"dimension"`
	Path      string    `json:"path"`
	Bytes     int64     `json:"bytes"`
	SHA256    string    `json:"sha256"`
	Mode      uint32    `json:"mode"`
	ModTime   time.Time `json:"mod_time"`
}

type LocalManifest struct {
	Version int         `json:"version"`
	Files   []LocalFile `json:"files"`
}

var components = []string{"region", "entities", "poi"}

func dimensionDirectory(dimension string) string {
	switch dimension {
	case "nether":
		return "DIM-1"
	case "end":
		return "DIM1"
	default:
		return ""
	}
}

func worldDirectory(visible, dimension string) string {
	if dimensionDirectory(dimension) != "" {
		return filepath.Dir(visible)
	}
	return visible
}

// CaptureLocal adds the three offline worlds to an exported remote overlay.
// The caller must hold the same writer barriers used for Plan and Export.
// An error leaves the partial output unpublished.
func CaptureLocal(ctx context.Context, backing, visible map[string]string, output string, reserve uint64) error {
	if err := privateDirectory(output); err != nil {
		return err
	}
	if reserve == 0 {
		return errors.New("a disk reserve is required")
	}
	if err := validateLocal(ctx, backing, visible, output); err != nil {
		return err
	}

	manifest := LocalManifest{Version: 1, Files: []LocalFile{}}
	err := walkLocal(ctx, backing, visible, func(dim, rel, source string, entry os.DirEntry) error {
		dest := filepath.Join(output, dim, rel)
		if entry.IsDir() {
			return os.MkdirAll(dest, 0700)
		}
		if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
			return err
		}
		record, err := captureFile(ctx, source, dest, reserve)
		if err != nil {
			return fmt.Errorf("capture %s: %w", rel, err)
		}
		record.Dimension, record.Path = dim, filepath.ToSlash(rel)
		manifest.Files = append(manifest.Files, record)
		return syncDir(filepath.Dir(dest))
	})
	if err != nil {
		return err
	}
	sort.Slice(manifest.Files, func(i, j int) bool {
		a, b := manifest.Files[i], manifest.Files[j]
		if a.Dimension != b.Dimension {
			return a.Dimension < b.Dimension
		}
		return a.Path < b.Path
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	return writeFile(filepath.Join(output, "local-manifest.json"), append(data, '\n'), 0600)
}

// walkLocal visits the same files for capacity planning and capture.
func walkLocal(ctx context.Context, backing, visible map[string]string, visit func(string, string, string, os.DirEntry) error) error {
	for _, dim := range dimensions {
		walk := func(root, prefix string, metadata bool) error {
			return filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				if entry.Type()&os.ModeSymlink != 0 {
					return errors.New("world contains a symlink")
				}
				rel, err := filepath.Rel(root, path)
				if err != nil {
					return err
				}
				if rel == "." {
					if metadata {
						return nil
					}
					return visit(dim, prefix, path, entry)
				}
				if entry.Name() == ".world-tier" {
					return filepath.SkipDir
				}
				if metadata {
					for _, component := range components {
						if rel == filepath.Join(dimensionDirectory(dim), component) {
							return filepath.SkipDir
						}
					}
				}
				if metadata && entry.Name() == "session.lock" && !entry.IsDir() {
					return nil
				}
				if !entry.IsDir() && !entry.Type().IsRegular() {
					return errors.New("world contains a non-regular file")
				}
				return visit(dim, filepath.Join(prefix, rel), path, entry)
			})
		}
		if err := walk(worldDirectory(visible[dim], dim), "", true); err != nil {
			return err
		}
		for _, component := range components {
			if err := walk(filepath.Join(backing[dim], component), filepath.Join(dimensionDirectory(dim), component), false); err != nil {
				return err
			}
		}
	}
	return nil
}

// CheckSnapshotSpace rejects an undersized destination before any data is copied.
// The estimate includes one recall stage, file allocation and manifest overhead.
func CheckSnapshotSpace(ctx context.Context, db Index, plan []index.Region, backing, visible map[string]string, parent string, reserve uint64) (int64, error) {
	if reserve == 0 {
		return 0, errors.New("a disk reserve is required")
	}
	if err := validateLocal(ctx, backing, visible, parent); err != nil {
		return 0, err
	}
	total := int64(1 << 20)
	add := func(size int64) error {
		if size < 0 || total > math.MaxInt64-size {
			return errors.New("snapshot size overflows")
		}
		total += size
		return nil
	}
	if err := walkLocal(ctx, backing, visible, func(_, _, _ string, entry os.DirEntry) error {
		if entry.IsDir() {
			return add(8192)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if err := add(info.Size()); err != nil {
			return err
		}
		return add(32768)
	}); err != nil {
		return 0, err
	}
	var maxStage int64
	for _, region := range plan {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		files, err := db.Manifest(region.Key)
		if err != nil {
			return 0, err
		}
		stage, err := localspace.StageSize(region.RawBytes, len(files))
		if err != nil {
			return 0, err
		}
		if stage > maxStage {
			maxStage = stage
		}
		for _, size := range []int64{region.RawBytes, int64(len(files)) * 32768, 4 * 8192} {
			if err := add(size); err != nil {
				return 0, err
			}
		}
	}
	if err := add(maxStage); err != nil {
		return 0, err
	}
	return total, requireFileSpace(parent, reserve, total)
}

func validateLocal(ctx context.Context, backing, visible map[string]string, output string) error {
	if len(backing) != 3 || len(visible) != 3 {
		return errors.New("three world roots are required")
	}
	var roots []string
	var worlds []string
	for _, dim := range dimensions {
		if component := dimensionDirectory(dim); component != "" && filepath.Base(visible[dim]) != component {
			return errors.New("Nether and End visible roots must be their Paper dimension directories")
		}
		world := worldDirectory(visible[dim], dim)
		if world == "/" || !filepath.IsAbs(world) || filepath.Clean(world) != world {
			return errors.New("world directories must be clean absolute paths")
		}
		for _, other := range worlds {
			if world == other || strings.HasPrefix(world, other+"/") || strings.HasPrefix(other, world+"/") {
				return errors.New("world directories must be disjoint")
			}
		}
		for _, root := range roots {
			if root != visible[dim] && (root == world || strings.HasPrefix(root, world+"/") || strings.HasPrefix(world, root+"/")) {
				return errors.New("world directories must be disjoint from other roots")
			}
		}
		if output == world || strings.HasPrefix(output, world+"/") || strings.HasPrefix(world, output+"/") {
			return errors.New("world directories and output must be disjoint")
		}
		worlds = append(worlds, world)
		for _, root := range []string{backing[dim], visible[dim]} {
			resolved, err := filepath.EvalSymlinks(root)
			info, statErr := os.Lstat(root)
			if !filepath.IsAbs(root) || filepath.Clean(root) != root || err != nil || resolved != root ||
				statErr != nil || !info.IsDir() {
				return errors.New("world roots must be real absolute directories")
			}
			var fs unix.Statfs_t
			if err := unix.Statfs(root, &fs); err != nil || fs.Type == unix.FUSE_SUPER_MAGIC {
				return errors.New("world roots must be local non-FUSE directories")
			}
			if root == backing[dim] && (root == world || strings.HasPrefix(root, world+"/") || strings.HasPrefix(world, root+"/")) {
				return errors.New("backing and world directories must be disjoint")
			}
			for _, other := range append(roots, output) {
				if root == other || strings.HasPrefix(root, other+"/") || strings.HasPrefix(other, root+"/") {
					return errors.New("world roots and output must be disjoint")
				}
			}
			roots = append(roots, root)
		}
	}
	for _, world := range worlds {
		for _, dim := range dimensions {
			root := backing[dim]
			if root == world || strings.HasPrefix(root, world+"/") || strings.HasPrefix(world, root+"/") {
				return errors.New("backing and world directories must be disjoint")
			}
		}
	}
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	allRoots := make(map[string]string, len(roots))
	for i, root := range roots {
		allRoots[fmt.Sprint(i)] = root
	}
	for _, dim := range dimensions {
		allRoots[dim] = worldDirectory(visible[dim], dim)
	}
	if err := checkMounts(string(mounts), allRoots); err != nil {
		return err
	}
	for _, world := range worlds {
		if err := CheckLegacyTierState(ctx, world); err != nil {
			return err
		}
	}
	for _, dim := range dimensions {
		if err := CheckLegacyTierState(ctx, backing[dim]); err != nil {
			return err
		}
		level, err := os.Lstat(filepath.Join(worldDirectory(visible[dim], dim), "level.dat"))
		if err != nil || !level.Mode().IsRegular() {
			return errors.New("each visible world must contain a regular level.dat")
		}
		entries, err := os.ReadDir(backing[dim])
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if !entry.IsDir() || (entry.Name() != "region" && entry.Name() != "entities" && entry.Name() != "poi") {
				return errors.New("backing root contains unaccounted world data")
			}
		}
		for _, component := range components {
			entries, err := os.ReadDir(filepath.Join(visible[dim], component))
			if err != nil || len(entries) != 0 {
				return errors.New("visible world components must be empty offline placeholders")
			}
		}
	}

	return nil
}

func captureFile(ctx context.Context, source, dest string, reserve uint64) (record LocalFile, err error) {
	fd, err := unix.Open(source, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return record, err
	}
	in := os.NewFile(uintptr(fd), source)
	defer in.Close()
	var before, after, named unix.Stat_t
	if err := unix.Fstat(fd, &before); err != nil || before.Mode&unix.S_IFMT != unix.S_IFREG ||
		before.Size < 0 || before.Nlink != 1 {
		return record, errors.New("source is not a single-link regular file")
	}
	if err := requireFileSpace(filepath.Dir(dest), reserve, before.Size); err != nil {
		return record, err
	}
	out, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return record, err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	hash := sha256.New()
	buf := make([]byte, 128<<10)
	var count int64
	for {
		if err := ctx.Err(); err != nil {
			return record, err
		}
		n, readErr := in.Read(buf)
		if n > 0 {
			count += int64(n)
			if count > before.Size {
				return record, errors.New("source grew during capture")
			}
			if _, err := io.MultiWriter(out, hash).Write(buf[:n]); err != nil {
				return record, err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return record, readErr
		}
	}
	if err := unix.Fstat(fd, &after); err != nil {
		return record, err
	}
	if err := unix.Lstat(source, &named); err != nil {
		return record, err
	}
	if count != before.Size || before.Dev != after.Dev || before.Ino != after.Ino ||
		before.Size != after.Size || before.Mtim != after.Mtim || before.Ctim != after.Ctim ||
		after.Dev != named.Dev || after.Ino != named.Ino {
		return record, errors.New("source changed during capture")
	}
	mode := os.FileMode(before.Mode & 0777)
	modified := time.Unix(before.Mtim.Sec, before.Mtim.Nsec).UTC()
	if err := out.Chmod(mode); err != nil {
		return record, err
	}
	if err := os.Chtimes(dest, modified, modified); err != nil {
		return record, err
	}
	if err := out.Sync(); err != nil {
		return record, err
	}
	return LocalFile{Bytes: count, SHA256: hex.EncodeToString(hash.Sum(nil)), Mode: uint32(mode), ModTime: modified}, nil
}

func requireFileSpace(path string, reserve uint64, size int64) error {
	if size < 0 {
		return errors.New("negative file size")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(path, &fs); err != nil {
		return err
	}
	if fs.Bsize <= 0 || fs.Bavail > ^uint64(0)/uint64(fs.Bsize) {
		return errors.New("invalid filesystem free space")
	}
	free := fs.Bavail * uint64(fs.Bsize)
	const overhead = uint64(1 << 20)
	if free < reserve || free-reserve < overhead || free-reserve-overhead < uint64(size) {
		return errors.New("disk reserve blocks local capture")
	}
	return nil
}

// VerifySnapshot independently reads every exported file and rejects missing,
// unexpected, duplicated or changed entries before publication.
func VerifySnapshot(ctx context.Context, output string) error {
	if err := privateDirectory(output); err != nil {
		return err
	}
	read := func(name string, target any) error {
		path := filepath.Join(output, name)
		fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		file := os.NewFile(uintptr(fd), path)
		info, err := file.Stat()
		if err != nil || !info.Mode().IsRegular() {
			file.Close()
			return errors.New("snapshot manifest is not a regular file")
		}
		defer file.Close()
		decoder := json.NewDecoder(file)
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(target); err != nil {
			return err
		}
		if err := decoder.Decode(&struct{}{}); err != io.EOF {
			return errors.New("manifest has trailing data")
		}
		return nil
	}
	var remote Manifest
	var local LocalManifest
	if err := read("manifest.json", &remote); err != nil {
		return err
	}
	if err := read("local-manifest.json", &local); err != nil {
		return err
	}
	expected, err := snapshotFiles(remote, local)
	if err != nil {
		return err
	}
	err = filepath.WalkDir(output, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return errors.New("snapshot contains a symlink")
		}
		if entry.IsDir() || path == filepath.Join(output, "manifest.json") || path == filepath.Join(output, "local-manifest.json") {
			return nil
		}
		relative, err := filepath.Rel(output, path)
		if err != nil {
			return err
		}
		want, ok := expected[relative]
		if !ok || !entry.Type().IsRegular() {
			return fmt.Errorf("snapshot contains an unexpected file %s", relative)
		}
		fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		file := os.NewFile(uintptr(fd), path)
		defer file.Close()
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
			st.Size != want.size || uint32(st.Mode&0777) != want.mode ||
			!time.Unix(st.Mtim.Sec, st.Mtim.Nsec).Equal(want.modified) {
			return fmt.Errorf("snapshot metadata differs for %s", relative)
		}
		hash := sha256.New()
		buf := make([]byte, 128<<10)
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			n, readErr := file.Read(buf)
			if n > 0 {
				_, _ = hash.Write(buf[:n])
			}
			if readErr == io.EOF {
				break
			}
			if readErr != nil {
				return readErr
			}
		}
		if hex.EncodeToString(hash.Sum(nil)) != want.hash {
			return fmt.Errorf("snapshot checksum differs for %s", relative)
		}
		delete(expected, relative)
		return nil
	})
	if err != nil {
		return err
	}
	if len(expected) != 0 {
		return errors.New("snapshot is missing files")
	}
	return nil
}

type expectedFile struct {
	size     int64
	hash     string
	mode     uint32
	modified time.Time
}

func snapshotFiles(remote Manifest, local LocalManifest) (map[string]expectedFile, error) {
	if remote.Version != 1 || local.Version != 1 {
		return nil, errors.New("unsupported snapshot manifest")
	}
	expected := make(map[string]expectedFile)
	add := func(dim, relative string, value expectedFile) error {
		if (dim != "overworld" && dim != "nether" && dim != "end") ||
			!filepath.IsLocal(relative) || filepath.Clean(relative) != relative || relative == "." ||
			strings.Contains(relative, "\\") || value.size < 0 || value.mode&^0777 != 0 ||
			len(value.hash) != 64 || value.modified.IsZero() {
			return errors.New("invalid snapshot file entry")
		}
		path := filepath.Join(dim, relative)
		if _, exists := expected[path]; exists {
			return errors.New("duplicate snapshot file")
		}
		expected[path] = value
		return nil
	}
	for _, f := range local.Files {
		if err := add(f.Dimension, f.Path, expectedFile{f.Bytes, f.SHA256, f.Mode, f.ModTime}); err != nil {
			return nil, err
		}
	}
	for _, region := range remote.Records {
		key := index.Key{Dimension: region.Dimension, RegionX: region.RegionX, RegionZ: region.RegionZ}
		files := make([]index.BundleFile, 0, len(region.Files))
		for _, f := range region.Files {
			files = append(files, index.BundleFile{Component: f.Component, Filename: f.Filename, RawBytes: f.RawBytes,
				SHA256: f.SHA256, Mode: f.Mode, ModTime: f.ModTime})
			if err := add(region.Dimension, filepath.Join(dimensionDirectory(region.Dimension), f.Component, f.Filename),
				expectedFile{f.RawBytes, f.SHA256, f.Mode, f.ModTime}); err != nil {
				return nil, err
			}
		}
		if _, hash, err := index.CheckBundleManifest(key, files); err != nil || hash != region.Hash {
			return nil, errors.New("invalid remote bundle in snapshot manifest")
		}
	}
	for _, dim := range dimensions {
		if _, ok := expected[filepath.Join(dim, "level.dat")]; !ok {
			return nil, errors.New("snapshot is missing world metadata")
		}
	}
	return expected, nil
}
