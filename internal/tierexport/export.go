// Package tierexport copies verified remote-only bundles without recalling them
// into the world. The caller must hold the offline writer and lifecycle gates.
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
	"regexp"
	"sort"
	"strings"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/objectstore"
	"golang.org/x/sys/unix"
)

type Index interface {
	RemoteRegions(string) ([]index.Region, error)
	Manifest(index.Key) ([]index.BundleFile, error)
	InFlightMoves() ([]index.Region, error)
	Retirements() ([]index.Retirement, error)
	LocalRegions(string) ([]index.Region, error)
	Get(index.Key) (index.Region, error)
}

type Fetcher interface {
	Fetch(context.Context, index.Key, string, string, *localspace.Ledger) (objectstore.Prepared, error)
}

type Record struct {
	Dimension string             `json:"dimension"`
	RegionX   int64              `json:"region_x"`
	RegionZ   int64              `json:"region_z"`
	Hash      string             `json:"bundle_sha256"`
	Files     []objectstore.File `json:"files"`
}

type Manifest struct {
	Version int      `json:"version"`
	Records []Record `json:"regions"`
}

var dimensions = []string{"overworld", "nether", "end"}

// Plan rejects transitional or inconsistent state before fetching any data.
func Plan(ctx context.Context, db Index, roots map[string]string) ([]index.Region, error) {
	pending, err := db.InFlightMoves()
	if err != nil || len(pending) != 0 {
		return nil, errors.Join(errors.New("unresolved transfers prevent export"), err)
	}
	retiring, err := db.Retirements()
	if err != nil || len(retiring) != 0 {
		return nil, errors.Join(errors.New("pending retirements prevent export"), err)
	}
	if len(roots) != len(dimensions) {
		return nil, errors.New("all three backing roots are required")
	}
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	if err := checkMounts(string(mounts), roots); err != nil {
		return nil, err
	}
	var regions []index.Region
	for _, dim := range dimensions {
		if err := CheckLegacyTierState(ctx, roots[dim]); err != nil {
			return nil, err
		}
		inventory, err := bundle.Discover(ctx, roots[dim], dim)
		if err != nil {
			return nil, err
		}
		present := make(map[index.Key]bool)
		for _, key := range inventory.Keys() {
			present[key] = true
			r, err := db.Get(key)
			if errors.Is(err, index.ErrNotFound) {
				continue
			}
			if err != nil || r.Tier != index.India || r.State != index.Active || r.RemoteReady || r.PendingReady {
				return nil, errors.New("local region conflicts with the index")
			}
		}
		local, err := db.LocalRegions(dim)
		if err != nil {
			return nil, err
		}
		for _, region := range local {
			if !present[region.Key] {
				return nil, errors.New("indexed local region is missing")
			}
		}
		items, err := db.RemoteRegions(dim)
		if err != nil {
			return nil, err
		}
		seen := make(map[index.Key]bool)
		for _, region := range items {
			if region.Dimension != dim || region.Tier != index.USA || region.State != index.Warm ||
				!region.RemoteReady || region.PendingReady || region.SHA256 == "" ||
				region.SHA256 != region.StoredSHA256 || present[region.Key] || seen[region.Key] ||
				region.Filename != fmt.Sprintf("r.%d.%d.mca", region.RegionX, region.RegionZ) {
				return nil, errors.New("region is not in a stable remote-only state")
			}
			seen[region.Key] = true
			files, err := db.Manifest(region.Key)
			if err != nil {
				return nil, err
			}
			size, hash, err := index.CheckBundleManifest(region.Key, files)
			if err != nil || size != region.RawBytes || hash != region.SHA256 {
				return nil, errors.Join(errors.New("indexed region manifest differs"), err)
			}
			regions = append(regions, region)
		}
	}
	return regions, nil
}

// A mounted subtree can hide backing data from a directory inventory.
func checkMounts(mountinfo string, roots map[string]string) error {
	decode := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, "\\")
	for _, line := range strings.Split(strings.TrimSpace(mountinfo), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 10 || !strings.Contains(line, " - ") {
			return errors.New("invalid mount table")
		}
		mount := decode.Replace(fields[4])
		for _, root := range roots {
			if mount == root || strings.HasPrefix(mount, root+"/") {
				return errors.New("backing root contains a mount")
			}
		}
	}
	return nil
}

var accessMarker = regexp.MustCompile(`^r\.-?[0-9]+\.-?[0-9]+\.touch$`)
var paperLease = regexp.MustCompile(`^r\.-?[0-9]+\.-?[0-9]+\.lock$`)

// CheckLegacyTierState rejects legacy remote markers that the daemon index
// cannot account for. Access markers and empty Paper lease files may remain.
func CheckLegacyTierState(ctx context.Context, root string) error {
	return filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return errors.New("world contains a symlink")
		}
		if entry.Name() != ".world-tier" {
			return nil
		}
		if !entry.IsDir() {
			return errors.New("invalid legacy tier state")
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			return err
		}
		for _, item := range entries {
			var pattern *regexp.Regexp
			switch item.Name() {
			case "access":
				pattern = accessMarker
			case "paper-leases":
				pattern = paperLease
			default:
				return errors.New("legacy remote tier state requires a separate export")
			}
			if !item.IsDir() || item.Type()&os.ModeSymlink != 0 {
				return errors.New("invalid legacy tier directory")
			}
			directory := filepath.Join(path, item.Name())
			markers, err := os.ReadDir(directory)
			if err != nil {
				return err
			}
			for _, marker := range markers {
				if !marker.Type().IsRegular() || !pattern.MatchString(marker.Name()) {
					return errors.New("invalid legacy tier marker")
				}
				if item.Name() == "paper-leases" {
					var st unix.Stat_t
					if err := unix.Lstat(filepath.Join(directory, marker.Name()), &st); err != nil ||
						st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Size != 0 {
						return errors.New("invalid Paper lease file")
					}
				}
			}
		}
		return filepath.SkipDir
	})
}

// Export writes verified bundles into an existing private, empty directory.
// A manifest is published only after every bundle has been copied and synced.
func Export(ctx context.Context, regions []index.Region, source Fetcher, ledger *localspace.Ledger, stage, output string) error {
	return export(ctx, regions, source, ledger, stage, output, false)
}

// ExportSnapshot places remote members in the Paper world directory layout.
func ExportSnapshot(ctx context.Context, regions []index.Region, source Fetcher, ledger *localspace.Ledger, stage, output string) error {
	return export(ctx, regions, source, ledger, stage, output, true)
}

func export(ctx context.Context, regions []index.Region, source Fetcher, ledger *localspace.Ledger, stage, output string, snapshot bool) error {
	if err := privateDirectory(output); err != nil {
		return err
	}
	entries, err := os.ReadDir(output)
	if err != nil || len(entries) != 0 {
		return errors.New("export output must be an empty directory")
	}
	manifest := Manifest{Version: 1, Records: []Record{}}
	for _, region := range regions {
		if err := ctx.Err(); err != nil {
			return err
		}
		prepared, err := source.Fetch(ctx, region.Key, stage, region.SHA256, ledger)
		if err != nil {
			return fmt.Errorf("fetch %s %d,%d: %w", region.Dimension, region.RegionX, region.RegionZ, err)
		}
		spaceErr := requireCopySpace(output, ledger.MinFree(), region.RawBytes, len(prepared.Manifest.Files))
		if spaceErr != nil {
			return errors.Join(spaceErr, prepared.Cleanup())
		}
		destination := filepath.Join(output, region.Dimension)
		if snapshot {
			destination = filepath.Join(destination, dimensionDirectory(region.Dimension))
		}
		record, copyErr := copyBundle(ctx, destination, region, prepared)
		if err := errors.Join(copyErr, prepared.Cleanup()); err != nil {
			return err
		}
		manifest.Records = append(manifest.Records, record)
	}
	sort.Slice(manifest.Records, func(i, j int) bool {
		a, b := manifest.Records[i], manifest.Records[j]
		if a.Dimension != b.Dimension {
			return a.Dimension < b.Dimension
		}
		if a.RegionX != b.RegionX {
			return a.RegionX < b.RegionX
		}
		return a.RegionZ < b.RegionZ
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	return writeFile(filepath.Join(output, "manifest.json"), append(data, '\n'), 0600)
}

func copyBundle(ctx context.Context, output string, region index.Region, prepared objectstore.Prepared) (Record, error) {
	m := prepared.Manifest
	if err := checkPrepared(region, m); err != nil {
		return Record{}, err
	}
	for _, f := range m.Files {
		if err := ctx.Err(); err != nil {
			return Record{}, err
		}
		dir := filepath.Join(output, f.Component)
		if err := os.MkdirAll(dir, 0700); err != nil {
			return Record{}, err
		}
		if err := copyMember(ctx, filepath.Join(prepared.Path, f.Component, f.Filename), filepath.Join(dir, f.Filename), f); err != nil {
			return Record{}, err
		}
		if err := syncDir(dir); err != nil {
			return Record{}, err
		}
		if err := syncDir(filepath.Dir(dir)); err != nil {
			return Record{}, err
		}
	}
	return Record{region.Dimension, region.RegionX, region.RegionZ, region.SHA256, m.Files}, nil
}

func checkPrepared(region index.Region, m objectstore.Manifest) error {
	if m.Version != 1 || m.Dimension != region.Dimension || m.RegionX != region.RegionX || m.RegionZ != region.RegionZ ||
		m.BundleSHA256 != region.SHA256 || m.RawBytes != region.RawBytes || len(m.Files) == 0 {
		return errors.New("fetched bundle differs from the indexed marker")
	}
	files := make([]index.BundleFile, 0, len(m.Files))
	seen := make(map[string]bool)
	for _, f := range m.Files {
		member, err := bundle.IsRegionMember(f.Filename, region.Key)
		id := f.Component + "/" + f.Filename
		if err != nil || !member || (f.Component != "region" && f.Component != "entities" && f.Component != "poi") || seen[id] {
			return errors.New("invalid fetched bundle member")
		}
		seen[id] = true
		files = append(files, index.BundleFile{Component: f.Component, Filename: f.Filename, RawBytes: f.RawBytes,
			SHA256: f.SHA256, Mode: f.Mode, ModTime: f.ModTime})
	}
	size, hash, err := index.CheckBundleManifest(region.Key, files)
	if err != nil || size != region.RawBytes || !seen["region/"+region.Filename] || hash != region.SHA256 {
		return errors.New("fetched member manifest differs from the indexed marker")
	}
	return nil
}

func copyMember(ctx context.Context, source, dest string, f objectstore.File) (err error) {
	fd, err := unix.Open(source, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	in := os.NewFile(uintptr(fd), source)
	defer in.Close()
	info, err := in.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != f.RawBytes || f.RawBytes <= 0 {
		return errors.New("invalid fetched file")
	}
	out, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	hash := sha256.New()
	buf := make([]byte, 128<<10)
	var count int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := in.Read(buf)
		if n > 0 {
			count += int64(n)
			if count > f.RawBytes {
				return errors.New("fetched file grew during export")
			}
			if _, err := io.MultiWriter(out, hash).Write(buf[:n]); err != nil {
				return err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	if count != f.RawBytes || hex.EncodeToString(hash.Sum(nil)) != f.SHA256 {
		return errors.New("fetched file checksum differs")
	}
	if err := out.Chmod(os.FileMode(f.Mode & 0777)); err != nil {
		return err
	}
	if err := os.Chtimes(dest, f.ModTime, f.ModTime); err != nil {
		return err
	}
	return out.Sync()
}

func writeFile(path string, data []byte, mode os.FileMode) (err error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if _, err := f.Write(data); err != nil {
		return err
	}
	return f.Sync()
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// privateDirectory rejects symlinks and directories writable by other users.
func privateDirectory(path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return errors.New("directory must be a clean absolute path")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return errors.New("directory must not traverse symlinks")
	}
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR ||
		st.Mode&0777 != 0700 || st.Uid != uint32(os.Geteuid()) {
		return errors.New("directory must be private and owned by the current user")
	}
	return nil
}

func requireCopySpace(path string, reserve uint64, raw int64, files int) error {
	size, err := localspace.StageSize(raw, files)
	if err != nil {
		return err
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(path, &fs); err != nil {
		return err
	}
	if fs.Bsize <= 0 || fs.Bavail > math.MaxUint64/uint64(fs.Bsize) {
		return errors.New("invalid filesystem free space")
	}
	free := fs.Bavail * uint64(fs.Bsize)
	if reserve > free || uint64(size) > free-reserve {
		return localspace.ErrInsufficient
	}
	return nil
}

func syncTreeDirs(root string) error {
	var dirs []string
	if err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return errors.New("export contains a symlink")
		}
		if entry.IsDir() {
			dirs = append(dirs, path)
		}
		return nil
	}); err != nil {
		return err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := syncDir(dirs[i]); err != nil {
			return err
		}
	}
	return nil
}

// Publish makes a complete export visible without replacing an existing one.
func Publish(partial, final string) error {
	if !filepath.IsAbs(final) || filepath.Clean(final) != final || filepath.Dir(partial) != filepath.Dir(final) || partial == final {
		return errors.New("publication requires distinct paths in the same directory")
	}
	if err := privateDirectory(filepath.Dir(final)); err != nil {
		return err
	}
	if err := privateDirectory(partial); err != nil {
		return err
	}
	if info, err := os.Lstat(filepath.Join(partial, "manifest.json")); err != nil || !info.Mode().IsRegular() {
		return errors.New("completed export manifest is missing")
	}
	if err := syncTreeDirs(partial); err != nil {
		return err
	}
	if err := unix.Renameat2(unix.AT_FDCWD, partial, unix.AT_FDCWD, final, unix.RENAME_NOREPLACE); err != nil {
		return err
	}
	return syncDir(filepath.Dir(final))
}
