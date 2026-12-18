package bundle

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

var components = []string{"region", "entities", "poi"}

var ErrRegionTooLarge = errors.New("region bundle exceeds the requested limit")

// Inventory records the canonical members of each region in a dimension.
// Without a writer barrier it is only a hint. Recheck members under the barrier
// before relying on the inventory.
type Inventory struct {
	root      string
	dimension string
	regions   map[index.Key]map[string][]string
}

func Discover(ctx context.Context, root, dimension string) (*Inventory, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root ||
		(dimension != "overworld" && dimension != "nether" && dimension != "end") {
		return nil, errors.New("clean absolute dimension root and valid dimension are required")
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil || resolved != root {
		return nil, errors.New("dimension root must not traverse symlinks")
	}
	inventory := &Inventory{root: root, dimension: dimension, regions: make(map[index.Key]map[string][]string)}
	for _, component := range components {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dir := filepath.Join(root, component)
		info, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) && component != "region" {
			continue
		}
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%s must be a real directory", component)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			x, z, ok, err := FileRegion(entry.Name())
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			if !entry.Type().IsRegular() {
				return nil, fmt.Errorf("%s/%s is not a regular file", component, entry.Name())
			}
			key := index.Key{Dimension: dimension, RegionX: x, RegionZ: z}
			if inventory.regions[key] == nil {
				inventory.regions[key] = make(map[string][]string)
			}
			inventory.regions[key][component] = append(inventory.regions[key][component], entry.Name())
		}
	}
	for key, members := range inventory.regions {
		terrain := fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ)
		found := false
		for _, name := range members["region"] {
			found = found || name == terrain
		}
		if !found {
			return nil, fmt.Errorf("region %d,%d has sidecars without terrain", key.RegionX, key.RegionZ)
		}
	}
	return inventory, nil
}

func (i *Inventory) Keys() []index.Key {
	keys := make([]index.Key, 0, len(i.regions))
	for key := range i.regions {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(a, b int) bool {
		if keys[a].RegionX == keys[b].RegionX {
			return keys[a].RegionZ < keys[b].RegionZ
		}
		return keys[a].RegionX < keys[b].RegionX
	})
	return keys
}

// Paths returns the members observed during discovery without reading their
// contents. The caller must recheck them under its writer barrier before use.
func (i *Inventory) Paths(key index.Key) ([]string, error) {
	members, ok := i.regions[key]
	if !ok || key.Dimension != i.dimension {
		return nil, errors.New("region is absent from inventory")
	}
	var paths []string
	for _, component := range components {
		for _, name := range members[component] {
			paths = append(paths, filepath.Join(i.root, component, name))
		}
	}
	sort.Strings(paths)
	return paths, nil
}

// RegionPaths lists the current members of one region without reading data.
// Callers must hold their writer barrier while relying on the result.
func RegionPaths(root string, key index.Key) ([]string, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root ||
		(key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end") {
		return nil, errors.New("clean absolute root and valid dimension are required")
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil || resolved != root {
		return nil, errors.New("dimension root must not traverse symlinks")
	}
	var paths []string
	terrain := false
	for _, component := range components {
		dir := filepath.Join(root, component)
		info, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) && component != "region" {
			continue
		}
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%s must be a real directory", component)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			member, err := IsRegionMember(entry.Name(), key)
			if err != nil {
				return nil, err
			}
			if !member {
				continue
			}
			if !entry.Type().IsRegular() {
				return nil, fmt.Errorf("%s/%s is not a regular file", component, entry.Name())
			}
			terrain = terrain || component == "region" && entry.Name() == fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ)
			paths = append(paths, filepath.Join(dir, entry.Name()))
		}
	}
	if !terrain {
		return nil, errors.New("terrain region file is missing")
	}
	sort.Strings(paths)
	return paths, nil
}

// Scan hashes the discovered members and checks their external chunk references.
func (i *Inventory) Scan(ctx context.Context, key index.Key) ([]index.BundleFile, error) {
	members, ok := i.regions[key]
	if !ok || key.Dimension != i.dimension {
		return nil, errors.New("region is absent from inventory")
	}
	terrain := fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ)
	found := false
	for _, name := range members["region"] {
		found = found || name == terrain
	}
	if !found {
		return nil, errors.New("region has sidecars without terrain")
	}
	var files []index.BundleFile
	for _, component := range components {
		names := make(map[string]bool, len(members[component]))
		for _, name := range members[component] {
			names[name] = true
		}
		for _, name := range members[component] {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			file, refs, err := hashStableFile(ctx, filepath.Join(i.root, component), component, name, key, 0)
			if err != nil {
				return nil, err
			}
			for _, ref := range refs {
				if !names[ref] {
					return nil, fmt.Errorf("region file references missing oversized chunk %s/%s", component, ref)
				}
			}
			files = append(files, file)
		}
	}
	return files, nil
}

func ScanRegion(ctx context.Context, dimensionRoot string, key index.Key) ([]index.BundleFile, error) {
	return scanRegion(ctx, dimensionRoot, key, 0)
}

// ScanRegionBounded checks the remaining byte budget before reading each member.
func ScanRegionBounded(ctx context.Context, dimensionRoot string, key index.Key, maxBytes int64) ([]index.BundleFile, error) {
	if maxBytes <= 0 {
		return nil, errors.New("positive region bundle limit required")
	}
	return scanRegion(ctx, dimensionRoot, key, maxBytes)
}

func scanRegion(ctx context.Context, dimensionRoot string, key index.Key, maxBytes int64) ([]index.BundleFile, error) {
	if !filepath.IsAbs(dimensionRoot) || key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end" {
		return nil, errors.New("absolute dimension root and valid dimension are required")
	}
	rootInfo, err := os.Lstat(dimensionRoot)
	if err != nil {
		return nil, err
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("dimension root must be a real directory")
	}

	var files []index.BundleFile
	remaining := maxBytes
	for _, component := range components {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dir := filepath.Join(dimensionRoot, component)
		info, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) {
			if component == "region" {
				return nil, errors.New("terrain region directory is missing")
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%s path must be a real directory", component)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		componentNames := make(map[string]struct{}, len(entries))
		for _, entry := range entries {
			componentNames[entry.Name()] = struct{}{}
		}
		var externalRefs []string
		terrainFound := false
		for _, entry := range entries {
			x, z, matches, err := FileRegion(entry.Name())
			if err != nil {
				return nil, err
			}
			if !matches || x != key.RegionX || z != key.RegionZ {
				continue
			}
			if maxBytes > 0 && remaining == 0 {
				return nil, ErrRegionTooLarge
			}
			file, refs, err := hashStableFile(ctx, dir, component, entry.Name(), key, remaining)
			if err != nil {
				return nil, err
			}
			if maxBytes > 0 {
				remaining -= file.RawBytes
			}
			files = append(files, file)
			externalRefs = append(externalRefs, refs...)
			if component == "region" && entry.Name() == fmt.Sprintf("r.%d.%d.mca", key.RegionX, key.RegionZ) {
				terrainFound = true
			}
		}
		for _, name := range externalRefs {
			if _, ok := componentNames[name]; !ok {
				return nil, fmt.Errorf("region file references missing oversized chunk %s/%s", component, name)
			}
		}
		if component == "region" && !terrainFound {
			return nil, errors.New("terrain region file is missing")
		}
	}
	return files, nil
}

// FileRegion returns the region containing a canonical region or external chunk file.
func FileRegion(name string) (int64, int64, bool, error) {
	if strings.HasPrefix(name, "r.") && strings.HasSuffix(name, ".mca") {
		parts := strings.Split(name[:len(name)-4], ".")
		if len(parts) != 3 {
			return 0, 0, false, errors.New("malformed region filename")
		}
		x, errX := strconv.ParseInt(parts[1], 10, 64)
		z, errZ := strconv.ParseInt(parts[2], 10, 64)
		if errX != nil || errZ != nil {
			return 0, 0, false, errors.New("malformed region coordinates")
		}
		if name != fmt.Sprintf("r.%d.%d.mca", x, z) {
			return 0, 0, false, errors.New("non-canonical region filename")
		}
		return x, z, true, nil
	}
	if strings.HasPrefix(name, "c.") && strings.HasSuffix(name, ".mcc") {
		parts := strings.Split(name[:len(name)-4], ".")
		if len(parts) != 3 {
			return 0, 0, false, errors.New("malformed external chunk filename")
		}
		chunkX, errX := strconv.ParseInt(parts[1], 10, 64)
		chunkZ, errZ := strconv.ParseInt(parts[2], 10, 64)
		if errX != nil || errZ != nil {
			return 0, 0, false, errors.New("malformed external chunk coordinates")
		}
		if name != fmt.Sprintf("c.%d.%d.mcc", chunkX, chunkZ) {
			return 0, 0, false, errors.New("non-canonical oversized-chunk filename")
		}
		return floorDiv(chunkX, 32), floorDiv(chunkZ, 32), true, nil
	}
	return 0, 0, false, nil
}

// IsRegionMember reports whether a canonical region or external-chunk file
// belongs to key. Names that resemble region members but are malformed are
// rejected so cleanup cannot silently ignore aliases.
func IsRegionMember(name string, key index.Key) (bool, error) {
	if key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end" {
		return false, errors.New("invalid region dimension")
	}
	x, z, matches, err := FileRegion(name)
	return matches && x == key.RegionX && z == key.RegionZ, err
}

func hashStableFile(ctx context.Context, dir, component, name string, key index.Key, maxBytes int64) (index.BundleFile, []string, error) {
	path := filepath.Join(dir, name)
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return index.BundleFile{}, nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	var before syscall.Stat_t
	if err := syscall.Fstat(fd, &before); err != nil {
		return index.BundleFile{}, nil, err
	}
	if before.Mode&syscall.S_IFMT != syscall.S_IFREG || before.Size <= 0 {
		return index.BundleFile{}, nil, errors.New("bundle members must be non-empty regular files")
	}
	if maxBytes > 0 && before.Size > maxBytes {
		return index.BundleFile{}, nil, ErrRegionTooLarge
	}
	if strings.HasSuffix(name, ".mca") && before.Size < 8192 {
		return index.BundleFile{}, nil, errors.New("region files smaller than their 8192-byte header are rejected")
	}
	var refs []string
	if strings.HasSuffix(name, ".mca") {
		refs, err = externalReferences(file, before.Size, key)
		if err != nil {
			return index.BundleFile{}, nil, fmt.Errorf("invalid region header %s: %w", name, err)
		}
	}
	hash := sha256.New()
	buffer := make([]byte, 1<<20)
	reader := io.LimitReader(file, before.Size)
	var readBytes int64
	for {
		if err := ctx.Err(); err != nil {
			return index.BundleFile{}, nil, err
		}
		count, err := reader.Read(buffer)
		if count > 0 {
			_, _ = hash.Write(buffer[:count])
			readBytes += int64(count)
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return index.BundleFile{}, nil, err
		}
	}
	var after syscall.Stat_t
	if err := syscall.Fstat(fd, &after); err != nil {
		return index.BundleFile{}, nil, err
	}
	if readBytes != before.Size || before.Dev != after.Dev || before.Ino != after.Ino || before.Size != after.Size ||
		before.Mtim != after.Mtim || before.Ctim != after.Ctim {
		return index.BundleFile{}, nil, errors.New("bundle member changed while it was being hashed")
	}
	return index.BundleFile{
		Component: component,
		Filename:  name,
		RawBytes:  after.Size,
		SHA256:    hex.EncodeToString(hash.Sum(nil)),
		Mode:      uint32(after.Mode & 0777),
		ModTime:   fileTime(after.Mtim.Sec, after.Mtim.Nsec),
	}, refs, nil
}

func externalReferences(file *os.File, size int64, key index.Key) ([]string, error) {
	if size%4096 != 0 {
		return nil, errors.New("region file size is not sector-aligned")
	}
	maxInt := int64(^uint64(0) >> 1)
	minInt := -maxInt - 1
	if key.RegionX < minInt/32 || key.RegionX > (maxInt-31)/32 || key.RegionZ < minInt/32 || key.RegionZ > (maxInt-31)/32 {
		return nil, errors.New("region coordinates exceed chunk-coordinate bounds")
	}
	var header [8192]byte
	if n, err := file.ReadAt(header[:], 0); err != nil || n != len(header) {
		if err != nil {
			return nil, err
		}
		return nil, io.ErrUnexpectedEOF
	}
	used := map[uint32]struct{}{0: {}, 1: {}}
	var refs []string
	for slot := 0; slot < 1024; slot++ {
		start := slot * 4
		sector := uint32(header[start])<<16 | uint32(header[start+1])<<8 | uint32(header[start+2])
		count := uint32(header[start+3])
		if sector == 0 && count == 0 {
			continue
		}
		if sector < 2 || count == 0 || uint64(sector+count)*4096 > uint64(size) {
			return nil, fmt.Errorf("invalid sector range in location %d", slot)
		}
		for current := sector; current < sector+count; current++ {
			if _, ok := used[current]; ok {
				return nil, fmt.Errorf("overlapping sector allocation at %d", current)
			}
			used[current] = struct{}{}
		}
		var record [5]byte
		if n, err := file.ReadAt(record[:], int64(sector)*4096); err != nil || n != len(record) {
			if err != nil {
				return nil, err
			}
			return nil, io.ErrUnexpectedEOF
		}
		length := binary.BigEndian.Uint32(record[:4])
		if length == 0 || uint64(length)+4 > uint64(count)*4096 {
			return nil, fmt.Errorf("invalid chunk length in location %d", slot)
		}
		if record[4]&0x80 != 0 {
			chunkX := key.RegionX*32 + int64(slot%32)
			chunkZ := key.RegionZ*32 + int64(slot/32)
			refs = append(refs, fmt.Sprintf("c.%d.%d.mcc", chunkX, chunkZ))
		}
	}
	return refs, nil
}

func floorDiv(value, divisor int64) int64 {
	quotient := value / divisor
	if value%divisor < 0 {
		quotient--
	}
	return quotient
}

func fileTime(seconds, nanoseconds int64) time.Time {
	return time.Unix(seconds, nanoseconds)
}
