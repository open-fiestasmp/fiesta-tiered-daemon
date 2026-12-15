// Package catalog connects the durable region index to a single FUSE component.
package catalog

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
)

type Index interface {
	Get(index.Key) (index.Region, error)
	SetLastAccessed(index.Key, time.Time) error
	Manifest(index.Key) ([]index.BundleFile, error)
	FindBundleFile(index.Key, string, string) (index.Region, index.BundleFile, bool, error)
	RemoteFiles(string, string) ([]index.RemoteFile, error)
	RemoteRegions(string) ([]index.Region, error)
	InFlightMoves() ([]index.Region, error)
}

type Restorer interface {
	Restore(context.Context, index.Key) error
}

// Catalog serves one of the region, entities, or poi directories of a dimension.
// All three catalogs must share a restorer and the same index.
type Catalog struct {
	index     Index
	restorer  Restorer
	dimension string
	component string
}

func New(store Index, restorer Restorer, dimension, component string) (*Catalog, error) {
	if store == nil || restorer == nil ||
		(dimension != "overworld" && dimension != "nether" && dimension != "end") ||
		(component != "region" && component != "entities" && component != "poi") {
		return nil, errors.New("index, restorer, dimension and component are required")
	}
	return &Catalog{index: store, restorer: restorer, dimension: dimension, component: component}, nil
}

func (c *Catalog) PrepareMount(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	pending, err := c.index.InFlightMoves()
	if err != nil {
		return err
	}
	if len(pending) != 0 {
		return fmt.Errorf("%d region operations remain unresolved", len(pending))
	}
	regions, err := c.index.RemoteRegions(c.dimension)
	if err != nil {
		return err
	}
	for _, region := range regions {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := ready(region); err != nil {
			return err
		}
		files, err := c.index.Manifest(region.Key)
		if err != nil {
			return err
		}
		terrain := false
		var total int64
		for _, file := range files {
			member, err := bundle.IsRegionMember(file.Filename, region.Key)
			if err != nil || !member || file.RawBytes <= 0 || total > int64(^uint64(0)>>1)-file.RawBytes {
				return errors.New("invalid remote region member")
			}
			total += file.RawBytes
			terrain = terrain || file.Component == "region" && file.Filename == region.Filename
		}
		if !terrain || total != region.RawBytes || index.BundleManifestHash(files) != region.SHA256 {
			return errors.New("remote region manifest is incomplete or differs from its marker")
		}
	}
	return nil
}

func ready(region index.Region) error {
	if region.Tier != index.USA || region.State != index.Warm || !region.RemoteReady ||
		region.PendingReady || region.SHA256 == "" || region.SHA256 != region.StoredSHA256 {
		return errors.New("region does not have a stable Tier 2 marker")
	}
	return nil
}

func (c *Catalog) Lookup(ctx context.Context, name string) (regionfs.FileMeta, bool, error) {
	if err := ctx.Err(); err != nil {
		return regionfs.FileMeta{}, false, err
	}
	key, ok, err := c.keyForFile(name)
	if err != nil || !ok {
		return regionfs.FileMeta{}, false, err
	}
	region, file, found, err := c.index.FindBundleFile(key, c.component, name)
	if err != nil {
		return regionfs.FileMeta{}, false, err
	}
	if !found && region.Key.Dimension == "" {
		return regionfs.FileMeta{}, false, nil
	}
	if region.Tier == index.India && region.State == index.Active && !region.RemoteReady && !region.PendingReady {
		return regionfs.FileMeta{}, false, nil
	}
	// A recall remains visible as remote until the whole bundle is committed.
	if region.State == index.RecallingT1 {
		region.State = index.Warm
	}
	if err := ready(region); err != nil {
		return regionfs.FileMeta{}, false, err
	}
	if !found {
		if c.component == "region" && name == region.Filename {
			return regionfs.FileMeta{}, false, errors.New("remote terrain marker has no manifest member")
		}
		return regionfs.FileMeta{}, false, nil
	}
	return c.meta(key, file), true, nil
}

func (c *Catalog) List(ctx context.Context) ([]regionfs.FileMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	files, err := c.index.RemoteFiles(c.dimension, c.component)
	if err != nil {
		return nil, err
	}
	result := make([]regionfs.FileMeta, 0, len(files))
	for _, file := range files {
		region := file.Region
		if region.State == index.RecallingT1 {
			region.State = index.Warm
		}
		if err := ready(region); err != nil {
			return nil, err
		}
		result = append(result, c.meta(region.Key, file.File))
	}
	return result, nil
}

func (c *Catalog) Restore(ctx context.Context, region string) error {
	key, err := c.keyForRegion(region)
	if err != nil {
		return err
	}
	return c.restorer.Restore(ctx, key)
}

func (c *Catalog) keyForRegion(region string) (index.Key, error) {
	parts := strings.Split(region, "/")
	if len(parts) != 2 {
		return index.Key{}, errors.New("invalid catalog region")
	}
	x, errX := strconv.ParseInt(parts[0], 10, 64)
	z, errZ := strconv.ParseInt(parts[1], 10, 64)
	if errX != nil || errZ != nil || region != fmt.Sprintf("%d/%d", x, z) {
		return index.Key{}, errors.New("invalid catalog coordinates")
	}
	return index.Key{Dimension: c.dimension, RegionX: x, RegionZ: z}, nil
}

func (c *Catalog) RegionFiles(ctx context.Context, region string) ([]regionfs.FileMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key, err := c.keyForRegion(region)
	if err != nil {
		return nil, err
	}
	state, err := c.index.Get(key)
	if errors.Is(err, index.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if state.Tier == index.India && state.State == index.Active && !state.RemoteReady && !state.PendingReady {
		return nil, nil
	}
	if state.State == index.RecallingT1 {
		state.State = index.Warm
	}
	if err := ready(state); err != nil {
		return nil, err
	}
	files, err := c.index.Manifest(key)
	if err != nil {
		return nil, err
	}
	var result []regionfs.FileMeta
	for _, file := range files {
		if file.Component == c.component {
			result = append(result, c.meta(key, file))
		}
	}
	return result, nil
}

// PrepareWrite recalls a remote region even if the new file is not in its
// manifest, such as an oversized chunk created after the region was offloaded.
func (c *Catalog) PrepareWrite(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key, ok, err := c.keyForFile(name)
	if err != nil || !ok {
		return err
	}
	region, err := c.index.Get(key)
	if errors.Is(err, index.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if region.Tier == index.India && region.State == index.Active && !region.RemoteReady && !region.PendingReady {
		return nil
	}
	if region.State == index.RecallingT1 {
		region.State = index.Warm
	}
	if err := ready(region); err != nil {
		return err
	}
	return c.restorer.Restore(ctx, key)
}

func (c *Catalog) RecordAccess(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key, ok, err := c.keyForFile(name)
	if err != nil || !ok {
		return err
	}
	region, err := c.index.Get(key)
	if errors.Is(err, index.ErrNotFound) {
		// New regions cannot be evicted until they have been indexed.
		return nil
	}
	if err != nil {
		return err
	}
	if region.Tier != index.India || region.RemoteReady || region.PendingReady ||
		(region.State != index.Active && region.State != index.MigratingT2) {
		return index.ErrConflict
	}
	now := time.Now()
	if !region.LastAccessed.Before(now) {
		return nil
	}
	// Round forward so frequent opens do not fsync SQLite on every access.
	// The later timestamp makes the idle test more conservative.
	return c.index.SetLastAccessed(key, now.Truncate(time.Minute).Add(time.Minute))
}

func (c *Catalog) keyForFile(name string) (index.Key, bool, error) {
	x, z, ok, err := bundle.FileRegion(name)
	if err == nil && !ok && (strings.HasSuffix(name, ".mca") || strings.HasSuffix(name, ".mcc")) {
		err = errors.New("noncanonical region filename")
	}
	return index.Key{Dimension: c.dimension, RegionX: x, RegionZ: z}, ok, err
}

func (c *Catalog) meta(key index.Key, file index.BundleFile) regionfs.FileMeta {
	return regionfs.FileMeta{Name: file.Filename, Region: fmt.Sprintf("%d/%d", key.RegionX, key.RegionZ),
		Size: uint64(file.RawBytes), Mode: file.Mode, ModTime: file.ModTime}
}
