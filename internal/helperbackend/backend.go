package helperbackend

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/helperipc"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

const (
	prefetchSeconds = 15.0
	prefetchRadius  = 1200.0
	regionBlocks    = 512.0
	refreshInterval = 250 * time.Millisecond
	recallInterval  = 2 * time.Second
)

type RecallQueue func(context.Context, index.Key) error

type Backend struct {
	store       *index.Store
	queueRecall RecallQueue
	mu          sync.Mutex
	remote      map[helperipc.Region]struct{}
	refreshedAt time.Time
	requestedAt map[index.Key]time.Time
	clock       func() time.Time
}

func New(store *index.Store, queueRecall RecallQueue) (*Backend, error) {
	if store == nil || queueRecall == nil {
		return nil, errors.New("region index and recall queue are required")
	}
	return &Backend{store: store, queueRecall: queueRecall, requestedAt: make(map[index.Key]time.Time), clock: time.Now}, nil
}

func (b *Backend) Status(context.Context) (string, error) {
	return "Storage helper prototype connected; production eviction disabled.", nil
}

func (b *Backend) UpdatePlayers(ctx context.Context, players []helperipc.Player, _ time.Time) ([]helperipc.Region, error) {
	remote, err := b.remoteRegions(ctx)
	if err != nil {
		return nil, err
	}
	blocked := make(map[helperipc.Region]struct{})
	for _, player := range players {
		centerX := player.X + player.VelocityX*prefetchSeconds
		centerZ := player.Z + player.VelocityZ*prefetchSeconds
		minX, maxX := regionRange(centerX-prefetchRadius, centerX+prefetchRadius)
		minZ, maxZ := regionRange(centerZ-prefetchRadius, centerZ+prefetchRadius)
		for regionX := minX; regionX <= maxX; regionX++ {
			for regionZ := minZ; regionZ <= maxZ; regionZ++ {
				region := helperipc.Region{Dimension: player.Dimension, RegionX: regionX, RegionZ: regionZ}
				if _, ok := remote[region]; !ok || !withinRadius(centerX, centerZ, region, prefetchRadius) {
					continue
				}
				blocked[region] = struct{}{}
				key := index.Key{Dimension: region.Dimension, RegionX: int64(region.RegionX), RegionZ: int64(region.RegionZ)}
				if err := b.requestRecall(ctx, key); err != nil {
					return nil, err
				}
			}
		}
	}
	result := make([]helperipc.Region, 0, len(blocked))
	for region := range blocked {
		result = append(result, region)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Dimension != result[j].Dimension {
			return result[i].Dimension < result[j].Dimension
		}
		if result[i].RegionX != result[j].RegionX {
			return result[i].RegionX < result[j].RegionX
		}
		return result[i].RegionZ < result[j].RegionZ
	})
	if len(result) > helperipc.MaxBlocked {
		return nil, errors.New("nearby remote-region set exceeds the IPC limit")
	}
	return result, nil
}

func (b *Backend) RecordAccess(ctx context.Context, accesses []helperipc.Access) error {
	for _, access := range accesses {
		key := index.Key{Dimension: access.Dimension, RegionX: int64(access.RegionX), RegionZ: int64(access.RegionZ)}
		at := time.UnixMilli(access.LastAccessedMS)
		err := b.store.SetLastAccessed(key, at)
		if err == nil {
			continue
		}
		if !errors.Is(err, index.ErrConflict) {
			return err
		}
		region, getErr := b.store.Get(key)
		if errors.Is(getErr, index.ErrNotFound) {
			continue
		}
		if getErr != nil {
			return getErr
		}
		if region.Tier != index.India || region.State != index.Active {
			if queueErr := b.requestRecall(ctx, key); queueErr != nil {
				return queueErr
			}
		}
		return fmt.Errorf("region access is not local yet")
	}
	return nil
}

func (b *Backend) Recall(ctx context.Context, region helperipc.Region) error {
	return b.requestRecall(ctx, index.Key{Dimension: region.Dimension, RegionX: int64(region.RegionX), RegionZ: int64(region.RegionZ)})
}

func (b *Backend) Pin(_ context.Context, region helperipc.Region) error {
	return b.store.SetPinned(index.Key{Dimension: region.Dimension, RegionX: int64(region.RegionX), RegionZ: int64(region.RegionZ)}, true)
}

func (b *Backend) remoteRegions(ctx context.Context) (map[helperipc.Region]struct{}, error) {
	now := b.clock()
	b.mu.Lock()
	if now.Sub(b.refreshedAt) < refreshInterval {
		result := cloneRegions(b.remote)
		b.mu.Unlock()
		return result, nil
	}
	b.mu.Unlock()

	result := make(map[helperipc.Region]struct{})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	regions, err := b.store.GuardedRegions()
	if err != nil {
		return nil, err
	}
	for _, region := range regions {
		result[helperipc.Region{Dimension: region.Dimension, RegionX: int(region.RegionX), RegionZ: int(region.RegionZ)}] = struct{}{}
	}
	b.mu.Lock()
	b.remote = cloneRegions(result)
	b.refreshedAt = now
	b.mu.Unlock()
	return result, nil
}

func cloneRegions(regions map[helperipc.Region]struct{}) map[helperipc.Region]struct{} {
	copy := make(map[helperipc.Region]struct{}, len(regions))
	for region := range regions {
		copy[region] = struct{}{}
	}
	return copy
}

func (b *Backend) requestRecall(ctx context.Context, key index.Key) error {
	now := b.clock()
	b.mu.Lock()
	if requestedAt, ok := b.requestedAt[key]; ok && now.Sub(requestedAt) < recallInterval {
		b.mu.Unlock()
		return nil
	}
	b.requestedAt[key] = now
	for requestedKey, requestedAt := range b.requestedAt {
		if now.Sub(requestedAt) >= time.Minute {
			delete(b.requestedAt, requestedKey)
		}
	}
	b.mu.Unlock()

	if err := b.queueRecall(ctx, key); err != nil {
		b.mu.Lock()
		delete(b.requestedAt, key)
		b.mu.Unlock()
		return err
	}
	return nil
}

func withinRadius(x, z float64, region helperipc.Region, radius float64) bool {
	minX := float64(region.RegionX) * regionBlocks
	minZ := float64(region.RegionZ) * regionBlocks
	dx := distanceToInterval(x, minX, minX+regionBlocks)
	dz := distanceToInterval(z, minZ, minZ+regionBlocks)
	return dx*dx+dz*dz <= radius*radius
}

func regionRange(min, max float64) (int, int) {
	return int(math.Floor(min / regionBlocks)), int(math.Floor(max / regionBlocks))
}

func distanceToInterval(value, min, max float64) float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return math.Inf(1)
	}
	if value < min {
		return min - value
	}
	if value > max {
		return value - max
	}
	return 0
}
