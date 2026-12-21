//go:build linux

package tierdaemon

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
	"golang.org/x/sys/unix"
)

const planCandidateLimit = 32
const pilotIdleTime = 4 * time.Hour

type Candidate struct {
	Key   index.Key `json:"key"`
	Bytes int64     `json:"bytes"`
}

// Plan is advisory. Indexed sizes are logical bytes, so reclaimed filesystem
// space may differ. Each actual move must still pass every pilot guard.
type Plan struct {
	LocalFreeBytes        uint64      `json:"local_free_bytes"`
	TargetFreeBytes       uint64      `json:"target_free_bytes"`
	RemoteMeasured        bool        `json:"remote_measured"`
	RemoteHeadroomBytes   int64       `json:"remote_headroom_bytes"`
	MoveBlockedByHeadroom bool        `json:"move_blocked_by_headroom"`
	EstimatedReclaimBytes int64       `json:"estimated_reclaim_bytes"`
	Candidates            []Candidate `json:"candidates"`
}

// Plan reads the index and remote usage without changing either. A plan is
// bounded to 64 MiB and never authorizes or starts a move.
func (r *Runtime) Plan(ctx context.Context, targetFree uint64) (Plan, error) {
	if r == nil {
		return Plan{}, errors.New("runtime is required")
	}
	r.lifetime.RLock()
	defer r.lifetime.RUnlock()
	if r.closing || r.mounts == nil || r.offline != nil {
		return Plan{}, errors.New("runtime is not ready")
	}
	free, total, err := filesystemSpace(r.cfg.StagingRoot)
	if err != nil {
		return Plan{}, fmt.Errorf("measure local filesystem: %w", err)
	}
	if targetFree < r.cfg.MinFreeBytes || targetFree > total {
		return Plan{}, errors.New("target must be between the local reserve and filesystem capacity")
	}
	if err := ctx.Err(); err != nil {
		return Plan{}, err
	}
	if free >= targetFree {
		return Plan{LocalFreeBytes: free, TargetFreeBytes: targetFree, Candidates: []Candidate{}}, nil
	}
	measureCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	usage, err := r.store.MeasureAccountUsage(measureCtx, r.cfg.AccountRoot)
	if err != nil {
		return Plan{}, fmt.Errorf("measure remote usage: %w", err)
	}
	quota, err := r.index.GetQuota(index.USA)
	if errors.Is(err, index.ErrNotFound) {
		limits := r.index.Tier2Limits()
		quota = index.Quota{HardLimit: limits.Hard, HighWater: limits.High}
	} else if err != nil {
		return Plan{}, err
	}
	return buildPlan(r.index, free, targetFree, r.cfg.MinFreeBytes, quota, usage, time.Now())
}

func buildPlan(db *index.Store, free, target, reserve uint64, q index.Quota, usage sftpstore.Usage, now time.Time) (Plan, error) {
	plan := Plan{LocalFreeBytes: free, TargetFreeBytes: target, RemoteMeasured: true, Candidates: []Candidate{}}
	limits := db.Tier2Limits()
	if target < reserve || q.HardLimit != limits.Hard || q.HighWater != limits.High ||
		q.ReservedBytes < 0 || usage.Tier2LogicalBytes < 0 || usage.ExternalLogicalBytes < 0 ||
		usage.MeasuredAt.IsZero() || usage.MeasuredAt.After(now) || now.Sub(usage.MeasuredAt) > index.ExternalUsageFreshness {
		return Plan{}, errors.New("invalid or stale capacity evidence")
	}
	// Subtract separately to avoid overflow and count all shared account data.
	remaining := q.HighWater - int64(sftpstore.UploadHeadroomBytes)
	for _, used := range []int64{usage.Tier2LogicalBytes, usage.ExternalLogicalBytes, q.ReservedBytes} {
		if used >= remaining {
			remaining = 0
			break
		}
		remaining -= used
	}
	const remoteReserve = (15 << 30) + sftpstore.UploadHeadroomBytes
	if usage.FreeBytes <= remoteReserve {
		remaining = 0
	} else if headroom := usage.FreeBytes - remoteReserve; headroom < uint64(remaining) {
		remaining = int64(headroom)
	}
	plan.RemoteHeadroomBytes = remaining
	if free >= target {
		return plan, nil
	}
	candidates, err := db.BoundedEvictionCandidates(now.Add(-pilotIdleTime), planCandidateLimit, PilotMaxBytes)
	if err != nil {
		return Plan{}, err
	}
	budget := plan.RemoteHeadroomBytes
	for _, region := range candidates {
		cost := region.RawBytes
		if len(plan.Candidates) > 0 {
			if budget < int64(sftpstore.UploadHeadroomBytes) {
				break
			}
			cost += int64(sftpstore.UploadHeadroomBytes)
		}
		if cost > budget || region.RawBytes > PilotMaxBytes-plan.EstimatedReclaimBytes {
			continue
		}
		budget -= cost
		plan.Candidates = append(plan.Candidates, Candidate{Key: region.Key, Bytes: region.RawBytes})
		plan.EstimatedReclaimBytes += region.RawBytes
	}
	plan.MoveBlockedByHeadroom = len(candidates) > 0 && len(plan.Candidates) == 0
	return plan, nil
}

func filesystemSpace(path string) (free, total uint64, err error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return 0, 0, err
	}
	defer unix.Close(fd)
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil {
		return 0, 0, err
	}
	if fs.Bsize <= 0 || fs.Bavail > math.MaxUint64/uint64(fs.Bsize) || fs.Blocks > math.MaxUint64/uint64(fs.Bsize) {
		return 0, 0, errors.New("invalid filesystem capacity")
	}
	return fs.Bavail * uint64(fs.Bsize), fs.Blocks * uint64(fs.Bsize), nil
}
