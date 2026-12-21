//go:build linux

package tierdaemon

import (
	"context"
	"errors"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
)

var errNoRetirementCandidate = errors.New("no eligible retained copy")

func (r *Runtime) hasRetirementCandidate() (bool, error) {
	r.lifetime.RLock()
	defer r.lifetime.RUnlock()
	if r.closing || r.index == nil {
		return false, errors.New("runtime is not ready")
	}
	_, err := r.index.NextRetirementCandidate(time.Now().Add(-pilotIdleTime), PilotMaxBytes, index.Key{})
	if errors.Is(err, index.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Retire removes one retained remote duplicate after verifying the complete
// local copy under the same writer barriers used for a pilot. It is opt-in.
func (r *Runtime) Retire(ctx context.Context, key index.Key) (int64, error) {
	return r.retireRegion(ctx, key, pilotIdleTime)
}

func (r *Runtime) retireNext(ctx context.Context, after index.Key) (index.Key, int64, error) {
	if err := ctx.Err(); err != nil {
		return index.Key{}, 0, err
	}
	r.lifetime.RLock()
	if r.closing || r.index == nil {
		r.lifetime.RUnlock()
		return index.Key{}, 0, errors.New("runtime is not ready")
	}
	cutoff := time.Now().Add(-pilotIdleTime)
	record, err := r.index.NextRetirementCandidate(cutoff, PilotMaxBytes, after)
	if errors.Is(err, index.ErrNotFound) && after != (index.Key{}) {
		record, err = r.index.NextRetirementCandidate(cutoff, PilotMaxBytes, index.Key{})
	}
	r.lifetime.RUnlock()
	if errors.Is(err, index.ErrNotFound) {
		return index.Key{}, 0, errNoRetirementCandidate
	}
	if err != nil {
		return index.Key{}, 0, err
	}
	bytes, err := r.Retire(ctx, record.Key)
	return record.Key, bytes, err
}

func (r *Runtime) retireRegion(ctx context.Context, key index.Key, idleTTL time.Duration) (int64, error) {
	if r == nil {
		return 0, errors.New("runtime is required")
	}
	if idleTTL <= 0 {
		return 0, errors.New("positive retirement idle duration is required")
	}
	r.lifetime.RLock()
	defer r.lifetime.RUnlock()
	r.pilot.Lock()
	defer r.pilot.Unlock()
	if r.closing || !r.cfg.AllowPilot || !r.cfg.AllowRetirement || r.mounts == nil || r.offline != nil {
		return 0, errors.New("retirement is disabled or runtime is not ready")
	}
	if _, ok := r.roots[key.Dimension]; !ok {
		return 0, errors.New("invalid retirement dimension")
	}
	record, err := r.index.GetRetirement(key)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	guard := &transfer.RemoteQuotaGuard{Transport: r.cfg.Remote, AccountRoot: r.cfg.AccountRoot,
		Tier2LimitBytes: r.index.Tier2Limits().Hard, Base: r.writerGuard(key.Dimension)}
	retirer := &transfer.Retirer{Index: r.index, Store: r.store, Guard: guard,
		IdleTTL: idleTTL, MaxBytes: PilotMaxBytes}
	if err := retirer.Retire(ctx, r.cfg.Backing[key.Dimension], record); err != nil {
		return 0, err
	}
	return record.StoredBytes, nil
}
