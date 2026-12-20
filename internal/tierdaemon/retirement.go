//go:build linux

package tierdaemon

import (
	"context"
	"errors"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
)

// Retire removes one retained remote duplicate after verifying the complete
// local copy under the same writer barriers used for a pilot. It is opt-in.
func (r *Runtime) Retire(ctx context.Context, key index.Key) (int64, error) {
	if r == nil {
		return 0, errors.New("runtime is required")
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
		IdleTTL: pilotIdleTime, MaxBytes: PilotMaxBytes}
	if err := retirer.Retire(ctx, r.cfg.Backing[key.Dimension], record); err != nil {
		return 0, err
	}
	return record.StoredBytes, nil
}
