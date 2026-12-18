package transfer

import (
	"context"
	"errors"
	"fmt"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

// ChunkyGuard composes the live player/FUSE guard with FiestaChunky's
// cross-process task lock and holds both through source removal.
type ChunkyGuard struct {
	Base Guard
	Lock *chunkylock.Lock
}

func (g *ChunkyGuard) Acquire(ctx context.Context, key index.Key, paths []string) (Permit, error) {
	if g == nil || g.Base == nil || g.Lock == nil {
		return nil, errors.New("player/FUSE guard and Chunky task lock are required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lease, err := g.Lock.TryAcquire()
	if err != nil {
		return nil, fmt.Errorf("acquire Chunky writer barrier: %w", err)
	}
	permit, err := g.Base.Acquire(ctx, key, paths)
	if err != nil {
		if closeErr := lease.Close(); closeErr != nil {
			return nil, fmt.Errorf("release Chunky barrier: %w (base guard: %v)", closeErr, err)
		}
		return nil, err
	}
	if permit == nil {
		return nil, errors.Join(errors.New("player/FUSE guard returned no permit"), lease.Close())
	}
	return &chunkyPermit{Permit: permit, lease: lease}, nil
}

type chunkyPermit struct {
	Permit
	lease *chunkylock.Lease
}

func (p *chunkyPermit) Snapshot(ctx context.Context) (eviction.Evidence, error) {
	evidence, err := p.Permit.Snapshot(ctx)
	if err != nil {
		return eviction.Evidence{}, err
	}
	evidence.ChunkyBarrierHeld = true
	evidence.ChunkyBarrierAt = p.lease.AcquiredAt
	return evidence, nil
}

func (p *chunkyPermit) Close() error {
	return errors.Join(p.Permit.Close(), p.lease.Close())
}
