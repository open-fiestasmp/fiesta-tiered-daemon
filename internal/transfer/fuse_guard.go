package transfer

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

// FUSEGate excludes new operations on the mounted root. Existing file handles
// still require a descriptor scan under the held gate.
type FUSEGate interface {
	LockEvictionContext(context.Context) (func(), error)
}

// FUSEGuard holds the mount gate alongside the base player/Paper permit.
// Place DescriptorGuard outside this guard so its scan follows acquisition.
type FUSEGuard struct {
	Base Guard
	Gate FUSEGate
}

func (g *FUSEGuard) Acquire(ctx context.Context, key index.Key, paths []string) (Permit, error) {
	if g == nil || g.Base == nil || g.Gate == nil {
		return nil, errors.New("base guard and FUSE gate are required")
	}
	base, err := g.Base.Acquire(ctx, key, paths)
	if err != nil {
		return nil, err
	}
	if base == nil {
		return nil, errors.New("base guard returned no permit")
	}
	paper, ok := base.(PaperPermit)
	if !ok || paper.PaperPID() <= 0 {
		return nil, errors.Join(errors.New("base guard did not identify Paper"), base.Close())
	}
	unlock, err := g.Gate.LockEvictionContext(ctx)
	if err != nil || unlock == nil {
		if err == nil {
			err = errors.New("FUSE gate returned no lock")
		}
		return nil, errors.Join(err, base.Close())
	}
	return &fusePermit{PaperPermit: paper, unlock: unlock, at: time.Now()}, nil
}

type fusePermit struct {
	PaperPermit
	unlock   func()
	at       time.Time
	mu       sync.Mutex
	closed   bool
	closeErr error
}

func (p *fusePermit) Snapshot(ctx context.Context) (eviction.Evidence, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return eviction.Evidence{}, errors.New("FUSE permit is closed")
	}
	evidence, err := p.PaperPermit.Snapshot(ctx)
	if err != nil {
		return eviction.Evidence{}, err
	}
	evidence.EvictionGateHeld = true
	evidence.EvictionGateAt = p.at
	return evidence, nil
}

func (p *fusePermit) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		p.unlock()
		p.closeErr = p.PaperPermit.Close()
	}
	return p.closeErr
}
