package sftpstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
)

type sourceLease struct {
	unlock func()
	once   sync.Once
}

func (l *sourceLease) Close() error {
	l.once.Do(l.unlock)
	return nil
}

// HoldVerified serializes this store's operations on the verified remote
// object until the lease closes. Other writers must share the same barrier.
func (s *Store) HoldVerified(ctx context.Context, ref localspace.Reference) (localspace.SourceLease, error) {
	if ref.Source != "tier2" || !validHash(ref.BundleSHA256) {
		return nil, errors.New("a trusted Tier 2 object reference is required")
	}
	key := index.Key{Dimension: ref.Dimension, RegionX: ref.RegionX, RegionZ: ref.RegionZ}
	if err := validKey(key); err != nil {
		return nil, err
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return nil, err
	}
	remote, err := s.connect(ctx)
	if err != nil {
		unlock()
		return nil, err
	}
	defer remote.Close()
	path, err := s.checkedObjectPath(remote, key)
	if err != nil {
		unlock()
		return nil, err
	}
	manifest, err := verifyRemote(ctx, remote, path, key)
	if err != nil || manifest.BundleSHA256 != strings.ToLower(ref.BundleSHA256) {
		unlock()
		if err != nil {
			return nil, fmt.Errorf("verify Tier 2 recovery source: %w", err)
		}
		return nil, errors.New("Tier 2 recovery source differs from the trusted hash")
	}
	if s.quotaConfig != nil {
		if err := osquota.SyncRemoteVolume(ctx, *s.quotaConfig, s.root, path, s.tier2Limits.Hard); err != nil {
			unlock()
			return nil, err
		}
	}
	return &sourceLease{unlock: unlock}, nil
}
