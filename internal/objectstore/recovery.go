package objectstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/localspace"
)

type sourceLease struct {
	unlock func()
	once   sync.Once
}

func (l *sourceLease) Close() error {
	l.once.Do(l.unlock)
	return nil
}

// HoldVerified prevents this process's object operations from removing the
// verified source until the lease closes. Other processes require their own
// writer coordination.
func (s *Store) HoldVerified(ctx context.Context, ref localspace.Reference) (localspace.SourceLease, error) {
	if ref.Source != "local" || !validHash(ref.BundleSHA256) {
		return nil, errors.New("a trusted local object reference is required")
	}
	key := index.Key{Dimension: ref.Dimension, RegionX: ref.RegionX, RegionZ: ref.RegionZ}
	if err := validateKey(key); err != nil {
		return nil, err
	}
	unlock, err := s.lock(ctx, key)
	if err != nil {
		return nil, err
	}
	path, err := s.checkedObjectPath(key)
	if err != nil {
		unlock()
		return nil, err
	}
	manifest, err := verifyObject(ctx, path, key)
	if err != nil || manifest.BundleSHA256 != strings.ToLower(ref.BundleSHA256) {
		unlock()
		if err != nil {
			return nil, fmt.Errorf("verify local recovery source: %w", err)
		}
		return nil, errors.New("local recovery source differs from the trusted hash")
	}
	return &sourceLease{unlock: unlock}, nil
}
