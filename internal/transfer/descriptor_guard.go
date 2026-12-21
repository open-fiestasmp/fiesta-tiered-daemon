package transfer

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/procscan"
)

// PaperPermit identifies the Paper process covered by the held player and
// FUSE barriers. The provider must verify the process and mount mappings and
// prevent a replacement Paper instance from opening the backing files while
// the permit is held. It must also prevent relevant descriptor duplication
// or reuse from hiding an existing handle during the scan.
type PaperPermit interface {
	Permit
	PaperPID() int
}

// DescriptorGuard adds a Linux descriptor and mapping scan to a held Paper
// permit. Mounts must be verified by the base guard against its locked roots.
type DescriptorGuard struct {
	Base   Guard
	Mounts []procscan.Mount
}

func (g *DescriptorGuard) Acquire(ctx context.Context, key index.Key, paths []string) (Permit, error) {
	if g == nil || g.Base == nil || len(paths) == 0 {
		return nil, errors.New("Paper guard and bundle paths are required")
	}
	if _, err := (procscan.Snapshot{}).WithMounts(g.Mounts); err != nil {
		return nil, err
	}
	for _, path := range paths {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path {
			return nil, errors.New("bundle path must be clean and absolute")
		}
		covered := false
		for _, mount := range g.Mounts {
			relative, err := filepath.Rel(mount.Backing, path)
			if err == nil && relative != "." && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
				covered = true
				break
			}
		}
		if !covered {
			return nil, errors.New("bundle path is outside the verified backing roots")
		}
	}
	permit, err := g.Base.Acquire(ctx, key, paths)
	if err != nil {
		return nil, err
	}
	paper, ok := permit.(PaperPermit)
	if !ok || paper == nil || paper.PaperPID() <= 0 {
		if permit != nil {
			return nil, errors.Join(errors.New("held guard did not identify Paper"), permit.Close())
		}
		return nil, errors.New("held guard did not identify Paper")
	}
	return &descriptorPermit{PaperPermit: paper, mounts: append([]procscan.Mount(nil), g.Mounts...)}, nil
}

type descriptorPermit struct {
	PaperPermit
	mounts []procscan.Mount
}

func (p *descriptorPermit) Snapshot(ctx context.Context) (eviction.Evidence, error) {
	evidence, err := p.PaperPermit.Snapshot(ctx)
	if err != nil {
		return eviction.Evidence{}, err
	}
	files, err := procscan.Scan(ctx, p.PaperPID())
	if err != nil {
		return eviction.Evidence{}, fmt.Errorf("scan Paper descriptors: %w", err)
	}
	files, err = files.WithMounts(p.mounts)
	if err != nil {
		return eviction.Evidence{}, err
	}
	evidence.FDScanAt = files.At
	evidence.FDScanVerified = true
	evidence.OpenFDPaths = append(evidence.OpenFDPaths, files.Paths...)
	return evidence, nil
}
