package sftpstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"strings"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
)

// Usage contains logical file sizes; FreeBytes is filesystem free space.
type Usage struct {
	Tier2LogicalBytes    int64
	ExternalLogicalBytes int64
	Files                int64
	FreeBytes            uint64
	MeasuredAt           time.Time
}

type usageObservation struct {
	path string
	info os.FileInfo
}

// MeasureAccountUsage measures the configured Tier 2 root separately from
// other files under the Fiesta account root. A dedicated volume instead uses
// its enforced capacity, including filesystem overhead, and measures the
// account's other allocated files without walking the mounted region store.
func (s *Store) MeasureAccountUsage(ctx context.Context, accountRoot string) (Usage, error) {
	if !path.IsAbs(s.root) || path.Clean(s.root) != s.root || !path.IsAbs(accountRoot) || path.Clean(accountRoot) != accountRoot || accountRoot == "/" || !withinOrEqual(accountRoot, s.root) {
		return Usage{}, errors.New("clean account root must contain the Tier 2 root")
	}
	if s.quotaConfig != nil && s.quotaConfig.QuotaVolumeImage != "" {
		proof, err := osquota.CollectRemoteQuota(ctx, *s.quotaConfig, accountRoot, s.tier2Limits.Hard)
		if err != nil {
			return Usage{}, err
		}
		remote, err := s.connect(ctx)
		if err != nil {
			return Usage{}, err
		}
		defer remote.Close()
		free, err := remote.FreeBytes(path.Dir(s.quotaConfig.QuotaVolumeImage))
		if err != nil {
			return Usage{}, fmt.Errorf("measure shared filesystem free space: %w", err)
		}
		return Usage{Tier2LogicalBytes: proof.UsedBytes(), ExternalLogicalBytes: proof.ExternalBytes(),
			FreeBytes: free, MeasuredAt: proof.MeasuredAt()}, nil
	}
	remote, err := s.connect(ctx)
	if err != nil {
		return Usage{}, err
	}
	defer remote.Close()

	rootInfo, err := remote.Lstat(accountRoot)
	if err != nil {
		return Usage{}, err
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return Usage{}, errors.New("account root is not a real directory")
	}
	usage := Usage{}
	var observations []usageObservation
	if err := scanAccount(ctx, remote, accountRoot, s.root, &usage, &observations); err != nil {
		return Usage{}, err
	}
	for _, observed := range observations {
		if err := ctx.Err(); err != nil {
			return Usage{}, err
		}
		current, err := remote.Lstat(observed.path)
		if err != nil {
			return Usage{}, err
		}
		if !sameUsageFile(observed.info, current) {
			return Usage{}, fmt.Errorf("usage entry changed before measurement completed: %q", observed.path)
		}
	}
	usage.FreeBytes, err = remote.FreeBytes(accountRoot)
	if err != nil {
		return Usage{}, fmt.Errorf("measure shared filesystem free space: %w", err)
	}
	usage.MeasuredAt = time.Now().UTC()
	return usage, nil
}

func scanAccount(ctx context.Context, remote remoteFS, current, tierRoot string, usage *Usage, observations *[]usageObservation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	before, err := remote.Lstat(current)
	if err != nil {
		return err
	}
	if !before.IsDir() || before.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("usage tree contains a non-directory path %q", current)
	}
	*observations = append(*observations, usageObservation{path: current, info: before})
	entries, err := remote.ReadDir(current)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := entry.Name()
		if name == "" || name == "." || name == ".." || strings.Contains(name, "/") {
			return fmt.Errorf("usage tree has an unsafe entry under %q", current)
		}
		filename := path.Join(current, name)
		info, err := remote.Lstat(filename)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("usage tree contains a symlink at %q", filename)
		}
		if info.IsDir() {
			if err := scanAccount(ctx, remote, filename, tierRoot, usage, observations); err != nil {
				return err
			}
			continue
		}
		if !info.Mode().IsRegular() || info.Size() < 0 {
			return fmt.Errorf("usage tree contains a non-regular file at %q", filename)
		}
		file, err := remote.Open(filename)
		if err != nil {
			return err
		}
		opened, statErr := file.Stat()
		closeErr := file.Close()
		if statErr != nil {
			return statErr
		}
		if closeErr != nil {
			return closeErr
		}
		after, err := remote.Lstat(filename)
		if err != nil {
			return err
		}
		if !sameUsageFile(info, opened) || !sameUsageFile(opened, after) {
			return fmt.Errorf("usage file changed during measurement: %q", filename)
		}
		*observations = append(*observations, usageObservation{path: filename, info: after})
		if usage.Files == math.MaxInt64 {
			return errors.New("usage file count overflows int64")
		}
		usage.Files++
		if withinOrEqual(tierRoot, filename) {
			if info.Size() > math.MaxInt64-usage.Tier2LogicalBytes {
				return errors.New("Tier 2 usage overflows int64")
			}
			usage.Tier2LogicalBytes += info.Size()
		} else {
			if info.Size() > math.MaxInt64-usage.ExternalLogicalBytes {
				return errors.New("external usage overflows int64")
			}
			usage.ExternalLogicalBytes += info.Size()
		}
	}
	after, err := remote.Lstat(current)
	if err != nil {
		return err
	}
	if !sameUsageFile(before, after) {
		return fmt.Errorf("usage directory changed during measurement: %q", current)
	}
	return nil
}

func sameUsageFile(left, right os.FileInfo) bool {
	return left != nil && right != nil && left.Mode() == right.Mode() && left.Size() == right.Size() && left.ModTime().Equal(right.ModTime())
}

func withinOrEqual(root, candidate string) bool {
	return candidate == root || strings.HasPrefix(candidate, strings.TrimSuffix(root, "/")+"/")
}
