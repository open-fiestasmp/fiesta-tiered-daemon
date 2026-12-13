package sftpstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"strings"
	"sync"
	"time"
)

const usageRecheckWorkers = 8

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
// other files under the Fiesta account root. It is a read-only logical-size
// snapshot, not allocated-block usage or a quota; writers must still coordinate
// with the index or an OS quota.
func (s *Store) MeasureAccountUsage(ctx context.Context, accountRoot string) (Usage, error) {
	if !path.IsAbs(s.root) || path.Clean(s.root) != s.root || !path.IsAbs(accountRoot) || path.Clean(accountRoot) != accountRoot || accountRoot == "/" || !withinOrEqual(accountRoot, s.root) {
		return Usage{}, errors.New("clean account root must contain the Tier 2 root")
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
	if err := recheckUsageFiles(ctx, remote, observations); err != nil {
		return Usage{}, err
	}
	usage.FreeBytes, err = remote.FreeBytes(accountRoot)
	if err != nil {
		return Usage{}, fmt.Errorf("measure shared filesystem free space: %w", err)
	}
	usage.MeasuredAt = time.Now().UTC()
	return usage, nil
}

func recheckUsageFiles(ctx context.Context, remote remoteFS, observations []usageObservation) error {
	if len(observations) == 0 {
		return ctx.Err()
	}
	workerCount := min(usageRecheckWorkers, len(observations))
	jobs := make(chan usageObservation)
	stopped := make(chan struct{})
	var workers sync.WaitGroup
	var firstErr error
	var errOnce sync.Once
	for range workerCount {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for observed := range jobs {
				if ctx.Err() != nil {
					return
				}
				current, err := remote.Lstat(observed.path)
				if err == nil && !sameUsageFile(observed.info, current) {
					err = fmt.Errorf("usage entry changed before measurement completed: %q", observed.path)
				}
				if err != nil {
					errOnce.Do(func() {
						firstErr = err
						close(stopped)
					})
					return
				}
			}
		}()
	}

send:
	for _, observed := range observations {
		select {
		case jobs <- observed:
		case <-stopped:
			break send
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	workers.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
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
		info := entry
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
		*observations = append(*observations, usageObservation{path: filename, info: info})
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
