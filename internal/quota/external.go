package quota

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

// MeasureExternalRoots returns the logical bytes held under non-region
// directories that share a tier's quota, such as Git staging. It rejects
// symlinks, nested roots, cross-device mounts, and files that change during
// the scan. The caller must still coordinate writers through the quota index;
// a directory walk alone cannot enforce a hard cap against concurrent writes.
func MeasureExternalRoots(roots []string) (int64, error) {
	if len(roots) == 0 {
		return 0, errors.New("at least one external-usage root is required")
	}
	cleaned := make([]string, 0, len(roots))
	for _, root := range roots {
		if !filepath.IsAbs(root) {
			return 0, errors.New("external-usage roots must be absolute")
		}
		root = filepath.Clean(root)
		resolved, err := filepath.EvalSymlinks(root)
		if err != nil {
			return 0, err
		}
		if filepath.Clean(resolved) != root {
			return 0, errors.New("external-usage roots cannot traverse symlinks")
		}
		for _, previous := range cleaned {
			if overlaps(previous, root) {
				return 0, errors.New("external-usage roots must not overlap")
			}
		}
		cleaned = append(cleaned, root)
	}

	var total int64
	for _, root := range cleaned {
		rootInfo, err := os.Lstat(root)
		if err != nil {
			return 0, err
		}
		if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
			return 0, fmt.Errorf("external-usage root %q is not a real directory", root)
		}
		rootStat, ok := rootInfo.Sys().(*syscall.Stat_t)
		if !ok {
			return 0, errors.New("external-usage root has unsupported file metadata")
		}
		rootDevice := rootStat.Dev
		err = filepath.WalkDir(root, func(path string, _ os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			info, err := os.Lstat(path)
			if err != nil {
				return err
			}
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("external-usage tree contains symlink %q", path)
			}
			stat, ok := info.Sys().(*syscall.Stat_t)
			if !ok || stat.Dev != rootDevice {
				return fmt.Errorf("external-usage tree crosses a filesystem boundary at %q", path)
			}
			if info.IsDir() {
				return nil
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("external-usage tree contains a non-regular file %q", path)
			}
			size, err := stableSize(path, stat)
			if err != nil {
				return err
			}
			if size > math.MaxInt64-total {
				return errors.New("external-usage byte count overflows int64")
			}
			total += size
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	return total, nil
}

type UsageReporter interface {
	ReconcileExternalUsage(index.Tier, int64, time.Time) error
}

// RefreshTier2Usage scans configured staging roots and records the result in
// the shared index. The caller should schedule this more often than the
// index's external-usage freshness window.
func RefreshTier2Usage(reporter UsageReporter, roots []string, at time.Time) (int64, error) {
	if reporter == nil || at.IsZero() {
		return 0, errors.New("quota reporter and measurement time are required")
	}
	bytes, err := MeasureExternalRoots(roots)
	if err != nil {
		return 0, err
	}
	if err := reporter.ReconcileExternalUsage(index.USA, bytes, at); err != nil {
		return bytes, err
	}
	return bytes, nil
}

func stableSize(path string, expected *syscall.Stat_t) (int64, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return 0, err
	}
	defer syscall.Close(fd)
	var before, after syscall.Stat_t
	if err := syscall.Fstat(fd, &before); err != nil {
		return 0, err
	}
	if before.Mode&syscall.S_IFMT != syscall.S_IFREG || before.Dev != expected.Dev || before.Ino != expected.Ino || before.Size < 0 {
		return 0, fmt.Errorf("external-usage file changed during scan: %q", path)
	}
	if err := syscall.Fstat(fd, &after); err != nil {
		return 0, err
	}
	if before.Dev != after.Dev || before.Ino != after.Ino || before.Size != after.Size || before.Mtim != after.Mtim || before.Ctim != after.Ctim {
		return 0, fmt.Errorf("external-usage file changed during scan: %q", path)
	}
	return after.Size, nil
}

func overlaps(left, right string) bool {
	return left == right || within(left, right) || within(right, left)
}

func within(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}
