// Package procscan reads the open files and file mappings of a Linux process.
package procscan

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

type Snapshot struct {
	At    time.Time
	Paths []string
}

// Scan requires a PID in the caller's PID namespace. The caller must hold the
// access barriers while scanning and using the result. A pidfd detects process
// exit or PID reuse during the scan.
func Scan(ctx context.Context, pid int) (Snapshot, error) {
	if pid <= 0 {
		return Snapshot{}, errors.New("a positive process ID is required")
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	pidfd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		return Snapshot{}, fmt.Errorf("open process handle: %w", err)
	}
	defer unix.Close(pidfd)
	observedAt := time.Now().UTC()

	root := filepath.Join("/proc", strconv.Itoa(pid))
	for _, path := range []string{"ns/mnt", "root"} {
		ours, err := os.Stat(filepath.Join("/proc/self", path))
		if err != nil {
			return Snapshot{}, fmt.Errorf("inspect current process %s: %w", path, err)
		}
		theirs, err := os.Stat(filepath.Join(root, path))
		if err != nil {
			return Snapshot{}, fmt.Errorf("inspect target process %s: %w", path, err)
		}
		if !os.SameFile(ours, theirs) {
			return Snapshot{}, fmt.Errorf("target process has a different %s", path)
		}
	}

	fdDir, err := os.Open(filepath.Join(root, "fd"))
	if err != nil {
		return Snapshot{}, fmt.Errorf("open process descriptor directory: %w", err)
	}
	defer fdDir.Close()
	entries, err := fdDir.ReadDir(-1)
	if err != nil {
		return Snapshot{}, fmt.Errorf("list process descriptors: %w", err)
	}
	paths := make(map[string]struct{})
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return Snapshot{}, err
		}
		path, err := os.Readlink(filepath.Join(root, "fd", entry.Name()))
		// A descriptor disappearing can have been duplicated to a new
		// number after the directory listing. Retry under the held barriers.
		if err != nil {
			return Snapshot{}, fmt.Errorf("read process descriptor: %w", err)
		}
		if filepath.IsAbs(path) {
			paths[path] = struct{}{}
		}
	}

	maps, err := os.Open(filepath.Join(root, "maps"))
	if err != nil {
		return Snapshot{}, fmt.Errorf("open process mappings: %w", err)
	}
	defer maps.Close()
	scanner := bufio.NewScanner(maps)
	scanner.Buffer(make([]byte, 4096), 1024*1024)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return Snapshot{}, err
		}
		path, err := mappingPath(scanner.Text())
		if err != nil {
			return Snapshot{}, err
		}
		if filepath.IsAbs(path) {
			paths[path] = struct{}{}
		}
	}
	if err := scanner.Err(); err != nil {
		return Snapshot{}, fmt.Errorf("read process mappings: %w", err)
	}
	poll := []unix.PollFd{{Fd: int32(pidfd), Events: unix.POLLIN}}
	if _, err := unix.Poll(poll, 0); err != nil {
		return Snapshot{}, fmt.Errorf("check process handle: %w", err)
	}
	if poll[0].Revents != 0 {
		return Snapshot{}, errors.New("target process exited during scan")
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}

	result := Snapshot{At: observedAt, Paths: make([]string, 0, len(paths))}
	for path := range paths {
		result.Paths = append(result.Paths, path)
	}
	sort.Strings(result.Paths)
	return result, nil
}

func mappingPath(line string) (string, error) {
	rest := line
	for i := 0; i < 5; i++ {
		rest = strings.TrimLeft(rest, " \t")
		end := strings.IndexAny(rest, " \t")
		if end < 0 {
			if i == 4 && rest != "" {
				return "", nil
			}
			return "", errors.New("malformed process mapping")
		}
		if end == 0 {
			return "", errors.New("malformed process mapping")
		}
		rest = rest[end:]
	}
	path := strings.TrimLeft(rest, " \t")
	// The kernel escapes newlines in maps, making the path ambiguous.
	if strings.Contains(path, `\012`) {
		return "", errors.New("ambiguous process mapping path")
	}
	return path, nil
}
