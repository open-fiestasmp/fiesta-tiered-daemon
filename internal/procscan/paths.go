package procscan

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
)

// Mount maps the path seen by Paper to the backing path used by the mover.
// The caller must verify the actual mount topology before using the mapping.
type Mount struct {
	Visible string
	Backing string
}

// WithMounts translates a snapshot without changing its measurement time.
// Unmapped paths are retained. Deleted descriptors remain marked as deleted.
func (s Snapshot) WithMounts(mounts []Mount) (Snapshot, error) {
	if len(mounts) == 0 {
		return Snapshot{}, errors.New("at least one verified mount mapping is required")
	}
	for i, mount := range mounts {
		for _, path := range []string{mount.Visible, mount.Backing} {
			if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
				return Snapshot{}, errors.New("mount paths must be clean absolute directories")
			}
		}
		for _, previous := range mounts[:i] {
			if within(mount.Visible, previous.Visible) || within(previous.Visible, mount.Visible) ||
				within(mount.Backing, previous.Backing) || within(previous.Backing, mount.Backing) {
				return Snapshot{}, errors.New("mount paths overlap")
			}
		}
	}
	result := Snapshot{At: s.At, Paths: make([]string, 0, len(s.Paths))}
	for _, path := range s.Paths {
		name, deleted := strings.CutSuffix(path, " (deleted)")
		if !filepath.IsAbs(name) || filepath.Clean(name) != name {
			return Snapshot{}, fmt.Errorf("invalid process path %q", name)
		}
		for _, mount := range mounts {
			if within(name, mount.Visible) {
				relative, err := filepath.Rel(mount.Visible, name)
				if err != nil {
					return Snapshot{}, err
				}
				name = filepath.Join(mount.Backing, relative)
				break
			}
		}
		if deleted {
			name += " (deleted)"
		}
		result.Paths = append(result.Paths, name)
	}
	return result, nil
}

func within(path, root string) bool {
	return path == root || strings.HasPrefix(path, root+string(filepath.Separator))
}
