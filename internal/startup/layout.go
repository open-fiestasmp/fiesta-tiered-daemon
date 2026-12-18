//go:build linux

package startup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"golang.org/x/sys/unix"
)

var layoutDimensions = []string{"overworld", "nether", "end"}
var layoutComponents = []string{"region", "entities", "poi"}

// Layout names existing visible and empty backing dimension directories.
// State must be private and on the same filesystem as the directories.
type Layout struct {
	State   string            `json:"state_directory"`
	Visible map[string]string `json:"visible"`
	Backing map[string]string `json:"backing"`
}

type layoutID struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

type layoutEntry struct {
	Original    layoutID `json:"original"`
	Placeholder layoutID `json:"placeholder"`
}

type layoutJournal struct {
	Version int               `json:"version"`
	Visible map[string]string `json:"visible"`
	Backing map[string]string `json:"backing"`
	Entries []layoutEntry     `json:"entries"`
}

type layoutPaths struct{ visible, backing, spare string }

// GuardRoot identifies the directory containing the original terrain during a
// partially completed relocation. Call with the lifecycle lock held.
func (l Layout) GuardRoot() (string, error) {
	if err := validateLayout(l); err != nil {
		return "", err
	}
	if err := rejectLayoutMounts(l); err != nil {
		return "", err
	}
	journal, err := readLayoutJournal(filepath.Join(l.State, "layout-journal.json"))
	if errors.Is(err, os.ErrNotExist) {
		return l.Visible["overworld"], nil
	}
	if err != nil {
		return "", err
	}
	if journal.Version != 1 || !reflect.DeepEqual(journal.Visible, l.Visible) ||
		!reflect.DeepEqual(journal.Backing, l.Backing) || len(journal.Entries) != len(layoutDimensions)*len(layoutComponents) {
		return "", errors.New("layout journal does not match this configuration")
	}
	phase, err := layoutPhase(layoutPathsFor(l)[0], journal.Entries[0])
	if err != nil {
		return "", err
	}
	if phase == 0 {
		return l.Visible["overworld"], nil
	}
	return l.Backing["overworld"], nil
}

// RelocateLayout moves directories by same-filesystem rename while the caller
// holds the daemon lifecycle lock and the offline writer guard. A durable journal
// makes each step resumable. Rollback is allowed only before a runtime index
// exists, since an indexed world may already have remote-only regions.
func RelocateLayout(ctx context.Context, owner *Owner, guard BootstrapGuard, layout Layout, rollback bool) error {
	return relocateLayout(ctx, owner, guard, layout, rollback, renameLayout)
}

func relocateLayout(ctx context.Context, owner *Owner, guard BootstrapGuard, layout Layout, rollback bool, rename func(string, string) error) (err error) {
	if guard == nil || rename == nil {
		return errors.New("offline guard and rename function are required")
	}
	if err := validateLayout(layout); err != nil {
		return err
	}
	lease, err := owner.Hold()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lease.Close()) }()
	root, err := layout.GuardRoot()
	if err != nil {
		return err
	}
	permit, err := guard.AcquireOffline(ctx, root, index.Key{Dimension: "overworld"})
	if err != nil || permit == nil {
		return errors.Join(errors.New("offline writer guard is required"), err)
	}
	defer func() { err = errors.Join(err, permit.Close()) }()
	if err := rejectLayoutMounts(layout); err != nil {
		return err
	}
	for _, name := range []string{"region-index.db", "region-index.db-wal", "region-index.db-shm",
		"region-index.db-journal", "space.db", "space.db-wal", "space.db-shm", "space.db-journal", "tier-control.sock"} {
		if _, err := os.Lstat(filepath.Join(layout.State, name)); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%s exists or cannot be inspected; recover the runtime before changing layout", name)
		}
	}
	journalPath := filepath.Join(layout.State, "layout-journal.json")
	journal, err := readLayoutJournal(journalPath)
	if errors.Is(err, os.ErrNotExist) {
		if rollback {
			return errors.New("no layout journal exists for rollback")
		}
		journal, err = createLayoutJournal(layout, journalPath)
	}
	if err != nil {
		return err
	}
	if journal.Version != 1 || !reflect.DeepEqual(journal.Visible, layout.Visible) ||
		!reflect.DeepEqual(journal.Backing, layout.Backing) || len(journal.Entries) != len(layoutDimensions)*len(layoutComponents) {
		return errors.New("layout journal does not match this configuration")
	}
	paths := layoutPathsFor(layout)
	for i, entry := range journal.Entries {
		if _, err := layoutPhase(paths[i], entry); err != nil {
			return err
		}
	}
	for step := range paths {
		if err := ctx.Err(); err != nil {
			return err
		}
		i := step
		if rollback {
			i = len(paths) - 1 - step
		}
		p, entry := paths[i], journal.Entries[i]
		phase, err := layoutPhase(p, entry)
		if err != nil {
			return err
		}
		for (!rollback && phase != 2) || (rollback && phase != 0) {
			var move [2]string
			switch {
			case !rollback && phase == 0:
				move = [2]string{p.visible, p.backing}
			case !rollback && phase == 1:
				move = [2]string{p.spare, p.visible}
			case rollback && phase == 2:
				move = [2]string{p.visible, p.spare}
			case rollback && phase == 1:
				move = [2]string{p.backing, p.visible}
			default:
				return errors.New("unexpected layout phase")
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := rename(move[0], move[1]); err != nil {
				return fmt.Errorf("move layout directory: %w", err)
			}
			next, err := layoutPhase(p, entry)
			if err != nil || (!rollback && next != phase+1) || (rollback && next != phase-1) {
				return errors.Join(errors.New("layout did not advance as expected"), err)
			}
			phase = next
			if err := ctx.Err(); err != nil {
				return err
			}
		}
	}
	// A previous invocation may have stopped after rename but before fsync.
	for _, p := range paths {
		if err := errors.Join(syncLayoutDir(filepath.Dir(p.visible)), syncLayoutDir(filepath.Dir(p.backing)),
			syncLayoutDir(filepath.Dir(p.spare))); err != nil {
			return err
		}
	}
	return nil
}

func validateLayout(l Layout) error {
	if len(l.Visible) != len(layoutDimensions) || len(l.Backing) != len(layoutDimensions) {
		return errors.New("all visible and backing dimensions are required")
	}
	paths := []string{l.State}
	for _, dim := range layoutDimensions {
		paths = append(paths, l.Visible[dim], l.Backing[dim])
	}
	var device uint64
	seen := make(map[layoutID]bool)
	for i, path := range paths {
		id, err := layoutIdentity(path)
		if err != nil {
			return fmt.Errorf("layout directory %d: %w", i, err)
		}
		if i == 0 {
			device = id.Device
			var st unix.Stat_t
			if err := unix.Lstat(path, &st); err != nil || st.Mode&0777 != 0700 || st.Uid != uint32(os.Geteuid()) {
				return errors.New("layout state must be private and owned")
			}
		} else if id.Device != device {
			return errors.New("layout directories must share one filesystem")
		}
		if seen[id] {
			return errors.New("layout directories cannot alias each other")
		}
		seen[id] = true
		for _, other := range paths[:i] {
			if path == other || strings.HasPrefix(path, other+"/") || strings.HasPrefix(other, path+"/") {
				return errors.New("layout directories must be disjoint")
			}
		}
	}
	return nil
}

func layoutPathsFor(l Layout) []layoutPaths {
	var paths []layoutPaths
	for _, dim := range layoutDimensions {
		for _, component := range layoutComponents {
			paths = append(paths, layoutPaths{
				visible: filepath.Join(l.Visible[dim], component), backing: filepath.Join(l.Backing[dim], component),
				spare: filepath.Join(l.State, "layout-placeholders", dim+"-"+component),
			})
		}
	}
	return paths
}

func layoutIdentity(path string) (layoutID, error) {
	if !filepath.IsAbs(path) || path == "/" || filepath.Clean(path) != path {
		return layoutID{}, errors.New("clean absolute directory required")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return layoutID{}, errors.New("directory must exist without symlinks")
	}
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return layoutID{}, errors.New("real directory required")
	}
	return layoutID{Device: uint64(st.Dev), Inode: st.Ino}, nil
}

// A mount anywhere within a moved directory makes a rename unsafe.
func rejectLayoutMounts(layout Layout) error {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	decode := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	var paths []string
	for _, dim := range layoutDimensions {
		paths = append(paths, layout.Visible[dim], layout.Backing[dim])
	}
	paths = append(paths, filepath.Join(layout.State, "layout-placeholders"))
	for _, line := range strings.Split(string(data), "\n") {
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 6 {
			return errors.New("invalid mount table")
		}
		mount := decode.Replace(fields[4])
		for _, path := range paths {
			if mount == path || strings.HasPrefix(mount, path+"/") {
				return errors.New("layout contains a mounted directory")
			}
		}
	}
	return nil
}

func layoutPhase(p layoutPaths, entry layoutEntry) (int, error) {
	if entry.Original == entry.Placeholder || entry.Original.Inode == 0 || entry.Placeholder.Inode == 0 {
		return 0, errors.New("invalid layout identities")
	}
	ids := make([]layoutID, 3)
	for i, path := range []string{p.visible, p.backing, p.spare} {
		if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return 0, err
		}
		id, err := layoutIdentity(path)
		if err != nil {
			return 0, err
		}
		ids[i] = id
		if id == entry.Placeholder {
			children, err := os.ReadDir(path)
			if err != nil || len(children) != 0 {
				return 0, errors.New("layout placeholder is not empty")
			}
		}
	}
	zero := layoutID{}
	switch {
	case ids[0] == entry.Original && ids[1] == zero && ids[2] == entry.Placeholder:
		return 0, nil
	case ids[0] == zero && ids[1] == entry.Original && ids[2] == entry.Placeholder:
		return 1, nil
	case ids[0] == entry.Placeholder && ids[1] == entry.Original && ids[2] == zero:
		return 2, nil
	default:
		return 0, errors.New("layout directory identity changed; inspect before continuing")
	}
}

func renameLayout(from, to string) error {
	if err := unix.Renameat2(unix.AT_FDCWD, from, unix.AT_FDCWD, to, unix.RENAME_NOREPLACE); err != nil {
		return err
	}
	return errors.Join(syncLayoutDir(filepath.Dir(from)), syncLayoutDir(filepath.Dir(to)))
}

func syncLayoutDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func createLayoutJournal(layout Layout, journalPath string) (layoutJournal, error) {
	journal := layoutJournal{Version: 1, Visible: layout.Visible, Backing: layout.Backing}
	paths := layoutPathsFor(layout)
	var original []layoutID
	for _, p := range paths {
		id, err := layoutIdentity(p.visible)
		if err != nil {
			return journal, err
		}
		parent, err := layoutIdentity(filepath.Dir(p.backing))
		if err != nil || id.Device != parent.Device {
			return journal, errors.New("original and backing directories must share a filesystem")
		}
		if _, err := os.Lstat(p.backing); !errors.Is(err, os.ErrNotExist) {
			return journal, errors.New("backing component already exists")
		}
		original = append(original, id)
	}
	parent := filepath.Join(layout.State, "layout-placeholders")
	if err := os.Mkdir(parent, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return journal, err
	}
	if _, err := layoutIdentity(parent); err != nil {
		return journal, err
	}
	var parentStat unix.Stat_t
	if err := unix.Lstat(parent, &parentStat); err != nil || parentStat.Mode&0777 != 0700 ||
		parentStat.Uid != uint32(os.Geteuid()) {
		return journal, errors.New("placeholder directory must be private and owned")
	}
	for i, p := range paths {
		var st unix.Stat_t
		if err := unix.Lstat(p.visible, &st); err != nil || st.Uid != uint32(os.Geteuid()) {
			return journal, errors.New("original directory must be owned by the current user")
		}
		if err := os.Mkdir(p.spare, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return journal, err
		}
		id, err := layoutIdentity(p.spare)
		if err != nil || id.Device != original[i].Device {
			return journal, errors.New("invalid placeholder directory")
		}
		var spare unix.Stat_t
		children, readErr := os.ReadDir(p.spare)
		if err := unix.Lstat(p.spare, &spare); err != nil || spare.Uid != st.Uid ||
			readErr != nil || len(children) != 0 {
			return journal, errors.New("placeholder must be empty and owned")
		}
		if spare.Gid != st.Gid {
			if err := os.Chown(p.spare, int(st.Uid), int(st.Gid)); err != nil {
				return journal, err
			}
		}
		if err := os.Chmod(p.spare, os.FileMode(st.Mode&0777)); err != nil {
			return journal, err
		}
		if err := syncLayoutDir(p.spare); err != nil {
			return journal, err
		}
		journal.Entries = append(journal.Entries, layoutEntry{Original: original[i], Placeholder: id})
	}
	if err := errors.Join(syncLayoutDir(parent), syncLayoutDir(layout.State)); err != nil {
		return journal, err
	}
	data, err := json.Marshal(journal)
	if err != nil {
		return journal, err
	}
	tmp, err := os.CreateTemp(layout.State, ".layout-journal-")
	if err != nil {
		return journal, err
	}
	defer os.Remove(tmp.Name())
	_, writeErr := tmp.Write(data)
	if writeErr == nil {
		writeErr = tmp.Sync()
	}
	if err := errors.Join(writeErr, tmp.Close()); err != nil {
		return journal, err
	}
	if err := unix.Renameat2(unix.AT_FDCWD, tmp.Name(), unix.AT_FDCWD, journalPath, unix.RENAME_NOREPLACE); err != nil {
		return journal, err
	}
	return journal, syncLayoutDir(layout.State)
}

func readLayoutJournal(path string) (layoutJournal, error) {
	var journal layoutJournal
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return journal, err
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Mode&0777 != 0600 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return journal, errors.New("unsafe layout journal")
	}
	data, err := io.ReadAll(io.LimitReader(f, 32*1024+1))
	if err != nil || len(data) > 32*1024 {
		return journal, errors.New("invalid layout journal")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&journal); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return journal, errors.New("invalid layout journal")
	}
	return journal, nil
}
