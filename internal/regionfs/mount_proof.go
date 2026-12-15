package regionfs

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// VerifyMount checks that this root is still mounted at the original location
// and that the supplied backing directory is the one used to construct it.
func (r *Root) VerifyMount(visible, backing string) error {
	r.mountMu.Lock()
	defer r.mountMu.Unlock()
	if r.mountID == 0 || visible != r.mountPoint || backing != r.backing {
		return errors.New("FUSE root does not match the recorded mount")
	}
	if err := r.VerifyBacking(); err != nil {
		return err
	}
	id, err := mountIdentity(visible)
	if err != nil {
		return err
	}
	if id != r.mountID {
		return errors.New("FUSE mount has been replaced")
	}
	return nil
}

// VerifyBacking checks that the backing directory still has its original identity.
func (r *Root) VerifyBacking() error {
	backing := r.backing
	var st unix.Stat_t
	if err := unix.Lstat(backing, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR ||
		uint64(st.Dev) != r.backingDev || st.Ino != r.backingIno {
		return errors.New("FUSE backing directory has been replaced")
	}
	resolved, err := filepath.EvalSymlinks(backing)
	if err != nil || resolved != backing {
		return errors.New("FUSE backing directory traverses symlinks")
	}
	return nil
}

func mountIdentity(path string) (uint64, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return 0, errors.New("mount point must be a clean absolute path")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return 0, errors.New("mount point must not traverse symlinks")
	}
	var stat unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW|unix.AT_STATX_DONT_SYNC, unix.STATX_MNT_ID, &stat); err != nil {
		return 0, fmt.Errorf("inspect mount identity: %w", err)
	}
	if stat.Mask&unix.STATX_MNT_ID == 0 || stat.Mnt_id == 0 {
		return 0, errors.New("kernel did not supply a mount identity")
	}
	var unique unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW|unix.AT_STATX_DONT_SYNC, unix.STATX_MNT_ID_UNIQUE, &unique); err != nil ||
		unique.Mask&unix.STATX_MNT_ID_UNIQUE == 0 || unique.Mnt_id == 0 {
		return 0, errors.New("kernel did not supply a unique mount identity")
	}
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return 0, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 4096), 1024*1024)
	for scanner.Scan() {
		left, right, ok := strings.Cut(scanner.Text(), " - ")
		if !ok {
			return 0, errors.New("invalid mountinfo")
		}
		fields, details := strings.Fields(left), strings.Fields(right)
		if len(fields) < 5 || len(details) < 2 {
			return 0, errors.New("invalid mountinfo fields")
		}
		id, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			return 0, err
		}
		if id == stat.Mnt_id {
			point := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`).Replace(fields[4])
			if point != path || details[0] != "fuse.fiesta-tiered" || details[1] != "fiesta-tiered" {
				return 0, errors.New("path is not the expected Fiesta FUSE mount")
			}
			return unique.Mnt_id, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return 0, errors.New("FUSE mount is absent from mountinfo")
}
