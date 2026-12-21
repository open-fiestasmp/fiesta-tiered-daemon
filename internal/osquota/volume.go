package osquota

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"golang.org/x/crypto/ssh"
)

// CollectRemoteQuota uses the configured enforcement mechanism. An image
// configuration never falls back to a filesystem-wide quota.
func CollectRemoteQuota(ctx context.Context, config sftptransport.Config, accountRoot string, limit int64) (Proof, error) {
	if config.QuotaVolumeImage == "" && config.QuotaDriverSHA256 == "" {
		return CollectRemoteBtrfsSimpleQuota(ctx, config, accountRoot, limit)
	}
	if err := config.Validate(); err != nil {
		return Proof{}, err
	}
	mount := path.Join(path.Dir(config.QuotaVolumeImage), "mount")
	if limit <= 0 || accountRoot != path.Join(mount, "regions") || config.Root != accountRoot {
		return Proof{}, errors.New("volume quota requires the dedicated mounted regions directory")
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	client, err := sftptransport.DialSSH(ctx, config)
	if err != nil {
		return Proof{}, err
	}
	defer client.Close()
	return collectVolume(ctx, client, config, accountRoot, limit, true)
}

// DialVerifiedVolume verifies the pinned volume and opens SFTP on the same
// authenticated connection. The returned session owns that connection.
func DialVerifiedVolume(ctx context.Context, config sftptransport.Config, accountRoot string, limit int64) (*sftptransport.Session, error) {
	client, err := DialVerifiedSSH(ctx, config, accountRoot, limit)
	if err != nil {
		return nil, err
	}
	return sftptransport.OpenSFTP(ctx, client, config.Root)
}

// DialVerifiedSSH returns a pinned connection after checking the dedicated
// volume. The caller owns the connection.
func DialVerifiedSSH(ctx context.Context, config sftptransport.Config, accountRoot string, limit int64) (*ssh.Client, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	mount := path.Join(path.Dir(config.QuotaVolumeImage), "mount")
	if config.QuotaVolumeImage == "" || limit <= 0 || accountRoot != path.Join(mount, "regions") || config.Root != accountRoot {
		return nil, errors.New("volume quota requires the dedicated mounted regions directory")
	}
	verifyCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	client, err := sftptransport.DialSSH(verifyCtx, config)
	if err == nil {
		_, err = collectVolume(verifyCtx, client, config, accountRoot, limit, false)
	}
	cancel()
	if err != nil {
		if client != nil {
			_ = client.Close()
		}
		return nil, err
	}
	return client, nil
}

func collectVolume(ctx context.Context, client *ssh.Client, config sftptransport.Config, accountRoot string, limit int64, includeAccount bool) (Proof, error) {
	stop := context.AfterFunc(ctx, func() { _ = client.Close() })
	defer stop()
	runner := remoteRunner{client: client}
	probe := volumeProbe
	if includeAccount {
		probe = strings.Replace(probe, volumeResult, accountVolumeResult, 1)
	}
	output, err := runner.Run(ctx, "/usr/bin/python3", "-c", probe, config.QuotaVolumeImage, accountRoot, config.QuotaDriverSHA256, fmtLimit(limit))
	if err != nil {
		return Proof{}, errors.New("remote volume quota could not be verified")
	}
	var used, external int64
	if includeAccount {
		used, external, err = parseAccountVolumeUsage(output, limit)
	} else {
		used, err = parseVolumeUsage(output, limit)
	}
	if err != nil {
		return Proof{}, err
	}
	if err := ctx.Err(); err != nil {
		return Proof{}, err
	}
	return Proof{path: accountRoot, tierRoot: config.Root, authority: config.Authority(),
		limitBytes: limit, usedBytes: used, externalBytes: external, measuredAt: time.Now()}, nil
}

func fmtLimit(limit int64) string {
	return strconv.FormatInt(limit, 10)
}

// SyncRemoteVolume flushes the published object and its directory entries to
// the image before the caller permits removal of the local copy.
func SyncRemoteVolume(ctx context.Context, config sftptransport.Config, root, object string, limit int64) error {
	if config.QuotaVolumeImage == "" {
		return nil
	}
	if err := config.Validate(); err != nil {
		return err
	}
	mount := path.Join(path.Dir(config.QuotaVolumeImage), "mount")
	if root != path.Join(mount, "regions") || config.Root != root ||
		!strings.HasPrefix(object, root+"/objects/") || path.Clean(object) != object {
		return errors.New("invalid volume sync path")
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	client, err := sftptransport.DialSSH(ctx, config)
	if err != nil {
		return err
	}
	defer client.Close()
	stop := context.AfterFunc(ctx, func() { _ = client.Close() })
	defer stop()
	probe := strings.Replace(volumeProbe, "sys.argv[1:]", "sys.argv[1:5]", 1) + volumeSync
	output, err := (remoteRunner{client: client}).Run(ctx, "/usr/bin/python3", "-c", probe,
		config.QuotaVolumeImage, root, config.QuotaDriverSHA256, fmtLimit(limit), object)
	if err != nil || !bytes.HasSuffix(output, []byte("volume-synced\n")) {
		return errors.New("remote volume durability could not be verified")
	}
	return nil
}

// SyncRemoteRemoval makes a completed or retried deletion durable before the
// local retirement journal is cleared.
func SyncRemoteRemoval(ctx context.Context, config sftptransport.Config, root, object string, limit int64) error {
	if err := config.Validate(); err != nil {
		return err
	}
	if config.Root != root || !strings.HasPrefix(object, root+"/objects/") || path.Clean(object) != object {
		return errors.New("invalid volume removal path")
	}
	if config.QuotaVolumeImage != "" && root != path.Join(path.Dir(config.QuotaVolumeImage), "mount", "regions") {
		return errors.New("invalid volume removal root")
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	client, err := sftptransport.DialSSH(ctx, config)
	if err != nil {
		return err
	}
	defer client.Close()
	stop := context.AfterFunc(ctx, func() { _ = client.Close() })
	defer stop()
	probe := directoryRemovalSync
	args := []string{root, object}
	if config.QuotaVolumeImage != "" {
		probe = strings.Replace(volumeProbe, "sys.argv[1:]", "sys.argv[1:5]", 1) + volumeRemovalSync
		args = []string{config.QuotaVolumeImage, root, config.QuotaDriverSHA256, fmtLimit(limit), object}
	}
	output, err := (remoteRunner{client: client}).Run(ctx, "/usr/bin/python3", append([]string{"-c", probe}, args...)...)
	if err != nil || !bytes.HasSuffix(output, []byte("removal-synced\n")) {
		return errors.New("remote volume removal durability could not be verified")
	}
	return nil
}

func parseVolumeUsage(output []byte, limit int64) (int64, error) {
	var result struct {
		Capacity int64 `json:"capacity"`
		Free     int64 `json:"free"`
	}
	decoder := json.NewDecoder(bytes.NewReader(output))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil || decoder.Decode(&struct{}{}) != io.EOF ||
		result.Capacity <= 0 || result.Capacity > limit || result.Capacity < limit-(1<<30) ||
		result.Free < 0 || result.Free > result.Capacity {
		return 0, errors.New("invalid remote volume capacity evidence")
	}
	return limit - result.Free, nil
}

func parseAccountVolumeUsage(output []byte, limit int64) (int64, int64, error) {
	var result struct {
		Capacity          int64  `json:"capacity"`
		Free              int64  `json:"free"`
		ImageAllocated    *int64 `json:"image_allocated"`
		ExternalAllocated *int64 `json:"external_allocated"`
	}
	decoder := json.NewDecoder(bytes.NewReader(output))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil || decoder.Decode(&struct{}{}) != io.EOF ||
		result.Capacity <= 0 || result.Capacity > limit || result.Capacity < limit-(1<<30) ||
		result.Free < 0 || result.Free > result.Capacity || result.ImageAllocated == nil || result.ExternalAllocated == nil ||
		*result.ImageAllocated < 0 || *result.ExternalAllocated < 0 {
		return 0, 0, errors.New("invalid remote account capacity evidence")
	}
	// Sparse images can retain allocated host blocks after files are removed.
	used := limit - result.Free
	if *result.ImageAllocated > used {
		used = *result.ImageAllocated
	}
	if used > limit || *result.ExternalAllocated > limit-used {
		return 0, 0, errors.New("remote account exceeds its storage budget")
	}
	return used, *result.ExternalAllocated, nil
}

const volumeResult = `print(json.dumps({"capacity": v.f_blocks * v.f_frsize, "free": v.f_bavail * v.f_frsize}))`

const volumeProbe = `
import hashlib, json, os, re, stat, subprocess, sys

image, root, digest, limit = sys.argv[1:]
limit = int(limit)
base = os.path.dirname(image)
mount = os.path.join(base, "mount")
driver = os.path.join(base, "fuse2fs")
uid = os.getuid()

def require(value):
    if not value:
        raise RuntimeError("volume verification failed")

def identity(p, kind):
    require(os.path.realpath(p, strict=True) == p)
    s = os.lstat(p)
    require(kind(s.st_mode) and s.st_uid == uid)
    return s

def mounts():
    decode = lambda s: re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), s)
    found = []
    with open("/proc/self/mountinfo") as f:
        for line in f:
            left, right = line.rstrip("\n").split(" - ", 1)
            target = decode(left.split()[4])
            if target == mount:
                found.append((left.split()[0], right.split()[0], decode(right.split()[1])))
            require(not target.startswith(mount + "/"))
    require(len(found) == 1 and found[0][1:] == ("fuse.ext4", image))
    return found[0][0]

require(root == os.path.join(mount, "regions"))
before = identity(image, stat.S_ISREG)
require(before.st_size == limit and before.st_nlink == 1 and before.st_mode & 0o077 == 0)
identity(mount, stat.S_ISDIR)
identity(root, stat.S_ISDIR)
driver_stat = identity(driver, stat.S_ISREG)
require(driver_stat.st_nlink == 1 and driver_stat.st_mode & 0o022 == 0)
with open(driver, "rb") as f:
    require(hashlib.file_digest(f, "sha256").hexdigest() == digest.lower())
mount_id = mounts()
status = subprocess.check_output(
    ["/usr/bin/systemctl", "--user", "show", "fiesta-tier-volume.service",
     "-p", "ActiveState", "-p", "MainPID"], timeout=4, text=True)
state = dict(line.split("=", 1) for line in status.splitlines())
require(state["ActiveState"] == "active")
pid = int(state["MainPID"])
require(pid > 1 and os.stat("/proc/" + str(pid)).st_uid == uid)
require(os.readlink("/proc/" + str(pid) + "/exe") == driver)
with open("/proc/" + str(pid) + "/cmdline", "rb") as f:
    argv = f.read().rstrip(b"\0").decode().split("\0")
require(argv == [driver, image, mount, "-f", "-s", "-o", "cache_size=32M"])
v = os.statvfs(root)
after = identity(image, stat.S_ISREG)
require((before.st_dev, before.st_ino, before.st_size, before.st_nlink) ==
        (after.st_dev, after.st_ino, after.st_size, after.st_nlink))
require(mounts() == mount_id)
` + volumeResult + "\n"

// Account files outside the volume share the requested budget. They are
// measured without following links or crossing other mounts. Other writers
// can change these files after the sample, so the volume remains the only
// filesystem-enforced cap.
const accountVolumeResult = `
import pwd, time
home = pwd.getpwuid(uid).pw_dir
require(os.path.isabs(home) and os.path.realpath(home, strict=True) == home)
require(image.startswith(home + "/") and mount.startswith(home + "/"))
home_stat = identity(home, stat.S_ISDIR)
decode = lambda s: re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), s)
with open("/proc/self/mountinfo") as f:
    for line in f:
        target = decode(line.split(" - ", 1)[0].split()[4])
        require(not target.startswith(home + "/") or target == mount)
seen = set()
deadline = time.monotonic() + 8
total = 0
def scan(fd, directory):
    global total
    s = os.fstat(fd)
    require(s.st_dev == home_stat.st_dev)
    key = (s.st_dev, s.st_ino)
    if key in seen:
        return
    seen.add(key)
    total += s.st_blocks * 512
    with os.scandir(fd) as entries:
        for entry in entries:
            require(time.monotonic() < deadline and len(seen) < 2000000)
            name = entry.name
            require(name not in (".", "..") and "/" not in name)
            s = entry.stat(follow_symlinks=False)
            full = os.path.join(directory, name)
            if full in (image, mount):
                continue
            require(s.st_dev == home_stat.st_dev)
            key = (s.st_dev, s.st_ino)
            if key in seen:
                continue
            if stat.S_ISDIR(s.st_mode):
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                try:
                    actual = os.fstat(child)
                    require((actual.st_dev, actual.st_ino) == key)
                    scan(child, full)
                finally:
                    os.close(child)
            else:
                seen.add(key)
                total += s.st_blocks * 512
fd = os.open(home, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
try:
    scan(fd, home)
finally:
    os.close(fd)
after = identity(image, stat.S_ISREG)
require((before.st_dev, before.st_ino, before.st_size, before.st_nlink) ==
        (after.st_dev, after.st_ino, after.st_size, after.st_nlink))
require(mounts() == mount_id)
v = os.statvfs(root)
print(json.dumps({"capacity": v.f_blocks * v.f_frsize, "free": v.f_bavail * v.f_frsize,
                  "image_allocated": after.st_blocks * 512, "external_allocated": total}))
`

const volumeSync = `
obj = sys.argv[5]
require(os.path.realpath(obj, strict=True) == obj and obj.startswith(root + "/objects/"))
fd = os.open(os.path.join(obj, "manifest.json"), os.O_RDWR | os.O_NOFOLLOW)
try:
    require(stat.S_ISREG(os.fstat(fd).st_mode))
    os.fsync(fd)
finally:
    os.close(fd)
for entry in os.scandir(obj):
    if entry.name == "manifest.json":
        continue
    require(entry.name in ("region", "entities", "poi") and entry.is_dir(follow_symlinks=False))
    fd = os.open(entry.path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
current = os.path.dirname(obj)
while True:
    fd = os.open(current, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    if current == mount:
        break
    current = os.path.dirname(current)
fd = os.open(image, os.O_RDWR | os.O_NOFOLLOW)
try:
    s = os.fstat(fd)
    require((s.st_dev, s.st_ino, s.st_size) == (before.st_dev, before.st_ino, limit))
    os.fsync(fd)
finally:
    os.close(fd)
require(mounts() == mount_id)
print("volume-synced")
`

const volumeRemovalSync = `
obj = sys.argv[5]
parent = os.path.dirname(obj)
require(obj.startswith(root + "/objects/") and os.path.realpath(parent, strict=True) == parent)
require(not os.path.lexists(obj))
current = parent
while True:
    fd = os.open(current, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    if current == mount:
        break
    current = os.path.dirname(current)
fd = os.open(image, os.O_RDWR | os.O_NOFOLLOW)
try:
    s = os.fstat(fd)
    require((s.st_dev, s.st_ino, s.st_size) == (before.st_dev, before.st_ino, limit))
    os.fsync(fd)
finally:
    os.close(fd)
require(mounts() == mount_id)
print("removal-synced")
`

const directoryRemovalSync = `
import os, sys
root, obj = sys.argv[1:]
parent = os.path.dirname(obj)
if not obj.startswith(root + "/objects/") or os.path.realpath(parent, strict=True) != parent or os.path.lexists(obj):
    raise RuntimeError("unsafe removal path")
current = parent
while True:
    fd = os.open(current, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    if current == root:
        break
    current = os.path.dirname(current)
print("removal-synced")
`
