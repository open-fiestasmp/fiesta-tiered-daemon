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
	return collectVolume(ctx, client, config, accountRoot, limit)
}

// DialVerifiedVolume verifies the pinned volume and opens SFTP on the same
// authenticated connection. The returned session owns that connection.
func DialVerifiedVolume(ctx context.Context, config sftptransport.Config, accountRoot string, limit int64) (*sftptransport.Session, error) {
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
		_, err = collectVolume(verifyCtx, client, config, accountRoot, limit)
	}
	cancel()
	if err != nil {
		if client != nil {
			_ = client.Close()
		}
		return nil, err
	}
	return sftptransport.OpenSFTP(ctx, client, config.Root)
}

func collectVolume(ctx context.Context, client *ssh.Client, config sftptransport.Config, accountRoot string, limit int64) (Proof, error) {
	stop := context.AfterFunc(ctx, func() { _ = client.Close() })
	defer stop()
	runner := remoteRunner{client: client}
	output, err := runner.Run(ctx, "/usr/bin/python3", "-c", volumeProbe, config.QuotaVolumeImage, accountRoot, config.QuotaDriverSHA256, fmtLimit(limit))
	if err != nil {
		return Proof{}, errors.New("remote volume quota could not be verified")
	}
	used, err := parseVolumeUsage(output, limit)
	if err != nil {
		return Proof{}, err
	}
	if err := ctx.Err(); err != nil {
		return Proof{}, err
	}
	return Proof{path: accountRoot, tierRoot: config.Root, authority: config.Authority(),
		limitBytes: limit, usedBytes: used, measuredAt: time.Now()}, nil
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
print(json.dumps({"capacity": v.f_blocks * v.f_frsize, "free": v.f_bavail * v.f_frsize}))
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
