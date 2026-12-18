#!/bin/bash
set -euo pipefail

if [[ ${1:-} != --inside ]]; then
  if [[ $# != 1 ]]; then
    echo "Usage: sudo unshare --mount --propagation private $0 /path/to/osquota-test-binary" >&2
    exit 2
  fi
  exec unshare --mount --propagation private "$0" --inside "$1"
fi
[[ $(id -u) == 0 ]] || { echo "Root is required for the disposable mount" >&2; exit 2; }
test_binary=$(realpath -e -- "$2")
root=$(mktemp -d /tmp/fiesta-btrfs-integration.XXXXXXXX)
mounted=0
cleanup() {
  if [[ $mounted == 1 ]]; then
    umount "$root/mount" || return 1
  fi
  python3 - "$root" <<'PY'
from pathlib import Path
import shutil
import sys
root = Path(sys.argv[1])
assert root.parent == Path("/tmp") and root.name.startswith("fiesta-btrfs-integration.")
shutil.rmtree(root)
PY
}
trap cleanup EXIT
truncate -s 768M "$root/disk.img"
mkfs.btrfs -q -f "$root/disk.img"
mkdir "$root/mount"
mount -o loop "$root/disk.img" "$root/mount"
mounted=1
btrfs quota enable --simple "$root/mount"
btrfs subvolume create "$root/mount/tier2"
btrfs qgroup limit 64M "$root/mount/tier2"
printf 'quota payload\\n' > "$root/mount/tier2/probe"
sync -f "$root/mount"
FIESTA_BTRFS_TEST_SUBVOLUME="$root/mount/tier2" "$test_binary" -test.run '^TestCollectReal(Remote)?BtrfsQuota$' -test.v
python3 - "$root/mount" <<'PY'
import errno
import os
from pathlib import Path
import sys
root = Path(sys.argv[1])
try:
    with (root / "tier2" / "over-limit").open("wb", buffering=0) as f:
        for _ in range(96):
            f.write(os.urandom(1024 * 1024))
        os.fsync(f.fileno())
except OSError as error:
    if error.errno not in (errno.EDQUOT, errno.ENOSPC):
        raise
    print("PASS: filesystem rejected writes beyond the 64 MiB quota")
else:
    raise SystemExit("filesystem allowed writes beyond the quota")
with (root / "outside").open("wb") as f:
    f.write(b"outside quota")
    f.flush()
    os.fsync(f.fileno())
PY
