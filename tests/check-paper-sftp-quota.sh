#!/bin/bash
set -euo pipefail

if [[ ${1:-} != --inside ]]; then
  if [[ $# != 2 ]]; then
    echo "Usage: sudo $0 /absolute/path/to/transfer-test /absolute/path/to/paper.jar" >&2
    exit 2
  fi
  export FIESTA_PARENT_MNT_NS="$(readlink /proc/self/ns/mnt)"
  exec unshare --mount --propagation private "$0" --inside "$1" "$2"
fi
[[ $(id -u) == 0 ]] || { echo 'Root is required for the disposable Btrfs mount' >&2; exit 2; }
[[ -n ${FIESTA_PARENT_MNT_NS:-} && $(readlink /proc/self/ns/mnt) != "$FIESTA_PARENT_MNT_NS" ]] || {
  echo 'The test must run in a new mount namespace' >&2; exit 2;
}
test_binary=$(realpath -e -- "$2")
paper_jar=$(realpath -e -- "$3")
repo=$(cd "$(dirname "$0")/.." && pwd)
local_root=$(realpath -e -- "${FIESTA_TEST_LOCAL_ROOT:-$(dirname "$repo")}")
[[ $local_root != / && -d $local_root ]] || { echo 'Invalid local test root' >&2; exit 2; }
limit=${FIESTA_TEST_TIER2_LIMIT_BYTES:-30000000000}
case "$limit" in
  30000000000|80000000000|100000000000) ;;
  *) echo 'Invalid disposable Tier 2 limit' >&2; exit 2 ;;
esac
if [[ $limit != 30000000000 && ${FIESTA_RUNTIME_ONLY:-} != 1 ]]; then
  echo 'Larger quota tests require the runtime-only fixture' >&2
  exit 2
fi
root=$(mktemp -d /tmp/fiesta-tier-e2e.XXXXXXXX)
disk=$(mktemp "$local_root/.fiesta-tier-disk.XXXXXXXX")
mounted=0
sshd_pid=
cleanup() {
  if [[ -n $sshd_pid ]]; then
    kill "$sshd_pid" 2>/dev/null || true
    wait "$sshd_pid" 2>/dev/null || true
  fi
  if [[ $mounted == 1 ]]; then
    umount "$root/mount" || { echo 'Unmount failed; keeping test files' >&2; return 1; }
  fi
  python3 - "$root" "$disk" "$local_root" <<'PY'
from pathlib import Path
import shutil
import sys
root, disk, local_root = map(Path, sys.argv[1:])
assert root.parent == Path('/tmp') and root.name.startswith('fiesta-tier-e2e.')
assert disk.parent == local_root and disk.name.startswith('.fiesta-tier-disk.')
shutil.rmtree(root)
disk.unlink()
PY
}
trap cleanup EXIT
truncate -s 24G "$disk"
mkfs.btrfs -q -f "$disk"
mkdir "$root/mount"
mount -o loop "$disk" "$root/mount"
mounted=1
btrfs quota enable --simple "$root/mount"
btrfs subvolume create "$root/mount/account" >/dev/null
btrfs qgroup limit "$limit" "$root/mount/account"
mkdir "$root/mount/account/regions"
ssh-keygen -q -t ed25519 -N '' -f "$root/host"
ssh-keygen -q -t ed25519 -N '' -f "$root/client"
cp "$root/client.pub" "$root/authorized_keys"
port=$(python3 - <<'PY'
import socket
with socket.socket() as sock:
    sock.bind(('127.0.0.1', 0))
    print(sock.getsockname()[1])
PY
)
cat > "$root/sshd_config" <<EOF
Port $port
ListenAddress 127.0.0.1
HostKey $root/host
PidFile $root/sshd.pid
AuthorizedKeysFile $root/authorized_keys
AllowUsers root
AuthenticationMethods publickey
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin prohibit-password
AllowTcpForwarding no
X11Forwarding no
StrictModes no
UsePAM no
Subsystem sftp internal-sftp
EOF
/usr/sbin/sshd -D -e -f "$root/sshd_config" >"$root/sshd.log" 2>&1 &
sshd_pid=$!
python3 - "$port" "$sshd_pid" <<'PY'
import os
import socket
import sys
import time
port, pid = map(int, sys.argv[1:])
for _ in range(100):
    os.kill(pid, 0)
    try:
        with socket.create_connection(('127.0.0.1', port), timeout=0.2):
            break
    except OSError:
        time.sleep(0.05)
else:
    raise SystemExit('disposable sshd did not start')
PY
export FIESTA_TEST_FUSE=1 FIESTA_TEST_PAPER_JAR="$paper_jar" FIESTA_TEST_QUOTA_SFTP=1
export FIESTA_TEST_TIER2_LIMIT_BYTES="$limit"
export FIESTA_TEST_LOCAL_ROOT="$local_root" FIESTA_TEST_SFTP_ADDRESS="127.0.0.1:$port"
export FIESTA_TEST_SFTP_USER=root FIESTA_TEST_SFTP_IDENTITY="$root/client"
export FIESTA_TEST_SFTP_FINGERPRINT="$(ssh-keygen -lf "$root/host.pub" -E sha256 | awk '{print $2}')"
export FIESTA_TEST_SFTP_ACCOUNT="$root/mount/account" FIESTA_TEST_SFTP_ROOT="$root/mount/account/regions"
cd "$repo/internal/transfer"
if [[ ${FIESTA_RUNTIME_ONLY:-} != 1 ]]; then
  if ! "$test_binary" -test.run '^TestPaperGuardDisposable$' -test.timeout 420s -test.v; then
    tail -n 30 "$root/sshd.log" >&2
    exit 1
  fi
fi
if [[ -n ${FIESTA_RUNTIME_TEST_BINARY:-} ]]; then
  runtime_binary=$(realpath -e -- "$FIESTA_RUNTIME_TEST_BINARY")
  FIESTA_TEST_RUNTIME_E2E=1 "$runtime_binary" -test.run '^TestRuntimePaperSFTPDisposable$' -test.timeout 420s -test.v
fi
