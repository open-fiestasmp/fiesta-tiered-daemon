#!/bin/bash
set -euo pipefail

cd "$(dirname "$0")/.."
root=$(mktemp -d /tmp/fiesta-sftp-test.XXXXXXXX)
server_pid=
cleanup() {
  if [[ -n $server_pid ]]; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  python3 - "$root" <<'PY'
from pathlib import Path
import shutil
import sys
root = Path(sys.argv[1])
assert root.parent == Path('/tmp') and root.name.startswith('fiesta-sftp-test.')
shutil.rmtree(root)
PY
}
trap cleanup EXIT
ssh-keygen -q -t ed25519 -N '' -f "$root/host"
ssh-keygen -q -t ed25519 -N '' -f "$root/client"
cp "$root/client.pub" "$root/authorized_keys"
mkdir -m 700 "$root/tier2"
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
AllowUsers $(id -un)
AuthenticationMethods publickey
PasswordAuthentication no
KbdInteractiveAuthentication no
StrictModes no
UsePAM yes
PermitRootLogin prohibit-password
Subsystem sftp internal-sftp
EOF
/usr/sbin/sshd -D -e -f "$root/sshd_config" > "$root/sshd.log" 2>&1 &
server_pid=$!
python3 - "$port" "$server_pid" <<'PY'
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
export FIESTA_TEST_OPENSSH=1 FIESTA_TEST_SFTP_ADDRESS="127.0.0.1:$port"
export FIESTA_TEST_SFTP_USER="$(id -un)" FIESTA_TEST_SFTP_IDENTITY="$root/client"
export FIESTA_TEST_SFTP_FINGERPRINT="$(ssh-keygen -lf "$root/host.pub" -E sha256 | awk '{print $2}')"
export FIESTA_TEST_SFTP_ROOT="$root/tier2"
if ! go test -count=1 -timeout 60s -run '^TestOpenSSHRoundTrip$' -v ./internal/sftpstore; then
  tail -n 30 "$root/sshd.log" >&2
  exit 1
fi
