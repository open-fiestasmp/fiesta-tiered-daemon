#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
	echo "usage: enable-tier3-gdrive.sh /absolute/path/to/config.local.json" >&2
	exit 2
fi

exec python3 - "$1" <<'PY'
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
from pathlib import Path, PurePosixPath

config_path = Path(sys.argv[1])
if not config_path.is_absolute():
    raise SystemExit("config path must be absolute")
try:
    metadata = config_path.lstat()
except OSError:
    raise SystemExit("config file is unavailable")
if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISREG(metadata.st_mode) or stat.S_IMODE(metadata.st_mode) & 0o077:
    raise SystemExit("config file must be regular and private (mode 600 or stricter)")
try:
    config_parent = config_path.parent.lstat()
except OSError:
    raise SystemExit("config directory is unavailable")
if not stat.S_ISDIR(config_parent.st_mode) or stat.S_ISLNK(config_parent.st_mode) or stat.S_IMODE(config_parent.st_mode) & 0o022:
    raise SystemExit("config directory must be real and not writable by group or other users")

try:
    config = json.loads(config_path.read_text())
    tier3 = config["tier3"]
except (OSError, ValueError, KeyError, TypeError):
    raise SystemExit("config file or tier3 section is invalid")
if tier3.get("enabled") is not False:
    raise SystemExit("Tier 3 must currently be disabled")
if tier3.get("runtime_ready") is not True:
    raise SystemExit("Tier 3 runtime, quota reconciliation, and startup recovery are not marked ready")
if tier3.get("hard_limit_bytes") != 3_000_000_000_000 or tier3.get("tps_limit") != 3 or tier3.get("transfers") != 2:
    raise SystemExit("Tier 3 quota and transfer settings do not match the reviewed limits")

binary = Path(tier3.get("rclone_binary", ""))
auth_config = Path(tier3.get("rclone_config", ""))
prefix = tier3.get("remote_prefix", "")
if not binary.is_absolute() or not binary.is_file() or not os.access(binary, os.X_OK):
    raise SystemExit("configured rclone executable is unavailable")
try:
    auth_metadata = auth_config.lstat()
except (OSError, TypeError):
    raise SystemExit("rclone OAuth config is unavailable")
if not auth_config.is_absolute() or stat.S_ISLNK(auth_metadata.st_mode) or not stat.S_ISREG(auth_metadata.st_mode) or stat.S_IMODE(auth_metadata.st_mode) & 0o077:
    raise SystemExit("rclone OAuth config must be regular and private (mode 600 or stricter)")
try:
    auth_parent = auth_config.parent.lstat()
except OSError:
    raise SystemExit("rclone OAuth config directory is unavailable")
if not stat.S_ISDIR(auth_parent.st_mode) or stat.S_ISLNK(auth_parent.st_mode) or stat.S_IMODE(auth_parent.st_mode) & 0o022:
    raise SystemExit("rclone OAuth config directory must be real and not writable by group or other users")
match = re.fullmatch(r"([A-Za-z0-9_-]+):(.+)", prefix)
if not match or "\\" in match.group(2) or "\x00" in match.group(2):
    raise SystemExit("configured rclone remote prefix is invalid")
relative = PurePosixPath(match.group(2))
if relative.is_absolute() or any(part in ("", ".", "..") for part in relative.parts):
    raise SystemExit("configured rclone remote prefix is invalid")

try:
    result = subprocess.run(
        [str(binary), "--config", str(auth_config), "--tpslimit", "3", "--transfers", "2",
         "about", match.group(1) + ":", "--json"],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        timeout=60,
    )
    quota = json.loads(result.stdout)
    total = quota["total"]
    free = quota["free"]
except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
    raise SystemExit("rclone quota check failed; command output was suppressed")
if not isinstance(total, int) or not isinstance(free, int) or total < tier3["hard_limit_bytes"] or free < 0 or free > total:
    raise SystemExit("Drive did not report a usable quota of at least 3 TB")

tier3["enabled"] = True
encoded = (json.dumps(config, indent=2) + "\n").encode()
fd, temp_name = tempfile.mkstemp(prefix=".tier3-config-", dir=config_path.parent)
try:
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, "wb") as temp:
        temp.write(encoded)
        temp.flush()
        os.fsync(temp.fileno())
    os.replace(temp_name, config_path)
    directory = os.open(config_path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
except Exception:
    try:
        os.unlink(temp_name)
    except OSError:
        pass
    raise
print("Tier 3 enabled in the local config after a successful rclone quota check.")
PY
