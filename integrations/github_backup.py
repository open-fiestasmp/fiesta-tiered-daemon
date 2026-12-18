"""Stage a verified offline tier snapshot for an incremental GitHub backup."""

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import pwd
import re
import shutil
import stat
import subprocess
import sys


DIMENSIONS = ("overworld", "nether", "end")
SHA = re.compile(r"[0-9a-f]{40}")
MAX_BLOB = 18_000_000
RESERVE = 15 * 1024**3
MAX_DELTA = 8 * 1024**3


def safe_path(name):
    path = PurePosixPath(name)
    return bool(name and not path.is_absolute() and path.as_posix() == name
                and ".." not in path.parts and "\\" not in name and name != ".")


def base_tree(remote, repos, is_private=lambda name: False):
    base = {}
    if set(repos) != set(DIMENSIONS):
        raise ValueError("all three dimensions are required")
    for dim in DIMENSIONS:
        _, _, _, entries = remote[repos[dim][1]]
        for name, entry in entries.items():
            if name in {"README.md", "session.lock"} or is_private(name):
                continue
            if not safe_path(name) or not SHA.fullmatch(entry["sha"]):
                raise ValueError("invalid Git tree entry")
            base[f"{dim}/{name}"] = entry["sha"]
    if not base:
        raise ValueError("empty Git base tree")
    return base


def blob_sha(path):
    size = path.stat().st_size
    digest = hashlib.sha1(f"blob {size}\0".encode())
    with path.open("rb") as source:
        while block := source.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def plans_from_delta(delta, remote, repos, base, is_private=lambda name: False):
    if delta.get("version") != 1 or not isinstance(delta.get("files"), dict):
        raise ValueError("invalid delta manifest")
    files = delta["files"]
    if sorted(set(base) - set(files)) != delta.get("missing"):
        raise ValueError("delta missing-file list differs from base")
    if delta["missing"]:
        raise ValueError("snapshot is missing files from the pinned Git tree")
    for name, entry in files.items():
        dim, separator, rel = name.partition("/")
        if not separator or dim not in DIMENSIONS or not safe_path(rel) or rel in {"README.md", "session.lock"}:
            raise ValueError("invalid snapshot path")
        if (not isinstance(entry.get("sha"), str) or not SHA.fullmatch(entry["sha"])
                or type(entry.get("bytes")) is not int or entry["bytes"] < 0
                or type(entry.get("changed")) is not bool
                or entry["changed"] != (base.get(name) != entry["sha"])):
            raise ValueError("invalid snapshot file record")

    plans = {}
    for dim in DIMENSIONS:
        folder, repo, label = repos[dim]
        commit, tree, _, old = remote[repo]
        selected = {name for name in old if is_private(name)}
        local = {}
        stage = delta["stage"] / "files" / dim
        prefix = dim + "/"
        for name, entry in files.items():
            if not name.startswith(prefix):
                continue
            rel = name[len(prefix):]
            if is_private(rel):
                if not entry["changed"]:
                    raise ValueError("private file unexpectedly present in the public base")
                continue
            if not entry["changed"]:
                if old[rel].get("size") != entry["bytes"]:
                    raise ValueError("unchanged file size differs from Git tree")
                continue
            path = stage / rel
            info = path.lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                    or path.resolve() != path or info.st_size != entry["bytes"]
                    or info.st_size > MAX_BLOB or blob_sha(path) != entry["sha"]):
                raise ValueError("staged blob failed verification")
            selected.add(rel)
            local[rel] = info
        plans[repo] = {
            "folder": folder, "repo": repo, "label": label, "commit": commit, "tree": tree,
            "remote_files": old, "local_files": local, "selected": selected, "stage": stage,
        }
    return plans


def private_staged_files(output, delta, repos, is_private):
    files = {}
    for name, entry in delta["files"].items():
        dim, separator, rel = name.partition("/")
        if not separator or dim not in DIMENSIONS or not safe_path(rel):
            raise ValueError("invalid snapshot path")
        if not is_private(rel):
            continue
        path = output / "files" / dim / rel
        info = path.lstat()
        if (not entry.get("changed") or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or path.resolve() != path or info.st_size != entry["bytes"]
                or info.st_size > MAX_BLOB or blob_sha(path) != entry["sha"]):
            raise ValueError("private staged file failed verification")
        files[f"{repos[dim][1]}/{rel}"] = path
    return files


def stage_snapshot(exporter, config, stage_root, remote, repos, is_private=lambda name: False):
    """Capture while the exporter holds its offline writer barriers.

    The caller must keep Paper and all other world writers stopped until this
    returns. The result can be passed to the existing GitHub publisher after
    the services have resumed. No service or repository is changed here.
    """
    stage_root = Path(stage_root)
    info = stage_root.lstat()
    if (not stage_root.is_absolute() or stage_root.resolve() != stage_root
            or not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o2770
            or info.st_uid != os.geteuid()):
        raise ValueError("stage root must be a private owned directory")
    base = base_tree(remote, repos, is_private)
    request = {"exporter": str(exporter), "config": str(config),
               "stage_root": str(stage_root), "base": base}
    run_worker("--worker", request)
    try:
        output = stage_root / "tier-capture" / "delta"
        with (output / "delta.json").open() as source:
            delta = json.load(source)
        delta["stage"] = output
        return plans_from_delta(delta, remote, repos, base, is_private)
    except BaseException:
        cleanup_snapshot(stage_root)
        raise


def run_worker(mode, request):
    subprocess.run([
        "sudo", "-n", "-u", "fiesta-svc", "/usr/bin/python3", "-B",
        str(Path(__file__).resolve()), mode,
    ], input=json.dumps(request), text=True, check=True)


def cleanup_snapshot(stage_root):
    """Remove the worker-owned capture after the publisher has finished."""
    run_worker("--cleanup-worker", {"stage_root": str(stage_root)})


def capture_root(request):
    root = Path(request["stage_root"])
    account = pwd.getpwnam("ubuntu")
    if (root.parent != Path("/var/tmp") or not root.name.startswith("fiesta-world-backup-")
            or root.resolve(strict=True) != root or not root.is_dir()
            or root.stat().st_uid != account.pw_uid or root.stat().st_gid != account.pw_gid
            or stat.S_IMODE(root.stat().st_mode) != 0o2770):
        raise ValueError("invalid staging root")
    return root, root / "tier-capture"


def worker(request):
    root, capture = capture_root(request)
    capture.mkdir(mode=0o700)
    os.chmod(capture, 0o700)
    try:
        scratch = capture / "scratch"
        scratch.mkdir(mode=0o700)
        os.chmod(scratch, 0o700)
        base_path = capture / "base-tree.json"
        fd = os.open(base_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as out:
            json.dump(request["base"], out)
        subprocess.run([
            request["exporter"], "-capture-delta", "-execute", "-config", request["config"],
            "-scratch-parent", str(scratch), "-output", str(capture / "delta"),
            "-base-tree", str(base_path), "-reserve-bytes", str(RESERVE),
            "-max-bytes", str(MAX_DELTA),
        ], check=True)
        base_path.unlink()
        scratch.rmdir()
        # The backup account can read the staged output through the shared
        # group after capture. The files remain unwritable to that group.
        group = root.stat().st_gid
        for directory, dirs, files in os.walk(capture, followlinks=False):
            for name in dirs + files:
                if (Path(directory) / name).is_symlink():
                    raise ValueError("capture contains a symlink")
            for name in files:
                path = Path(directory) / name
                os.chown(path, -1, group)
                os.chmod(path, 0o640)
            os.chown(directory, -1, group)
            os.chmod(directory, 0o750)
    except BaseException:
        shutil.rmtree(capture)
        raise


if __name__ == "__main__":
    if sys.argv[1:] == ["--cleanup-worker"]:
        _, capture = capture_root(json.load(sys.stdin))
        if capture.is_symlink():
            raise ValueError("capture is a symlink")
        if capture.exists():
            shutil.rmtree(capture)
    elif sys.argv[1:] == ["--worker"]:
        worker(json.load(sys.stdin))
    else:
        raise SystemExit("this module is called by the backup coordinator")
