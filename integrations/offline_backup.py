"""Capture an offline tiered snapshot, then publish it after writers resume."""

import argparse
import datetime as dt
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from zoneinfo import ZoneInfo

import github_backup as tier


IST = ZoneInfo("Asia/Kolkata")


def load_backup(path):
    spec = importlib.util.spec_from_file_location("fiesta_backup", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def dimensions(backup):
    names = ("overworld", "nether", "end")
    return dict(zip(names, backup.WORLD_REPOS[:3], strict=True))


def remote_trees(backup):
    return {
        repo: backup.remote_repo(f"open-fiestasmp/{repo}")
        for _, repo, _ in backup.WORLD_REPOS
    }


def require_stopped(unit):
    if not re.fullmatch(r"[a-zA-Z0-9_.@-]+\.service", unit):
        raise ValueError("invalid maintenance service")
    result = subprocess.run([
        "systemctl", "show", unit, "--property=LoadState", "--property=ActiveState", "--property=MainPID",
        "--property=ControlPID",
    ], check=True, text=True, capture_output=True)
    state = dict(line.split("=", 1) for line in result.stdout.splitlines())
    if state != {"LoadState": "loaded", "ActiveState": "inactive", "MainPID": "0", "ControlPID": "0"}:
        raise ValueError("maintenance service must be stopped")


def check_stage(stage):
    if (stage.parent != Path("/var/tmp") or not stage.name.startswith("fiesta-world-backup-")
            or stage.resolve(strict=True) != stage or not stage.is_dir()):
        raise ValueError("invalid staging directory")
    info = stage.stat()
    marker = stage / ".fiesta-tier-backup"
    if (info.st_uid != os.geteuid() or info.st_mode & 0o7777 != 0o2770
            or marker.is_symlink() or not marker.is_file()
            or marker.read_text() != "fiesta-tier-backup-v1\n"):
        raise ValueError("unrecognized staging directory")


def capture_maintenance(backup, stage, remote, remaining):
    folder, repo, label = backup.WORLD_REPOS[3]
    root = backup.ROOT / folder
    subprocess.run([
        "sudo", "-n", "-u", "fiesta-svc", "/usr/bin/python3", "-B",
        str(Path(backup.__file__).resolve().with_name("check-world-tier-backup.py")), str(root),
    ], check=True)
    commit, tree, _, old = remote[repo]
    files = backup.local_files(root)
    if set(old) - set(files) - backup.REPOSITORY_METADATA:
        raise ValueError("maintenance snapshot is missing files from the pinned tree")
    size = sum(info.st_size for info in files.values())
    if size > remaining or any(info.st_size > backup.MAX_API_FILE_BYTES for info in files.values()):
        raise ValueError("maintenance snapshot exceeds the staging limit")
    backup.require_free_space(stage, size)
    target = stage / repo
    backup.stage_as_server_user(root, target, sorted(files))
    after = backup.local_files(root)
    if set(after) != set(files) or any(
        backup.stat_signature(after[name]) != backup.stat_signature(info)
        or (target / name).stat().st_size != info.st_size
        for name, info in files.items()
    ):
        raise ValueError("maintenance files changed during capture")
    return {
        "folder": folder, "repo": repo, "label": label, "commit": commit, "tree": tree,
        "remote_files": old, "local_files": files, "selected": set(files), "stage": target,
    }


def load_delta(stage, remote, repos):
    output = stage / "tier-capture" / "delta"
    with (output / "delta.json").open() as source:
        delta = json.load(source)
    delta["stage"] = output
    return tier.plans_from_delta(delta, remote, repos, tier.base_tree(remote, repos))


def capture(backup, exporter, config, stage, maintenance_unit):
    """The exporter checks that the managed Paper and tier services are stopped."""
    require_stopped(maintenance_unit)
    remote = remote_trees(backup)
    repos = dimensions(backup)
    if stage.parent != Path("/var/tmp") or not stage.name.startswith("fiesta-world-backup-"):
        raise ValueError("stage must be a new Fiesta backup directory under /var/tmp")
    stage.mkdir(mode=0o2770)
    os.chmod(stage, 0o2770)
    (stage / ".fiesta-tier-backup").write_text("fiesta-tier-backup-v1\n")
    captured = dt.datetime.now(IST)
    plans = tier.stage_snapshot(exporter, config, stage, remote, repos)
    used = sum(info.st_size for plan in plans.values() for info in plan["local_files"].values())
    maintenance = capture_maintenance(backup, stage, remote, tier.MAX_DELTA - used)
    require_stopped(maintenance_unit)
    hashes = {name: tier.blob_sha(maintenance["stage"] / name) for name in maintenance["selected"]}
    state = {"captured": captured.isoformat(), "commits": {name: data[0] for name, data in remote.items()},
             "maintenance_hashes": hashes}
    with (stage / "ready.json").open("x") as out:
        json.dump(state, out)


def publish(backup, stage):
    """Recheck the pinned branches and staged files before publishing."""
    check_stage(stage)
    with (stage / "ready.json").open() as source:
        state = json.load(source)
    captured = dt.datetime.fromisoformat(state["captured"])
    if captured.tzinfo is None:
        raise ValueError("capture timestamp has no timezone")
    remote = remote_trees(backup)
    if state["commits"] != {name: data[0] for name, data in remote.items()}:
        raise ValueError("a pinned branch changed since capture")
    plans = load_delta(stage, remote, dimensions(backup))
    folder, repo, label = backup.WORLD_REPOS[3]
    target = stage / repo
    files = backup.local_files(target)
    old = remote[repo][3]
    if set(old) - set(files) - backup.REPOSITORY_METADATA:
        raise ValueError("staged maintenance files are incomplete")
    if {name: tier.blob_sha(target / name) for name in files} != state["maintenance_hashes"]:
        raise ValueError("staged maintenance files changed")
    plans[repo] = {
        "folder": folder, "repo": repo, "label": label, "commit": remote[repo][0],
        "tree": remote[repo][1], "remote_files": old, "local_files": files,
        "selected": set(files), "stage": target,
    }
    return backup.publish(plans, captured, None)


def cleanup(stage):
    check_stage(stage)
    tier.cleanup_snapshot(stage)
    shutil.rmtree(stage)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backup-script", required=True, type=Path)
    sub = parser.add_subparsers(dest="action", required=True)
    capture_cmd = sub.add_parser("capture")
    capture_cmd.add_argument("--exporter", required=True, type=Path)
    capture_cmd.add_argument("--config", required=True, type=Path)
    capture_cmd.add_argument("--stage", required=True, type=Path)
    capture_cmd.add_argument("--maintenance-unit", required=True)
    publish_cmd = sub.add_parser("publish")
    publish_cmd.add_argument("--stage", required=True, type=Path)
    cleanup_cmd = sub.add_parser("cleanup")
    cleanup_cmd.add_argument("--stage", required=True, type=Path)
    args = parser.parse_args()
    backup = load_backup(args.backup_script)
    if not args.stage.is_absolute() or args.stage.resolve() != args.stage:
        raise ValueError("stage must be a clean absolute path")
    with backup.backup_lock() as acquired:
        if not acquired:
            raise ValueError("another backup is running")
        if args.action == "capture":
            capture(backup, args.exporter, args.config, args.stage, args.maintenance_unit)
        elif args.action == "publish":
            print(publish(backup, args.stage))
        else:
            cleanup(args.stage)


if __name__ == "__main__":
    main()
