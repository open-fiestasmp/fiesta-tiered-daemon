import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import offline_backup as offline


class OfflineBackupTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.stage = Path(self.tmp.name)
        self.backup = mock.Mock()
        self.backup.__file__ = str(self.stage / "backup-worlds.py")
        self.backup.REPOSITORY_METADATA = {"README.md"}
        self.backup.MAX_API_FILE_BYTES = 18_000_000
        self.backup.WORLD_REPOS = (
            ("world", "world", "Overworld"),
            ("world_nether", "world-nether", "Nether"),
            ("world_the_end", "world-the-end", "End"),
            ("maintenance", "world-maintaince", "maintenance"),
        )
        self.remote = {
            repo: (repo + "-commit", repo + "-tree", 0, {})
            for _, repo, _ in self.backup.WORLD_REPOS
        }

    def test_dimensions_follow_world_order(self):
        self.assertEqual(offline.dimensions(self.backup)["nether"][1], "world-nether")

    def test_publish_refuses_changed_branch(self):
        stage = mock.patch.object(offline, "check_stage")
        self.addCleanup(stage.stop)
        stage.start()
        (self.stage / "ready.json").write_text(json.dumps({
            "captured": dt.datetime.now(offline.IST).isoformat(),
            "commits": {name: data[0] for name, data in self.remote.items()},
        }))
        changed = dict(self.remote)
        changed["world"] = ("other", "tree", 0, {})
        with mock.patch.object(offline, "remote_trees", return_value=changed):
            with self.assertRaisesRegex(ValueError, "pinned branch"):
                offline.publish(self.backup, self.stage)
        self.backup.publish.assert_not_called()

    def test_failed_capture_does_not_mark_ready(self):
        stage = Path("/var/tmp/fiesta-world-backup-test")
        mkdir = Path.mkdir
        def make_stage(path, *args, **kwargs):
            return mkdir(self.stage / path.name, *args, **kwargs)
        with (
            mock.patch.object(offline, "require_stopped"),
            mock.patch.object(offline, "remote_trees", return_value=self.remote),
            mock.patch.object(offline.tier, "stage_snapshot", side_effect=ValueError("failed")),
            mock.patch.object(Path, "mkdir", make_stage),
            mock.patch.object(Path, "write_text"),
            mock.patch.object(offline.os, "chmod"),
        ):
            with self.assertRaisesRegex(ValueError, "failed"):
                offline.capture(self.backup, "exporter", "config", stage, "maintenance.service")
        self.assertFalse((self.stage / stage.name / "ready.json").exists())
        self.backup.publish.assert_not_called()

    def test_maintenance_excludes_private_files_and_schedules_removal(self):
        root = self.stage / "maintenance"
        root.mkdir()
        (root / "level.dat").write_bytes(b"world")
        (root / "playerdata").mkdir()
        (root / "playerdata" / "new.dat").write_bytes(b"private")
        self.backup.ROOT = self.stage
        self.backup.private_backup.private_path.side_effect = lambda p: p.startswith("playerdata/")
        self.backup.public_files.return_value = {"level.dat": (root / "level.dat").stat()}
        self.backup.stat_signature.side_effect = lambda s: (s.st_size, s.st_mtime_ns, s.st_ctime_ns)
        self.remote["world-maintaince"][3]["playerdata/old.dat"] = {"sha": "old", "size": 3}
        target = self.stage / "world-maintaince"

        def stage_files(source, destination, names):
            self.assertEqual(names, ["level.dat"])
            destination.mkdir()
            (destination / "level.dat").write_bytes((source / "level.dat").read_bytes())

        with (
            mock.patch.object(offline.subprocess, "run"),
            mock.patch.object(self.backup, "stage_as_server_user", side_effect=stage_files),
        ):
            plan = offline.capture_maintenance(self.backup, self.stage, self.remote, 100)
        self.assertEqual(plan["selected"], {"level.dat", "playerdata/old.dat"})
        self.assertEqual(set(plan["local_files"]), {"level.dat"})
        self.assertTrue((target / "level.dat").exists())


if __name__ == "__main__":
    unittest.main()
