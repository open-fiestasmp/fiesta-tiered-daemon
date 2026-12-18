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


if __name__ == "__main__":
    unittest.main()
