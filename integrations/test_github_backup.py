import hashlib
from pathlib import Path
import tempfile
import unittest

import github_backup as backup


def sha(data):
    return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


class GitHubBackupTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.stage = Path(self.tmp.name)
        self.repos = {
            dim: (dim, dim, dim.title()) for dim in backup.DIMENSIONS
        }
        self.remote = {
            dim: ("commit", "tree", 0, {
                "level.dat": {"sha": sha(b"old"), "size": 3},
                "README.md": {"sha": sha(b"readme"), "size": 6},
            }) for dim in backup.DIMENSIONS
        }
        self.base = backup.base_tree(self.remote, self.repos)
        self.delta = {
            "version": 1, "stage": self.stage, "missing": [],
            "files": {
                f"{dim}/level.dat": {"sha": sha(b"old"), "bytes": 3, "changed": False}
                for dim in backup.DIMENSIONS
            },
        }

    def test_unchanged_and_changed_files(self):
        self.assertEqual(len(self.base), 3)
        path = self.stage / "files" / "nether" / "level.dat"
        path.parent.mkdir(parents=True)
        path.write_bytes(b"new")
        self.delta["files"]["nether/level.dat"] = {
            "sha": sha(b"new"), "bytes": 3, "changed": True,
        }
        plans = backup.plans_from_delta(self.delta, self.remote, self.repos, self.base)
        self.assertEqual(plans["nether"]["selected"], {"level.dat"})
        self.assertEqual(plans["overworld"]["selected"], set())
        path.write_bytes(b"bad")
        with self.assertRaises(ValueError):
            backup.plans_from_delta(self.delta, self.remote, self.repos, self.base)

    def test_missing_and_unsafe_paths_are_rejected(self):
        del self.delta["files"]["end/level.dat"]
        self.delta["missing"] = ["end/level.dat"]
        with self.assertRaises(ValueError):
            backup.plans_from_delta(self.delta, self.remote, self.repos, self.base)
        self.delta["files"]["end/level.dat"] = {"sha": sha(b"old"), "bytes": 3, "changed": False}
        self.delta["missing"] = []
        self.delta["files"]["end/../escape"] = {"sha": sha(b"x"), "bytes": 1, "changed": True}
        with self.assertRaises(ValueError):
            backup.plans_from_delta(self.delta, self.remote, self.repos, self.base)

    def test_changed_flag_and_link_are_rejected(self):
        self.delta["files"]["end/level.dat"]["changed"] = True
        with self.assertRaises(ValueError):
            backup.plans_from_delta(self.delta, self.remote, self.repos, self.base)
        self.delta["files"]["end/level.dat"]["sha"] = sha(b"new")
        path = self.stage / "files" / "end" / "level.dat"
        path.parent.mkdir(parents=True)
        target = self.stage / "target"
        target.write_bytes(b"new")
        path.symlink_to(target)
        with self.assertRaises(ValueError):
            backup.plans_from_delta(self.delta, self.remote, self.repos, self.base)


    def test_private_paths_are_excluded_and_recovered(self):
        private = lambda path: path.startswith("playerdata/")
        self.remote["overworld"][3]["playerdata/id.dat"] = {
            "sha": sha(b"private"), "size": 7,
        }
        base = backup.base_tree(self.remote, self.repos, private)
        self.assertNotIn("overworld/playerdata/id.dat", base)
        self.delta["files"]["overworld/playerdata/id.dat"] = {
            "sha": sha(b"private"), "bytes": 7, "changed": True,
        }
        path = self.stage / "files" / "overworld" / "playerdata" / "id.dat"
        path.parent.mkdir(parents=True)
        path.write_bytes(b"private")
        plans = backup.plans_from_delta(self.delta, self.remote, self.repos, base, private)
        self.assertIn("playerdata/id.dat", plans["overworld"]["selected"])
        self.assertNotIn("playerdata/id.dat", plans["overworld"]["local_files"])
        recovered = backup.private_staged_files(self.stage, self.delta, self.repos, private)
        self.assertEqual(recovered, {"overworld/playerdata/id.dat": path})
        path.write_bytes(b"changed")
        with self.assertRaises(ValueError):
            backup.private_staged_files(self.stage, self.delta, self.repos, private)

    def test_private_unchanged_file_is_rejected(self):
        self.delta["files"]["overworld/playerdata/id.dat"] = {
            "sha": sha(b"private"), "bytes": 7, "changed": False,
        }
        with self.assertRaises(ValueError):
            backup.plans_from_delta(
                self.delta, self.remote, self.repos, self.base,
                lambda path: path.startswith("playerdata/")
            )

    def test_private_entries_are_removed_even_when_missing_locally(self):
        self.remote["end"][3]["playerdata/old.dat"] = {"sha": sha(b"old"), "size": 3}
        private = lambda path: path.startswith("playerdata/")
        base = backup.base_tree(self.remote, self.repos, private)
        plans = backup.plans_from_delta(self.delta, self.remote, self.repos, base, private)
        self.assertEqual(plans["end"]["selected"], {"playerdata/old.dat"})
        self.assertEqual(plans["end"]["local_files"], {})


if __name__ == "__main__":
    unittest.main()
