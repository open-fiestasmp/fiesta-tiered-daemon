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


if __name__ == "__main__":
    unittest.main()
