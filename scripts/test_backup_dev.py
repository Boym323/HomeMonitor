import importlib.util
import os
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).parent))
spec = importlib.util.spec_from_file_location("backup_dev", Path(__file__).with_name("backup-dev.py"))
backup_dev = importlib.util.module_from_spec(spec)
spec.loader.exec_module(backup_dev)


class BackupTest(unittest.TestCase):
    def test_round_trip_and_private_archive(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config = root / "source-data", root / "source-config"
            data.mkdir(); config.mkdir()
            (data / "synthetic.txt").write_text("synthetic\n")
            (config / "example.yaml").write_text("key: example\n")
            archive = root / "backup.tar.gz"
            backup_dev.create(data, config, archive)
            self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
            destination = root / "restore"
            backup_dev.restore(archive, destination)
            self.assertEqual((destination / "data/synthetic.txt").read_text(), "synthetic\n")
            self.assertEqual((destination / "config/example.yaml").read_text(), "key: example\n")
            self.assertEqual((destination / "config/example.yaml").stat().st_mode & 0o777, 0o600)

    def test_restore_rejects_path_traversal(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); archive = root / "bad.tar.gz"
            with tarfile.open(archive, "w:gz") as output:
                info = tarfile.TarInfo("data/../../escape")
                info.size = 1
                import io
                output.addfile(info, io.BytesIO(b"x"))
            with self.assertRaises(ValueError):
                backup_dev.restore(archive, root / "restore")
            self.assertFalse((root / "escape").exists())

    def test_create_rejects_symlink(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data = root / "data"
            config = root / "config"
            data.mkdir()
            config.mkdir()
            target = root / "outside"
            target.write_text("x")
            os.symlink(target, data / "linked")
            with self.assertRaises(ValueError):
                backup_dev.create(data,config,root/"backup.tar.gz")


if __name__ == "__main__":
    unittest.main()
