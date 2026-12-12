import importlib.util
import os
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).parent))
spec = importlib.util.spec_from_file_location("backup_dev", Path(__file__).with_name("backup-dev.py"))
backup_dev = importlib.util.module_from_spec(spec)
spec.loader.exec_module(backup_dev)


class BackupTest(unittest.TestCase):
    def test_create_rejects_output_under_symlinked_directory(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "data", root / "config", root / "vm"
            data.mkdir(); config.mkdir(); vm.mkdir()
            real_output = root / "real-output"
            real_output.mkdir()
            alias = root / "output-alias"
            alias.symlink_to(real_output, target_is_directory=True)
            output = alias / "backup.tar.gz"
            with self.assertRaisesRegex(ValueError, "output"):
                backup_dev.create(data, config, output, vm)
            self.assertFalse((real_output / "backup.tar.gz").exists())
            self.assertEqual(list(real_output.glob(".homemonitor-backup-*")), [])

    def test_create_rejects_special_file_before_publishing(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "data", root / "config", root / "vm"
            data.mkdir(); config.mkdir(); vm.mkdir()
            os.mkfifo(data / "synthetic.fifo")
            output = root / "backup.tar.gz"
            with self.assertRaisesRegex(ValueError, "special file"):
                backup_dev.create(data, config, output, vm)
            self.assertFalse(output.exists())
            self.assertEqual(list(root.glob(".homemonitor-backup-*")), [])

    def test_create_rejects_archive_restore_would_reject(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "data", root / "config", root / "vm"
            data.mkdir(); config.mkdir(); vm.mkdir()
            (data / "large.bin").write_bytes(b"x" * 16384)
            output = root / "oversized.tar.gz"
            with mock.patch.object(backup_dev, "MAX_ARCHIVE_BYTES", 4096):
                with self.assertRaisesRegex(ValueError, "uncompressed"):
                    backup_dev.create(data, config, output, vm)
            self.assertFalse(output.exists())

    def test_create_rejects_manifest_the_restore_limit_would_reject(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "data", root / "config", root / "vm"
            data.mkdir(); config.mkdir(); vm.mkdir()
            (data / "synthetic.txt").write_text("synthetic\n")
            output = root / "oversized-manifest.tar.gz"
            with mock.patch.object(backup_dev, "MAX_MANIFEST_BYTES", 64, create=True):
                with self.assertRaisesRegex(ValueError, "manifest"):
                    backup_dev.create(data, config, output, vm)
            self.assertFalse(output.exists())

    def test_round_trip_and_private_archive(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "source-data", root / "source-config", root / "source-vm"
            data.mkdir(); config.mkdir(); vm.mkdir()
            (data / "synthetic.txt").write_text("synthetic\n")
            (vm / "series.db").write_text("synthetic metrics\n")
            (config / "example.yaml").write_text("key: example\n")
            archive = root / "backup.tar.gz"
            backup_dev.create(data, config, archive, vm)
            self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
            destination = root / "restore"
            backup_dev.restore(archive, destination)
            self.assertEqual((destination / "data/synthetic.txt").read_text(), "synthetic\n")
            self.assertEqual((destination / "config/example.yaml").read_text(), "key: example\n")
            self.assertEqual((destination / "victoriametrics/series.db").read_text(), "synthetic metrics\n")
            self.assertEqual((destination / "config/example.yaml").stat().st_mode & 0o777, 0o600)

    def test_round_trip_nested_manifest_named_file_and_member_count(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "data", root / "config", root / "vm"
            (data / "nested").mkdir(parents=True); config.mkdir(); vm.mkdir()
            (data / "nested/manifest.json").write_text("synthetic payload\n")
            archive = root / "backup.tar.gz"
            backup_dev.create(data, config, archive, vm)
            destination = root / "restore"
            backup_dev.restore(archive, destination)
            self.assertEqual((destination / "data/nested/manifest.json").read_text(), "synthetic payload\n")

    def test_restore_rejects_destination_below_symlinked_ancestor(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "data", root / "config", root / "vm"
            data.mkdir(); config.mkdir(); vm.mkdir()
            archive = root / "backup.tar.gz"
            backup_dev.create(data, config, archive, vm)
            real_destination = root / "real-destination"
            real_destination.mkdir()
            alias = root / "destination-alias"
            alias.symlink_to(real_destination, target_is_directory=True)
            destination = alias / "nested" / "restore"
            with self.assertRaisesRegex(ValueError, "destination"):
                backup_dev.restore(archive, destination)
            self.assertFalse((real_destination / "nested").exists())

    def test_create_member_limit_matches_actual_tar_members(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "data", root / "config", root / "vm"
            data.mkdir(); config.mkdir(); vm.mkdir()
            (data / "sample.txt").write_text("synthetic data\n")
            (config / "example.yaml").write_text("key: example\n")
            (vm / "series.db").write_text("synthetic metrics\n")
            backup_dev.create(data, config, root / "backup.tar.gz", vm)
            with tarfile.open(root / "backup.tar.gz", "r:gz") as archive:
                actual_count = len(archive.getmembers())
            with mock.patch.object(backup_dev, "MAX_MEMBERS", actual_count):
                backup_dev.create(data, config, root / "exact-limit.tar.gz", vm)
            with mock.patch.object(backup_dev, "MAX_MEMBERS", actual_count - 1):
                with self.assertRaisesRegex(ValueError, "member limit"):
                    backup_dev.create(data, config, root / "below-limit.tar.gz", vm)
            self.assertFalse((root / "below-limit.tar.gz").exists())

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

    def test_restore_cleans_staging_after_injected_disk_write_failure(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "data", root / "config", root / "vm"
            data.mkdir(); config.mkdir(); vm.mkdir()
            (data / "synthetic.txt").write_text("synthetic payload\n")
            archive = root / "backup.tar.gz"
            backup_dev.create(data, config, archive, vm)
            destination = root / "restore"
            with mock.patch.object(tarfile, "copyfileobj", side_effect=OSError("synthetic disk full")):
                with self.assertRaisesRegex(OSError, "disk full"):
                    backup_dev.restore(archive, destination)
            self.assertFalse(destination.exists())
            self.assertEqual(list(root.glob(".homemonitor-restore-*")), [])

    def test_restore_rejects_uncompressed_limit_and_cleans_staging(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            archive = root / "oversized.tar.gz"
            with tarfile.open(archive, "w:gz") as output:
                for name in ("data", "victoriametrics", "config"):
                    info = tarfile.TarInfo(name)
                    info.type = tarfile.DIRTYPE
                    output.addfile(info)
                info = tarfile.TarInfo("data/large.bin")
                info.size = 4096
                import io
                output.addfile(info, io.BytesIO(b"x" * info.size))
            destination = root / "restore"
            with mock.patch.object(backup_dev, "MAX_ARCHIVE_BYTES", 1024):
                with self.assertRaisesRegex(ValueError, "uncompressed"):
                    backup_dev.restore(archive, destination)
            self.assertFalse(destination.exists())
            self.assertEqual(list(root.glob(".homemonitor-restore-*")), [])

    def test_restore_rejects_compressed_size_limit_before_staging(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            archive = root / "backup.tar.gz"
            with tarfile.open(archive, "w:gz") as output:
                info = tarfile.TarInfo("data")
                info.type = tarfile.DIRTYPE
                output.addfile(info)
            destination = root / "restore"
            with mock.patch.object(backup_dev, "MAX_ARCHIVE_BYTES", 1):
                with self.assertRaisesRegex(ValueError, "archive size"):
                    backup_dev.restore(archive, destination)
            self.assertFalse(destination.exists())
            self.assertEqual(list(root.glob(".homemonitor-restore-*")), [])

    def test_restore_rejects_member_limit_and_cleans_staging(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            archive = root / "too-many-members.tar.gz"
            with tarfile.open(archive, "w:gz") as output:
                for name in ("data", "victoriametrics", "config", "data/file"):
                    info = tarfile.TarInfo(name)
                    if name in ("data", "victoriametrics", "config"):
                        info.type = tarfile.DIRTYPE
                        output.addfile(info)
                    else:
                        info.size = 1
                        import io
                        output.addfile(info, io.BytesIO(b"x"))
            destination = root / "restore"
            with mock.patch.object(backup_dev, "MAX_MEMBERS", 3):
                with self.assertRaisesRegex(ValueError, "member limit"):
                    backup_dev.restore(archive, destination)
            self.assertFalse(destination.exists())
            self.assertEqual(list(root.glob(".homemonitor-restore-*")), [])

    def test_create_rejects_member_limit_without_publishing(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "data", root / "config", root / "vm"
            data.mkdir(); config.mkdir(); vm.mkdir()
            (data / "synthetic.txt").write_text("synthetic payload\n")
            output = root / "backup.tar.gz"
            with mock.patch.object(backup_dev, "MAX_MEMBERS", 3):
                with self.assertRaisesRegex(ValueError, "member limit"):
                    backup_dev.create(data, config, output, vm)
            self.assertFalse(output.exists())

    def test_create_cleans_temporary_archive_after_publish_failure(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data, config, vm = root / "data", root / "config", root / "vm"
            data.mkdir(); config.mkdir(); vm.mkdir()
            (data / "synthetic.txt").write_text("synthetic payload\n")
            output = root / "backup.tar.gz"
            with mock.patch.object(backup_dev.os, "link", side_effect=OSError("synthetic disk full")):
                with self.assertRaisesRegex(OSError, "disk full"):
                    backup_dev.create(data, config, output, vm)
            self.assertFalse(output.exists())
            self.assertEqual(list(root.glob(".homemonitor-backup-*")), [])

    def test_create_rejects_symlink(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data = root / "data"
            config = root / "config"
            data.mkdir()
            config.mkdir()
            vm = root / "vm"; vm.mkdir()
            target = root / "outside"
            target.write_text("x")
            os.symlink(target, data / "linked")
            with self.assertRaises(ValueError):
                backup_dev.create(data,config,root/"backup.tar.gz",vm)


if __name__ == "__main__":
    unittest.main()
