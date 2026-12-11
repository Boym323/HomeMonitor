import importlib.util
from pathlib import Path
import tempfile
import threading
import time
import unittest

SPEC = importlib.util.spec_from_file_location("benchmark_vm_rollups", Path(__file__).with_name("benchmark-vm-rollups.py"))
benchmark = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(benchmark)


class BenchmarkHelpersTest(unittest.TestCase):
    def test_concurrent_writer_measurement_overlaps_all_workers(self):
        lock = threading.Lock()
        active = 0
        peak = 0

        def write(_worker):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            time.sleep(0.02)
            with lock:
                active -= 1

        elapsed = benchmark.run_concurrent_writes(write, workers=4)
        self.assertEqual(len(elapsed), 4)
        self.assertGreaterEqual(peak, 2)

    def test_metric_counter_reads_labeled_exposition(self):
        exposition = '\n'.join([
            'vm_rows_inserted_total{type="other"} 91',
            'vm_rows_inserted_total{type="prometheus"} 1234',
        ])
        self.assertEqual(benchmark.metric_counter(exposition, "vm_rows_inserted_total", {"type": "prometheus"}), 1234)

    def test_benchmark_rejects_tmpfs_and_requires_reserve(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            tmpfs_mount = f"30 20 0:25 / {temp} rw,nosuid - tmpfs tmpfs rw\n"
            with self.assertRaisesRegex(ValueError, "disk-backed"):
                benchmark.validate_data_dir(path, mountinfo=tmpfs_mount, available_bytes=8 * 1024**3)
            zfs_mount = f"30 20 0:25 / {temp} rw - zfs pool/dataset rw\n"
            with self.assertRaisesRegex(ValueError, "2 GiB"):
                benchmark.validate_data_dir(path, mountinfo=zfs_mount, available_bytes=2 * 1024**3 - 1)


if __name__ == "__main__":
    unittest.main()
