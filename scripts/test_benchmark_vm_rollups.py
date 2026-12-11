import importlib.util
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("benchmark_vm_rollups", Path(__file__).with_name("benchmark-vm-rollups.py"))
benchmark = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(benchmark)


class BenchmarkHelpersTest(unittest.TestCase):
    def test_query_response_enforces_series_and_point_budgets(self):
        series = [{"metric": {"series": str(i)}, "values": [[1, "1"]] * 3} for i in range(2)]
        valid = json.dumps({"status": "success", "data": {"result": series}}).encode()
        self.assertEqual(benchmark.query_response_summary(valid, 2, 3), (2, 6, len(valid)))
        too_many_series = json.dumps({"status": "success", "data": {"result": series + [series[0]]}}).encode()
        with self.assertRaisesRegex(ValueError, "series limit"):
            benchmark.query_response_summary(too_many_series, 2, 3)
        too_many_points = json.dumps({"status": "success", "data": {"result": [series[0] | {"values": series[0]["values"] + [[2, "2"]]}]}}).encode()
        with self.assertRaisesRegex(ValueError, "point limit"):
            benchmark.query_response_summary(too_many_points, 2, 3)

    def test_query_warmup_retries_empty_result_until_ingest_is_visible(self):
        empty = json.dumps({"status": "success", "data": {"result": []}}).encode()
        one_point = json.dumps({"status": "success", "data": {"result": [{"metric": {}, "values": [[1, "1"]]}]}}).encode()
        responses = iter((empty, one_point))
        with patch.object(benchmark.time, "sleep"):
            elapsed, result = benchmark.wait_for_query_response(lambda: next(responses), 1, 1, timeout=1, interval=0)
        self.assertIsNotNone(elapsed)
        self.assertEqual(result, (1, 1))

    def test_daily_window_benchmark_uses_next_utc_boundary(self):
        now = 1_796_986_356
        self.assertEqual(benchmark.next_utc_day_boundary(now), 1_797_033_600)

    def test_daily_window_probe_skips_first_incomplete_utc_day(self):
        first_sample = 1_796_988_660  # 2026-12-11 11:31:00 UTC
        self.assertEqual(
            benchmark.next_full_utc_day_boundary(first_sample),
            1_797_120_000,  # 2026-12-13 00:00:00 UTC
        )

    def test_daily_window_probe_skips_first_incomplete_utc_day_near_midnight(self):
        first_sample = 1_797_033_060  # 2026-12-11 23:51:00 UTC
        self.assertEqual(
            benchmark.next_full_utc_day_boundary(first_sample),
            1_797_120_000,  # 2026-12-13 00:00:00 UTC
        )

    def test_daily_window_probe_requires_exact_hourly_and_daily_sample_counts(self):
        self.assertEqual(benchmark.validate_daily_rollup_counts([60.0], [1440.0]), (60.0, 1440.0))
        for hourly, daily in (([59.0], [1440.0]), ([60.0], [1439.0]), ([60.0, 60.0], [1440.0]), ([60.0], [])):
            with self.subTest(hourly=hourly, daily=daily), self.assertRaisesRegex(ValueError, "exactly the expected"):
                benchmark.validate_daily_rollup_counts(hourly, daily)

    def test_benchmark_data_path_must_match_process_storage_path(self):
        configured = benchmark.configured_storage_dir(["victoria-metrics", "-storageDataPath=/var/lib/vm-bench"])
        self.assertEqual(configured, Path("/var/lib/vm-bench"))
        self.assertIsNone(benchmark.configured_storage_dir(["victoria-metrics", "-httpListenAddr=127.0.0.1:8428"]))

    def test_stream_aggregation_output_samples_are_read_by_rule_position(self):
        exposition = '\n'.join([
            'vm_streamaggr_output_samples_total{outputs="increase_prometheus",name="none",path="/etc/homemonitor/aggregation.yaml",url="global",position="4"} 48',
            'vm_streamaggr_output_samples_total{outputs="sum_samples,count_samples,min,max",name="none",path="/etc/homemonitor/aggregation.yaml",url="global",position="3"} 192',
        ])
        self.assertEqual(benchmark.stream_aggregation_output_samples(exposition), {"4": 48.0, "3": 192.0})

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
