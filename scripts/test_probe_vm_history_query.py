"""Unit tests for the disposable historical HomeMonitor query probe."""

import importlib.util
import json
from pathlib import Path
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).with_name("probe-vm-history-query.py")
SPEC = importlib.util.spec_from_file_location("vm_history_query_probe", SCRIPT)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("could not load historical query probe")
PROBE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROBE)
TEST_SERIES = 4


class HistoryFixtureTest(unittest.TestCase):
    def test_acceptance_status_requires_all_three_latency_targets(self):
        passing = {"main_p95_pass": True, "day_p95_pass": True, "year_p95_pass": True}
        self.assertTrue(PROBE.all_latency_targets_pass(passing))
        passing["year_p95_pass"] = False
        self.assertFalse(PROBE.all_latency_targets_pass(passing))

    def test_rollup_cache_is_enabled_only_after_backfill_with_startup_reset(self):
        import_args = ["victoria-metrics", "-search.disableCache", "-retentionPeriod=2y"]
        self.assertEqual(PROBE.query_vm_args(import_args, False), import_args)
        cached_args = PROBE.query_vm_args(import_args, True)
        self.assertNotIn("-search.disableCache", cached_args)
        self.assertIn("-search.resetRollupResultCacheOnStartup", cached_args)
        self.assertIn("-retentionPeriod=2y", cached_args)

    def test_graph_profiles_cover_main_day_and_year_acceptance_shapes(self):
        profiles = PROBE.graph_query_profiles(100, 100 + PROBE.DAILY_HISTORY_DAYS)
        self.assertEqual(set(profiles), {"main", "day", "year"})
        self.assertEqual(profiles["main"][2:], (500, PROBE.DAY_GRAPH_POINTS))
        self.assertEqual(profiles["day"][2:], (PROBE.DAY_SAMPLES + 1, PROBE.DAY_GRAPH_POINTS))
        self.assertEqual(profiles["year"][2:], (PROBE.DAILY_HISTORY_DAYS + 1, PROBE.DAILY_HISTORY_DAYS))
        self.assertEqual(PROBE.MAIN_P95_TARGET_SECONDS, 0.5)

    def test_fixture_has_one_daily_year_and_dense_complete_latest_day(self):
        start_day = 100
        end_day = start_day + PROBE.DAILY_HISTORY_DAYS
        end_seconds = end_day * 86400
        devices = 2
        series_per_device = 4
        day_samples = 3
        lines = [line for batch in PROBE.make_history(start_day, end_day, end_seconds, devices=devices,
                                                       series_per_device=series_per_device, day_samples=day_samples,
                                                       batch_samples=17)
                 for line in batch.decode().splitlines()]
        self.assertEqual(len(lines), devices * series_per_device * (PROBE.DAILY_HISTORY_DAYS + day_samples))
        timestamps_in_write_order = [int(line.rsplit(" ", 1)[1]) for line in lines]
        self.assertEqual(timestamps_in_write_order, sorted(timestamps_in_write_order))
        groups = {}
        for line in lines:
            metric_labels = line.split(" ", 1)[0]
            groups.setdefault(metric_labels, []).append(line)
        self.assertEqual(len(groups), devices * series_per_device)
        for selected in groups.values():
            self.assertEqual(len(selected), PROBE.DAILY_HISTORY_DAYS + day_samples)
            timestamps = [int(line.rsplit(" ", 1)[1]) for line in selected]
            self.assertEqual(len(timestamps), len(set(timestamps)))
            self.assertTrue(any(timestamp == (end_day - 1) * 86400 * 1000 for timestamp in timestamps))
        self.assertEqual(PROBE.ACTIVE_SERIES, 9600)
        self.assertEqual(PROBE.ACTIVE_SERIES / 60, 160)

    def test_series_inventory_requires_all_expected_device_metric_pairs(self):
        rows = [
            {"device": f"synthetic-{device:02d}", "__name__": f"hm_history_{kind}_{'total_' if kind == 'counter' else ''}{series:03d}"}
            for device in range(PROBE.DEVICES)
            for kind in ("gauge", "counter")
            for series in range(PROBE.SERIES_PER_DEVICE // 2)
        ]
        response = json.dumps({"status": "success", "data": rows}).encode()
        with patch.object(PROBE, "request_bytes", return_value=response) as request:
            self.assertEqual(PROBE.verify_active_series("http://127.0.0.1:8428", 1000, 2000), {
                "series": 9600, "devices": 24, "series_per_device": 400,
            })
        self.assertIn("start=1000", request.call_args.args[0])
        self.assertIn("end=2000", request.call_args.args[0])

    def test_series_inventory_rejects_missing_device_series(self):
        response = json.dumps({"status": "success", "data": []}).encode()
        with patch.object(PROBE, "request_bytes", return_value=response):
            with self.assertRaisesRegex(ValueError, "active-series mismatch"):
                PROBE.verify_active_series("http://127.0.0.1:8428", 1000, 2000)

    def test_victoria_metrics_historical_backfill_flags_disable_cache_and_auto_reset(self):
        source = SCRIPT.read_text()
        self.assertIn('"-search.disableCache"', source)
        self.assertIn('"-search.disableAutoCacheReset"', source)

    def test_go_compiler_lookup_includes_the_standard_toolchain_location(self):
        with patch.object(PROBE.shutil, "which", return_value="/toolchain/go") as which:
            self.assertEqual(PROBE.find_go_binary(), "/toolchain/go")
        self.assertIn("/usr/local/go/bin", which.call_args.kwargs["path"])

    def test_go_compiler_lookup_fails_explicitly_when_missing(self):
        with patch.object(PROBE.shutil, "which", return_value=None):
            with self.assertRaisesRegex(RuntimeError, "Go compiler is not available"):
                PROBE.find_go_binary()

    def test_build_uses_bounded_parallelism_and_restores_home_for_transient_units(self):
        source = SCRIPT.read_text()
        self.assertIn('[go_binary, "build", "-p", "2",', source)
        self.assertIn('go_env.setdefault("HOME", str(Path.home()))', source)

    def test_latency_summary_retains_each_request_and_uses_nearest_rank_p95(self):
        durations = [float(value) for value in range(1, 31)]
        summary = PROBE.summarize_latencies(durations)
        self.assertEqual(summary["requests"], 30)
        self.assertEqual(summary["p95_method"], "nearest_rank")
        self.assertEqual(summary["p95_seconds"], 29.0)
        self.assertEqual(summary["max_seconds"], 30.0)
        self.assertEqual(summary["latency_seconds"], durations)

    def test_victoria_storage_metric_parser_reads_series_types_and_skips_comments(self):
        metrics = """# HELP vm_data_size_bytes storage size
# TYPE vm_data_size_bytes gauge
vm_data_size_bytes{type="storage/small"} 123.5
vm_data_size_bytes{type="indexdb/file"} 45
vm_rows{type="storage/small"} 100
unrelated_metric 99
"""
        self.assertEqual(PROBE.parse_victoria_metric_samples(metrics, "vm_data_size_bytes"),
                         [("storage/small", 123.5), ("indexdb/file", 45.0)])
        self.assertEqual(PROBE.parse_victoria_metric_samples(metrics, "vm_rows"), [("storage/small", 100.0)])

    def test_graph_validation_requires_each_stat_to_have_aligned_points(self):
        rows = []
        for series in range(TEST_SERIES):
            rows.append({"metric": {"series": str(series)}, **{
                stat: [[index, str(index)] for index in range(3)] for stat in ("min", "avg", "max")
            }})
        result = PROBE.validate_graph(json.dumps({"status": "success", "data": {"result": rows}}).encode(), TEST_SERIES, 3)
        self.assertEqual(result["series"], TEST_SERIES)
        self.assertEqual(result["non_null_points_by_stat"], {"min": TEST_SERIES * 3, "avg": TEST_SERIES * 3, "max": TEST_SERIES * 3})

    def test_graph_validation_rejects_too_few_points(self):
        rows = [{"metric": {"series": str(series)}, **{stat: [[0, "1"]] for stat in ("min", "avg", "max")}}
                for series in range(TEST_SERIES)]
        with self.assertRaisesRegex(ValueError, "fewer than 2"):
            PROBE.validate_graph(json.dumps({"status": "success", "data": {"result": rows}}).encode(), TEST_SERIES, 2)

    def test_graph_validation_rejects_missing_series(self):
        with self.assertRaisesRegex(ValueError, "unexpected status or series count"):
            PROBE.validate_graph(b'{"status":"success","data":{"result":[]}}', 4, 1)

    def test_graph_validation_rejects_duplicate_series_identity(self):
        rows = [{"metric": {"series": "same"}, **{
            stat: [[index, "1"] for index in range(2)] for stat in ("min", "avg", "max")
        }} for _ in range(TEST_SERIES)]
        body = json.dumps({"status": "success", "data": {"result": rows}}).encode()
        with self.assertRaisesRegex(ValueError, "duplicate or missing series identities"):
            PROBE.validate_graph(body, TEST_SERIES, 2)

    def test_graph_validation_rejects_nulls_with_incomplete_history(self):
        rows = [{"metric": {"series": str(series)}, **{
            stat: [[0, "1"], [1, None]] for stat in ("min", "avg", "max")
        }} for series in range(TEST_SERIES)]
        body = json.dumps({"status": "success", "data": {"result": rows}}).encode()
        with self.assertRaisesRegex(ValueError, "non-null points"):
            PROBE.validate_graph(body, TEST_SERIES, 2)

    def test_graph_validation_rejects_forged_complete_year_rollups(self):
        row = {"metric": {"series": "synthetic"}, **{
            stat: [[index, "999"] for index in range(2)] for stat in ("min", "avg", "max")
        }}
        body = json.dumps({"status": "success", "data": {"result": [row]}}).encode()
        with self.assertRaisesRegex(ValueError, "out-of-range"):
            PROBE.validate_graph(body, 1, 2, max_value=100)


if __name__ == "__main__":
    unittest.main()
