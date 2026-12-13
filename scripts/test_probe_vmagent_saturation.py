import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest


MODULE_PATH = Path(__file__).with_name("probe-vmagent-saturation.py")
SPEC = importlib.util.spec_from_file_location("probe_vmagent_saturation", MODULE_PATH)
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


class SaturationProbeTests(unittest.TestCase):
    def test_metric_totals_sum_labeled_series_and_preserve_missing_counters(self):
        metrics = """
# HELP vm_persistentqueue_bytes_dropped_total Bytes dropped from persistent queue.
vm_persistentqueue_bytes_dropped_total{url="a"} 10
vm_persistentqueue_bytes_dropped_total{url="b"} 5
vmagent_remotewrite_samples_dropped_total{url="a"} 3
"""
        totals = probe.metric_totals(metrics)
        self.assertEqual(totals["vm_persistentqueue_bytes_dropped_total"], 15)
        self.assertEqual(totals["vmagent_remotewrite_samples_dropped_total"], 3)
        self.assertIsNone(totals["vmagent_remotewrite_packets_dropped_total"])

    def test_full_export_verifies_values_and_counts_missing_samples(self):
        shard = "00"
        events = {shard: [1_000_000_000, 3_000_000_000]}
        instance = "127.0.0.1:19090"
        labels_by_series = probe.expected_series(shard, instance)
        rows = []
        for (device_name, metric), labels in labels_by_series.items():
            device = int(device_name[-2:]) - 1
            kind = "counter" if metric.endswith("_total") else "gauge"
            index = int(metric.removesuffix("_total").rsplit("_", 1)[-1])
            points = [
                (timestamp_ms, str(probe.burst_value(kind, device, index, sample_at_ns)))
                for base_ns in events[shard]
                for timestamp_ms, sample_at_ns in probe.sample_timestamps(base_ns, 2, 2_000_000_000)
            ]
            if metric == "hm_bench_gauge_000" and device_name == "synthetic-01":
                points = points[:3]
            rows.append(json.dumps({
                "metric": labels,
                "timestamps": [timestamp for timestamp, _ in points],
                "values": [value for _, value in points],
            }).encode() + b"\n")

        # VictoriaMetrics may change low significance digits on storage.
        adjusted = json.loads(rows[0])
        adjusted["values"][0] = str(float(adjusted["values"][0]) * (1 + 1e-13))
        rows[0] = json.dumps(adjusted).encode() + b"\n"

        result = probe.verify_export(io.BytesIO(b"".join(rows)), events, 1, {shard: instance}, 2, 2)
        self.assertEqual(result["series"], probe.SERIES_PER_TARGET)
        self.assertEqual(result["expected_samples"], probe.SERIES_PER_TARGET * 4)
        self.assertEqual(result["observed_samples"], probe.SERIES_PER_TARGET * 4 - 1)
        self.assertEqual(result["missing_samples"], 1)
        self.assertEqual(result["duplicate_series"], 0)
        self.assertEqual(result["precision_adjusted_samples"], 1)
        self.assertLessEqual(result["maximum_relative_value_error"], probe.MAX_VALUE_RELATIVE_ERROR)
        self.assertEqual(len(result["export_sha256"]), 64)
        self.assertEqual(result["per_shard"][shard]["missing_samples"], 1)
        self.assertEqual(result["per_shard"][shard]["minimum_samples_per_series"], 3)
        self.assertEqual(result["per_shard"][shard]["maximum_samples_per_series"], 4)
        adjusted["values"][0] = str(float(adjusted["values"][0]) * (1 + 1e-8))
        rows[0] = json.dumps(adjusted).encode() + b"\n"
        with self.assertRaisesRegex(ValueError, "sample value differs"):
            probe.verify_export(io.BytesIO(b"".join(rows)), events, 1, {shard: instance}, 2, 2)

    def test_full_export_rejects_duplicate_timestamps(self):
        shard = "00"
        instance = "127.0.0.1:19090"
        labels = probe.expected_series(shard, instance)
        first_labels = next(iter(labels.values()))
        rows = [json.dumps({"metric": first_labels, "timestamps": [500, 500], "values": [1, 1]}).encode() + b"\n"]
        with self.assertRaisesRegex(ValueError, "duplicate, unordered"):
            probe.verify_export(io.BytesIO(b"".join(rows)), {shard: [1_000_000_000]}, 1, {shard: instance}, 2, 2)

    def test_fixture_log_parser_keeps_nanosecond_timestamp(self):
        timestamp = "2026-12-13T22:25:00.123456789Z"
        timestamp_ms = 1_797_200_700_123
        content = (
            "2026/12/13 22:25:00 fixture request path=/metrics "
            f"generated_at={timestamp} sample_timestamp_ms={timestamp_ms} "
            f"samples={probe.SERIES_PER_TARGET * 16} burst_samples=16\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.log"
            path.write_text(content, encoding="utf-8")
            events = probe.parse_fixture_log(path, 16, 2)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0] % 1_000_000_000, 123_456_789)
        self.assertEqual(events[0] // 1_000_000, timestamp_ms)


if __name__ == "__main__":
    unittest.main()
