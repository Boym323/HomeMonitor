import importlib.util
import io
import json
from pathlib import Path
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
        cycles = {shard: [1_000, 2_000]}
        instance = "127.0.0.1:19090"
        labels_by_series = probe.expected_series(shard, instance)
        rows = []
        for (device_name, metric), labels in labels_by_series.items():
            device = int(device_name[-2:]) - 1
            kind = "counter" if metric.endswith("_total") else "gauge"
            index = int(metric.removesuffix("_total").rsplit("_", 1)[-1])
            timestamps = [1_000, 2_000]
            values = [
                str(probe.expected_value(kind, device, index, cycle))
                for cycle in range(len(timestamps))
            ]
            if metric == "hm_bench_gauge_000" and device_name == "synthetic-01":
                timestamps = timestamps[:1]
                values = values[:1]
            rows.append(json.dumps({"metric": labels, "timestamps": timestamps, "values": values}).encode() + b"\n")

        result = probe.verify_export(io.BytesIO(b"".join(rows)), cycles, 1, {shard: instance})
        self.assertEqual(result["series"], probe.SERIES_PER_TARGET)
        self.assertEqual(result["expected_samples"], probe.SERIES_PER_TARGET * 2)
        self.assertEqual(result["observed_samples"], probe.SERIES_PER_TARGET * 2 - 1)
        self.assertEqual(result["missing_samples"], 1)
        self.assertEqual(result["duplicate_series"], 0)
        self.assertEqual(len(result["export_sha256"]), 64)
        self.assertEqual(result["per_shard"][shard]["missing_samples"], 1)
        self.assertEqual(result["per_shard"][shard]["minimum_samples_per_series"], 1)
        self.assertEqual(result["per_shard"][shard]["maximum_samples_per_series"], 2)

    def test_full_export_rejects_duplicate_timestamps(self):
        shard = "00"
        instance = "127.0.0.1:19090"
        labels = probe.expected_series(shard, instance)
        first_labels = next(iter(labels.values()))
        rows = [json.dumps({"metric": first_labels, "timestamps": [1_000, 1_000], "values": [1, 1]}).encode() + b"\n"]
        with self.assertRaisesRegex(ValueError, "duplicate, unordered"):
            probe.verify_export(io.BytesIO(b"".join(rows)), {shard: [1_000]}, 1, {shard: instance})


if __name__ == "__main__":
    unittest.main()
