"""Unit tests for the disposable HomeMonitor queue capacity probe."""

import importlib.util
import json
from pathlib import Path
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("probe-homemonitor-queue-capacity.py")
SPEC = importlib.util.spec_from_file_location("hm_queue_capacity_probe", SCRIPT)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("could not load HomeMonitor queue capacity probe")
PROBE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROBE)


class QueueCapacityProbeTest(unittest.TestCase):
    def test_saturation_accounts_for_one_collection_cancelled_at_stop(self):
        self.assertEqual(PROBE.cancelled_samples_at_stop(374400, 369600, 11), 400)
        self.assertEqual(PROBE.cancelled_samples_at_stop(374000, 369600, 11), 0)
        self.assertEqual(PROBE.cancelled_samples_at_stop(375200, 369600, 11), 1200)

    def test_saturation_rejects_unexplained_or_excessive_unsubmitted_batches(self):
        for attempted, retained, dropped in ((374200, 369600, 11), (373600, 369600, 11),
                                             (384000, 369600, 11)):
            with self.subTest(attempted=attempted), self.assertRaisesRegex(ValueError, "does not reconcile"):
                PROBE.cancelled_samples_at_stop(attempted, retained, dropped)

    def test_queue_expected_reads_exact_synthetic_records(self):
        sample = {"metric": "hm_bench_gauge_000", "unit": "ratio", "kind": "gauge",
                  "labels": {"collector": "http_json", "device": "synthetic-01"},
                  "time": "2026-12-14T01:00:00.123456789Z", "value": 12.5}
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "000000000001.batch"
            path.write_text(json.dumps({"samples": [sample]}))
            expected, files = PROBE.queue_expected(Path(temporary))
        self.assertEqual(len(files), 1)
        self.assertEqual(expected[("hm_bench_gauge_000", "synthetic-01")]["points"],
                         {PROBE.epoch_milliseconds(sample["time"]): 12.5})

    def test_restart_cycle_adds_only_batches_the_queue_accepted(self):
        at = "2026-12-14T01:00:00Z"
        statuses = {f"fixture-{device:02d}": {"sample_count": 400, "storage_error": device > 2}
                    for device in range(1, 25)}
        report = {"scheduler_status": statuses,
                  "first_collection_times_utc": {f"synthetic-{device:02d}": at for device in range(1, 25)},
                  "queue": {"dropped_batches": 22}}
        expected = {}
        self.assertEqual(PROBE.add_successful_restart_cycle(expected, report), 2)
        self.assertEqual(len(expected), 800)
        self.assertIn(("hm_bench_gauge_000", "synthetic-01"), expected)
        self.assertNotIn(("hm_bench_gauge_000", "synthetic-03"), expected)

    def test_export_validation_checks_identity_timestamps_and_values(self):
        timestamp = PROBE.epoch_milliseconds("2026-12-14T01:00:00.123456789Z")
        slot = (timestamp // 1000) // 60
        gauge = ((1 * 17 + (slot % 10000) * 7) % 10000) / 100
        counter = 1 * 100000 + slot
        expected = {}
        for kind, metric, value, unit in (
            ("gauge", "hm_bench_gauge_000", gauge, "ratio"),
            ("counter", "hm_bench_counter_000_total", counter, "items"),
        ):
            sample = {"metric": metric, "unit": unit, "kind": kind,
                      "labels": {"collector": "http_json", "device": "synthetic-02"},
                      "time": "2026-12-14T01:00:00.123456789Z", "value": value}
            PROBE.add_expected_sample(expected, sample)
        rows = []
        for (metric, device), item in expected.items():
            rows.append({"metric": item["labels"], "timestamps": [timestamp],
                         "values": [str(item["points"][timestamp])]})
        result = PROBE.validate_export("\n".join(json.dumps(row) for row in rows).encode(), expected)
        self.assertEqual(result["series"], 2)
        self.assertEqual(result["samples"], 2)
        self.assertEqual(result["duplicates"], 0)
        rows[0]["timestamps"] = [timestamp, timestamp]
        rows[0]["values"] = ["12.5", "12.5"]
        with self.assertRaisesRegex(ValueError, "invalid or duplicate timestamps"):
            PROBE.validate_export("\n".join(json.dumps(row) for row in rows).encode(), expected)

    def test_filesystem_type_uses_the_most_specific_mount(self):
        mountinfo = (
            "1 0 0:1 / / rw - ext4 /dev/root rw\n"
            "2 1 0:2 / /var/tmp rw - tmpfs tmpfs rw\n"
            "3 2 0:3 / /var/tmp/data rw - ext4 /dev/data rw\n"
        )
        self.assertEqual(PROBE.filesystem_type(Path("/var/tmp/probe"), mountinfo), "tmpfs")
        self.assertEqual(PROBE.filesystem_type(Path("/var/tmp/data/probe"), mountinfo), "ext4")

    def test_persistent_report_may_be_a_sibling_of_disposable_runs(self):
        PROBE.validate_output_path(Path("/var/tmp/result.json"), Path("/var/tmp"))
        with self.assertRaisesRegex(ValueError, "outside the disposable run directory"):
            PROBE.validate_output_path(Path("/var/tmp/hm-queue-capacity-run/result.json"), Path("/var/tmp"))


if __name__ == "__main__":
    unittest.main()
