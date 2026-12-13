"""Unit tests for the disposable full-profile raw parity probe."""

import importlib.util
import hashlib
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from datetime import datetime, timezone


SCRIPT = Path(__file__).with_name("parity-victoriametrics.py")
SPEC = importlib.util.spec_from_file_location("hm_vm_raw_parity", SCRIPT)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("could not load VictoriaMetrics raw parity probe")
PARITY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PARITY)


class FixtureContractTest(unittest.TestCase):
    def test_long_soaks_require_explicit_opt_in_and_stop_at_76_cycles(self):
        PARITY.validate_cycles(6)
        with self.assertRaisesRegex(ValueError, "allow-long-soak"):
            PARITY.validate_cycles(7)
        PARITY.validate_cycles(76, allow_long_soak=True)
        with self.assertRaisesRegex(ValueError, "between 1 and 76"):
            PARITY.validate_cycles(77, allow_long_soak=True)
        self.assertGreaterEqual(PARITY.EXPORT_LIMIT_BYTES, 80_500_000)

    def test_profile_contains_exactly_9600_unique_series(self):
        series = PARITY.expected_series()
        self.assertEqual(len(series), 9600)
        self.assertEqual(len(set(series)), 9600)
        self.assertIn(("synthetic-01", "hm_bench_gauge_000"), series)
        self.assertIn(("synthetic-24", "hm_bench_counter_199_total"), series)

    def test_gauge_and_counter_values_use_utc_minute(self):
        timestamp = 1_797_172_800_000
        self.assertEqual(PARITY.expected_value("gauge", 0, 0, timestamp), ((timestamp // 60_000 * 7) % 10_000) / 100)
        self.assertEqual(PARITY.expected_value("counter", 2, 3, timestamp), float(200_000 + 300 + timestamp // 60_000))


class ExportValidationTest(unittest.TestCase):
    def setUp(self):
        self.profile = patch.multiple(PARITY, DEVICES=1, GAUGES=1, COUNTERS=1, EXPECTED_SAMPLES=2)
        self.profile.start()
        self.addCleanup(self.profile.stop)
        self.timestamp = 1_797_172_800_000
        self.report = {
            "first_collection_times_utc": {"synthetic-01": "2026-12-13T14:40:00Z"},
            "last_collection_times_utc": {"synthetic-01": "2026-12-13T14:40:00Z"},
            "collection_calls_by_device": {"synthetic-01": 1},
            "samples_collected": 2,
        }
        # Pin the timestamp to the current synthetic fixture time used above.
        self.timestamp = int(datetime.fromisoformat(self.report["first_collection_times_utc"]["synthetic-01"].replace("Z", "+00:00")).astimezone(timezone.utc).timestamp() * 1000)
        self.rows = []
        for metric, (kind, unit, index) in PARITY.expected_series().items():
            device, name = metric
            self.rows.append({
                "metric": {"__name__": name, "collector": "http_json", "device": device,
                           "homemonitor_kind": kind, "homemonitor_unit": unit},
                "timestamps": [self.timestamp],
                "values": [PARITY.expected_value(kind, 0, index, self.timestamp)],
            })

    def export(self):
        return b"".join(json.dumps(row).encode() + b"\n" for row in self.rows)

    def test_exact_full_export_passes(self):
        data = self.export()
        result = PARITY.parse_and_verify_export(data, self.report)
        self.assertEqual(result, {
            "series": 2, "samples": 2, "labels_timestamps_values_equal": True, "duplicates": 0,
            "raw_export_bytes": len(data), "raw_export_sha256": hashlib.sha256(data).hexdigest(),
        })

    def test_multiple_cycles_require_equal_timestamps_for_every_series(self):
        second = self.timestamp + 60_000
        second_time = datetime.fromtimestamp(second / 1000, timezone.utc).isoformat().replace("+00:00", "Z")
        self.report["last_collection_times_utc"]["synthetic-01"] = second_time
        self.report["collection_calls_by_device"]["synthetic-01"] = 2
        self.report["samples_collected"] = 4
        for row in self.rows:
            labels = row["metric"]
            kind = labels["homemonitor_kind"]
            index = 0
            row["timestamps"] = [self.timestamp, second]
            row["values"].append(PARITY.expected_value(kind, 0, index, second))
        result = PARITY.parse_and_verify_export(self.export(), self.report)
        self.assertEqual(result["samples"], 4)

    def test_series_with_different_cycle_timestamps_fail(self):
        second = self.timestamp + 60_000
        second_time = datetime.fromtimestamp(second / 1000, timezone.utc).isoformat().replace("+00:00", "Z")
        self.report["last_collection_times_utc"]["synthetic-01"] = second_time
        self.report["collection_calls_by_device"]["synthetic-01"] = 2
        self.report["samples_collected"] = 4
        for row in self.rows:
            labels = row["metric"]
            row["timestamps"] = [self.timestamp, second]
            row["values"].append(PARITY.expected_value(labels["homemonitor_kind"], 0, 0, second))
        self.rows[1]["timestamps"] = [self.timestamp, second + 1]
        with self.assertRaisesRegex(ValueError, "timestamp differs|timestamps differ"):
            PARITY.parse_and_verify_export(self.export(), self.report)

    def test_duplicate_series_fails(self):
        with self.assertRaisesRegex(ValueError, "duplicate series"):
            PARITY.parse_and_verify_export(self.export() + self.export().splitlines(keepends=True)[0], self.report)

    def test_missing_point_fails(self):
        self.rows[0]["values"] = []
        with self.assertRaisesRegex(ValueError, "missing or duplicate points"):
            PARITY.parse_and_verify_export(self.export(), self.report)

    def test_wrong_labels_fail(self):
        self.rows[0]["metric"]["collector"] = "wrong"
        with self.assertRaisesRegex(ValueError, "labels differ"):
            PARITY.parse_and_verify_export(self.export(), self.report)

    def test_wrong_timestamp_fails(self):
        self.rows[0]["timestamps"] = [self.timestamp + 1]
        with self.assertRaisesRegex(ValueError, "timestamps differ"):
            PARITY.parse_and_verify_export(self.export(), self.report)

    def test_wrong_value_fails(self):
        self.rows[0]["values"] = [999]
        with self.assertRaisesRegex(ValueError, "value differs"):
            PARITY.parse_and_verify_export(self.export(), self.report)


if __name__ == "__main__":
    unittest.main()
