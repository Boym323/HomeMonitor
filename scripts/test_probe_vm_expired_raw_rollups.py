import importlib.util
from datetime import datetime, timezone
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("expired_raw_rollups", ROOT / "probe-vm-expired-raw-rollups.py")
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


class ExpiredRawRollupProbeTest(unittest.TestCase):
    def test_builds_one_gauge_bucket_per_utc_day_with_four_outputs(self):
        start = datetime(2025, 1, 1, tzinfo=timezone.utc)
        rows = probe.daily_rollup_rows(start, 2)
        self.assertEqual(len(rows), 12)
        self.assertTrue(all('device="synthetic-retention"' in row for row in rows))
        self.assertTrue(all("homemonitor_kind=\"gauge\"" in row for row in rows))
        self.assertEqual(sum("_min{" in row for row in rows), 3)
        self.assertEqual(sum("_max{" in row for row in rows), 3)
        self.assertEqual(sum("_sum_samples{" in row for row in rows), 3)
        self.assertEqual(sum("_count_samples{" in row for row in rows), 3)
        self.assertTrue(any(row.endswith(" 1735689600000") for row in rows))
        self.assertTrue(any(row.endswith(" 1735862400000") for row in rows))

    def test_uses_only_synthetic_scalar_names_and_fixed_counts(self):
        rows = probe.daily_rollup_rows(datetime(2025, 1, 1, tzinfo=timezone.utc), 0)
        self.assertEqual(len(rows), 4)
        self.assertTrue(all(probe.METRIC in row for row in rows))
        self.assertTrue(any(row.endswith(" 7200 1735689600000") for row in rows))
        self.assertTrue(any(row.endswith(" 1440 1735689600000") for row in rows))


if __name__ == "__main__":
    unittest.main()
