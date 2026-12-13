"""Unit tests for the disposable historical HomeMonitor query probe."""

import importlib.util
import json
from pathlib import Path
import unittest


SCRIPT = Path(__file__).with_name("probe-vm-history-query.py")
SPEC = importlib.util.spec_from_file_location("vm_history_query_probe", SCRIPT)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("could not load historical query probe")
PROBE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROBE)


class HistoryFixtureTest(unittest.TestCase):
    def test_fixture_has_one_daily_year_and_dense_complete_latest_day(self):
        start_day = 100
        end_day = start_day + PROBE.DAILY_HISTORY_DAYS
        end_seconds = end_day * 86400
        lines = [line for batch in PROBE.make_history("metric", "device", start_day, end_day, end_seconds)
                 for line in batch.decode().splitlines()]
        self.assertEqual(len(lines), PROBE.SERIES * (PROBE.DAILY_HISTORY_DAYS + PROBE.DAY_SAMPLES))
        for series in range(PROBE.SERIES):
            selected = [line for line in lines if f'series="{series:02d}"' in line]
            self.assertEqual(len(selected), PROBE.DAILY_HISTORY_DAYS + PROBE.DAY_SAMPLES)
            timestamps = [int(line.rsplit(" ", 1)[1]) for line in selected]
            self.assertEqual(len(timestamps), len(set(timestamps)))
            self.assertTrue(any(timestamp == (end_day - 1) * 86400 * 1000 for timestamp in timestamps))

    def test_graph_validation_requires_each_stat_to_have_aligned_points(self):
        rows = []
        for series in range(PROBE.SERIES):
            rows.append({"metric": {"series": str(series)}, **{
                stat: [[index, str(index)] for index in range(3)] for stat in ("min", "avg", "max")
            }})
        result = PROBE.validate_graph(json.dumps({"status": "success", "data": {"result": rows}}).encode(), 4, 3)
        self.assertEqual(result["series"], 4)
        self.assertEqual(result["non_null_points_by_stat"], {"min": 12, "avg": 12, "max": 12})

    def test_graph_validation_rejects_too_few_points(self):
        rows = [{"metric": {"series": str(series)}, **{stat: [[0, "1"]] for stat in ("min", "avg", "max")}}
                for series in range(PROBE.SERIES)]
        with self.assertRaisesRegex(ValueError, "fewer than 2"):
            PROBE.validate_graph(json.dumps({"status": "success", "data": {"result": rows}}).encode(), 4, 2)

    def test_graph_validation_rejects_missing_series(self):
        with self.assertRaisesRegex(ValueError, "unexpected status or series count"):
            PROBE.validate_graph(b'{"status":"success","data":{"result":[]}}', 4, 1)

    def test_graph_validation_rejects_duplicate_series_identity(self):
        rows = [{"metric": {"series": "same"}, **{
            stat: [[index, "1"] for index in range(2)] for stat in ("min", "avg", "max")
        }} for _ in range(PROBE.SERIES)]
        body = json.dumps({"status": "success", "data": {"result": rows}}).encode()
        with self.assertRaisesRegex(ValueError, "duplicate or missing series identities"):
            PROBE.validate_graph(body, PROBE.SERIES, 2)

    def test_graph_validation_rejects_nulls_with_incomplete_history(self):
        rows = [{"metric": {"series": str(series)}, **{
            stat: [[0, "1"], [1, None]] for stat in ("min", "avg", "max")
        }} for series in range(PROBE.SERIES)]
        body = json.dumps({"status": "success", "data": {"result": rows}}).encode()
        with self.assertRaisesRegex(ValueError, "non-null points"):
            PROBE.validate_graph(body, PROBE.SERIES, 2)


if __name__ == "__main__":
    unittest.main()
