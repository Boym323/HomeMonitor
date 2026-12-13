"""Unit tests for the disposable live raw-query API probe."""

import importlib.util
import json
from pathlib import Path
import unittest


SCRIPT = Path(__file__).with_name("probe-vm-raw-api.py")
SPEC = importlib.util.spec_from_file_location("hm_vm_raw_api_probe", SCRIPT)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("could not load VictoriaMetrics raw API probe")
PROBE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROBE)


def graph_response(row):
    return json.dumps({"status": "success", "data": {"result": [row]}}).encode()


class RawGraphValidationTest(unittest.TestCase):
    def test_fixture_sampling_offsets_are_irregular(self):
        gaps = [right - left for left, right in zip(PROBE.SAMPLE_OFFSETS_SECONDS, PROBE.SAMPLE_OFFSETS_SECONDS[1:])]
        self.assertGreater(len(set(gaps)), 1)

    def test_gauge_spike_min_average_and_max_are_checked(self):
        row = {"min": [[0, None], [1, "5"]], "avg": [[0, None], [1, "12.5"]], "max": [[0, None], [1, "20"]]}
        self.assertEqual(PROBE.validate_graph(graph_response(row), "gauge"), {"min": 5, "avg": 12.5, "max": 20})

    def test_counter_reset_uses_reset_aware_delta(self):
        self.assertEqual(PROBE.validate_graph(graph_response({"avg": [[0, None], [1, "18"]]}), "counter"), {"increase": 18})

    def test_missing_gauge_statistic_fails(self):
        row = {"min": [[0, None], [1, "5"]], "avg": [[0, None], [1, "12.5"]]}
        with self.assertRaisesRegex(ValueError, "raw gauge max"):
            PROBE.validate_graph(graph_response(row), "gauge")

    def test_missing_counter_series_fails(self):
        with self.assertRaisesRegex(ValueError, "exactly one series"):
            PROBE.validate_graph(json.dumps({"status": "success", "data": {"result": []}}).encode(), "counter")

    def test_empty_window_cannot_be_filled_with_zero(self):
        row = {"min": [[0, 0], [1, "5"]], "avg": [[0, 0], [1, "12.5"]], "max": [[0, 0], [1, "20"]]}
        with self.assertRaisesRegex(ValueError, "preserve the empty window as null"):
            PROBE.validate_graph(graph_response(row), "gauge")

    def test_later_null_does_not_substitute_for_empty_leading_window(self):
        row = {"min": [[0, 0], [1, None], [2, "5"]],
               "avg": [[0, 0], [1, None], [2, "12.5"]],
               "max": [[0, 0], [1, None], [2, "20"]]}
        with self.assertRaisesRegex(ValueError, "preserve the empty window as null"):
            PROBE.validate_graph(graph_response(row), "gauge")


if __name__ == "__main__":
    unittest.main()
