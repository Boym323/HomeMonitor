"""Unit tests for the disposable VictoriaMetrics aggregation acceptance tool."""

import importlib.util
from pathlib import Path
import unittest


SCRIPT = Path(__file__).with_name("test-vm-stream-aggregation.py")
SPEC = importlib.util.spec_from_file_location("vm_stream_aggregation_acceptance", SCRIPT)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("could not load stream aggregation acceptance script")
ACCEPTANCE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ACCEPTANCE)


class ExportedPointsTest(unittest.TestCase):
    def test_parser_preserves_duplicate_original_timestamps(self):
        response = (
            b'{"metric":{"device":"synthetic"},"values":[10,10],"timestamps":[1234,1234]}\n'
        )
        self.assertEqual(
            ACCEPTANCE.parse_exported_points(response, "synthetic"),
            [(1234, 10.0), (1234, 10.0)],
        )

    def test_parser_rejects_mismatched_values_and_timestamps(self):
        response = b'{"metric":{"device":"synthetic"},"values":[10],"timestamps":[]}\n'
        with self.assertRaisesRegex(ValueError, "mismatched"):
            ACCEPTANCE.parse_exported_points(response, "synthetic")

    def test_parser_rejects_invalid_timestamp(self):
        response = b'{"metric":{"device":"synthetic"},"values":[10],"timestamps":["1234"]}\n'
        with self.assertRaisesRegex(ValueError, "timestamp"):
            ACCEPTANCE.parse_exported_points(response, "synthetic")


if __name__ == "__main__":
    unittest.main()
