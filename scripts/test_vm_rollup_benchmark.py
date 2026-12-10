import math
import runpy
import unittest
from pathlib import Path


BENCHMARK = runpy.run_path(str(Path(__file__).with_name("benchmark-vm-rollups.py")), run_name="benchmark_vm_rollups")


class RollupBenchmarkTests(unittest.TestCase):
    def test_loopback_origin_is_required(self):
        self.assertEqual(BENCHMARK["local_origin"]("http://127.0.0.1:8428/"), "http://127.0.0.1:8428")
        for value in ("https://127.0.0.1:8428", "http://example.invalid", "http://127.0.0.1:8428/path", "http://user@127.0.0.1:8428"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                BENCHMARK["local_origin"](value)

    def test_generator_is_bounded_and_synthetic(self):
        lines = BENCHMARK["make_lines"]("gauge", "counter", 123000, 2)
        self.assertEqual(len(lines), 24 * 200 * 2)
        self.assertTrue(all(b"synthetic-" in line and b" 5 123000\n" in line for line in lines[::2]))
        self.assertTrue(all(b"homemonitor_kind=\"counter\"" in line and b" 5 123000\n" in line for line in lines[1::2]))

    def test_percentile_handles_short_latency_series(self):
        self.assertTrue(math.isclose(BENCHMARK["percentile"]([0.1, 0.3, 0.2], 0.95), 0.2))


if __name__ == "__main__":
    unittest.main()
