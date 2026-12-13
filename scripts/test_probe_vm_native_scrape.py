import importlib.util
from pathlib import Path
import tempfile
import unittest


ROOT = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("native_scrape", ROOT / "probe-vm-native-scrape.py")
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


class NativeScrapeProbeTest(unittest.TestCase):
    def test_reads_only_complete_fixture_scrapes(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "fixture.log"
            log.write_text(
                "2026 fixture request path=/metrics generated_at=now sample_timestamp_ms=1797193499463 "
                "samples=9600 burst_samples=1\n",
                encoding="utf-8",
            )
            self.assertEqual(probe.fixture_scrape_timestamps(log), [1797193499463])

    def test_rejects_truncated_fixture_scrape(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "fixture.log"
            log.write_text(
                "fixture request path=/metrics sample_timestamp_ms=1797193499463 samples=9599 burst_samples=1\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(RuntimeError, "expected 9,600-sample profile"):
                probe.fixture_scrape_timestamps(log)

    def test_restart_report_basis_covers_each_synthetic_device(self):
        report = probe.queue_report_from_timestamps([1797193499463, 1797193559463])
        self.assertEqual(report["samples_collected"], 19_200)
        self.assertEqual(len(report["first_collection_times_utc"]), 24)
        self.assertEqual(set(report["collection_calls_by_device"].values()), {2})

    def test_long_soak_requires_explicit_opt_in_and_is_bounded(self):
        probe.validate_scrapes(6)
        with self.assertRaisesRegex(ValueError, "require --allow-long-soak"):
            probe.validate_scrapes(7)
        probe.validate_scrapes(76, allow_long_soak=True)
        with self.assertRaisesRegex(ValueError, "between 1 and 76"):
            probe.validate_scrapes(77, allow_long_soak=True)


if __name__ == "__main__":
    unittest.main()
