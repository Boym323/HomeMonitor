"""Keep the A/B/C benchmark timestamp contract explicit."""

import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class BenchmarkScrapeConfigTest(unittest.TestCase):
    def test_native_and_vmagent_scrapes_honor_fixture_timestamps(self):
        for name in ("victoriametrics-scrape.yml", "vmagent-scrape.yml"):
            with self.subTest(config=name):
                text = (ROOT / "configs" / "benchmark" / name).read_text(encoding="utf-8")
                self.assertRegex(text, re.compile(r"(?m)^\s+honor_timestamps:\s*true\s*$"))
                self.assertRegex(text, re.compile(r"(?m)^\s+honor_labels:\s*true\s*$"))


if __name__ == "__main__":
    unittest.main()
