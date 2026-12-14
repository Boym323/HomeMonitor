import importlib.util
import json
from pathlib import Path
import tempfile
import unittest


MODULE_PATH = Path(__file__).with_name("probe-vm-candidate-soak.py")
SPEC = importlib.util.spec_from_file_location("probe_vm_candidate_soak", MODULE_PATH)
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


class CandidateHistoryTests(unittest.TestCase):
    def test_only_the_requested_single_round_profile_is_full(self):
        self.assertTrue(probe.is_full_profile(5, 30, 30))
        self.assertFalse(probe.is_full_profile(15, 60, 30))
        self.assertFalse(probe.is_full_profile(5, 30, 15))

    def test_candidate_history_reuses_exact_live_series_identity(self):
        originals = (probe.DEVICES, probe.GAUGES, probe.COUNTERS,
                     probe.HISTORY_DAYS, probe.DAY_SAMPLES, probe.IMPORT_BATCH_SAMPLES)
        probe.DEVICES, probe.GAUGES, probe.COUNTERS = 2, 2, 1
        probe.HISTORY_DAYS, probe.DAY_SAMPLES, probe.IMPORT_BATCH_SAMPLES = 2, 3, 5
        try:
            payloads = list(probe.create_candidate_history(100, 102, 102 * 86400))
            rows = [line for payload in payloads for line in payload.decode().splitlines()]
        finally:
            (probe.DEVICES, probe.GAUGES, probe.COUNTERS,
             probe.HISTORY_DAYS, probe.DAY_SAMPLES, probe.IMPORT_BATCH_SAMPLES) = originals

        self.assertEqual(len(rows), 2 * (2 + 3) * 3)
        self.assertTrue(any("hm_bench_gauge_000" in row and 'device="synthetic-01"' in row
                            and 'homemonitor_unit="ratio"' in row for row in rows))
        self.assertTrue(any("hm_bench_counter_000_total" in row and 'device="synthetic-02"' in row
                            and 'homemonitor_unit="items"' in row for row in rows))


class SystemdLimitTests(unittest.TestCase):
    def test_parses_human_readable_systemd_runtime(self):
        self.assertEqual(probe.systemd_timespan_usec("12min\n"), 720_000_000)
        self.assertEqual(probe.systemd_timespan_usec("1h 40min\n"), 6_000_000_000)

    def test_rejects_unbounded_or_invalid_systemd_runtime(self):
        self.assertIsNone(probe.systemd_timespan_usec("infinity\n"))
        self.assertIsNone(probe.systemd_timespan_usec("not-a-timespan\n"))


class CandidateGraphValidationTests(unittest.TestCase):
    def test_query_scope_identifies_single_series_not_full_dashboard(self):
        self.assertEqual(probe.QUERY_SCOPE, {
            "series_per_request": 1,
            "metric": "hm_bench_gauge_000",
            "device": "synthetic-01",
            "full_dashboard": False,
        })

    def response(self, count=289, value=42):
        points = [[index, value] for index in range(count)]
        return json.dumps({
            "status": "success",
            "data": {"result": [{
                "metric": {"collector": "http_json", "device": "synthetic-01",
                           "homemonitor_kind": "gauge", "homemonitor_unit": "ratio"},
                "min": points, "avg": points, "max": points,
            }]},
        }).encode()

    def test_accepts_complete_nonempty_synthetic_graph(self):
        result = probe.validate_api_response(self.response(), "main", 289)
        self.assertEqual(result["series"], 1)
        self.assertEqual(result["non_null_points_by_stat"], {"min": 289, "avg": 289, "max": 289})

    def test_rejects_successful_empty_graph(self):
        with self.assertRaisesRegex(ValueError, "no complete series"):
            probe.validate_api_response(b'{"status":"success","data":{"result":[]}}', "main", 289)

    def test_rejects_incomplete_graph_coverage(self):
        with self.assertRaisesRegex(ValueError, "fewer than 289 points"):
            probe.validate_api_response(self.response(count=288), "main", 289)

    def test_rejects_out_of_range_gauge_values(self):
        with self.assertRaisesRegex(ValueError, "invalid synthetic gauge value"):
            probe.validate_api_response(self.response(value=999), "year", 289)


class FixtureEventTests(unittest.TestCase):
    def test_reads_timestamp_value_from_fixture_log_event(self):
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "fixture.log"
            log.write_text(
                "INFO fixture request path=/metrics generated_at=2026-12-14T06:00:00Z "
                "sample_timestamp_ms=1797228000000 samples=9600 burst_samples=1\n",
                encoding="utf-8",
            )
            self.assertEqual(probe.parse_fixture_events(log), [1797228000000])

    def test_rejects_fixture_event_with_wrong_profile_size(self):
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "fixture.log"
            log.write_text(
                "INFO fixture request path=/metrics generated_at=2026-12-14T06:00:00Z "
                "sample_timestamp_ms=1797228000000 samples=9 burst_samples=1\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "exactly 9,600"):
                probe.parse_fixture_events(log)


class PrometheusMetricParsingTests(unittest.TestCase):
    def test_sums_labeled_scrape_counters_without_defaulting_missing_values(self):
        metrics = probe.parse_prometheus_metrics(
            'vm_promscrape_scrapes_total{status_code="200"} 2\n'
            'vm_promscrape_scraped_samples_sum 19200\n',
            ("vm_promscrape_scrapes_total", "vm_promscrape_scraped_samples_sum",
             "vmagent_remotewrite_samples_dropped_total"),
        )
        self.assertEqual(metrics["vm_promscrape_scrapes_total"], 2)
        self.assertEqual(metrics["vm_promscrape_scraped_samples_sum"], 19200)
        self.assertIsNone(metrics["vmagent_remotewrite_samples_dropped_total"])


if __name__ == "__main__":
    unittest.main()
