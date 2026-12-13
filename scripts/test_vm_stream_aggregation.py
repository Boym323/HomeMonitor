"""Unit tests for the disposable VictoriaMetrics aggregation acceptance tool."""

import importlib.util
from pathlib import Path
import sys
import unittest
from urllib.request import ProxyHandler
from unittest.mock import MagicMock, Mock, patch


SCRIPT = Path(__file__).with_name("test-vm-stream-aggregation.py")
SPEC = importlib.util.spec_from_file_location("vm_stream_aggregation_acceptance", SCRIPT)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("could not load stream aggregation acceptance script")
ACCEPTANCE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ACCEPTANCE)


def _http_response(body):
    response = MagicMock(status=200)
    response.read.return_value = body
    response.__enter__.return_value = response
    response.__exit__.return_value = None
    return response


def _fake_opener(*responses):
    opener = Mock()
    opener.open.side_effect = responses
    return opener


class ExportedPointsTest(unittest.TestCase):
    def test_vm_export_response_over_limit_is_rejected(self):
        response = _http_response(b"x" * ((2 << 20) + 1))
        with patch.object(ACCEPTANCE, "_open_request", return_value=response):
            with self.assertRaisesRegex(RuntimeError, "response exceeds 2 MiB"):
                ACCEPTANCE.request("http://127.0.0.1:8428", "/api/v1/export")
        response.read.assert_called_once_with((2 << 20) + 1)

    def test_http_requests_disable_proxies_and_redirects(self):
        vm_response = _http_response(b"accepted")
        api_response = _http_response(
            b'{"status":"success","data":{"resultType":"homemonitor","result":[{"max":[[1,"999"]]}]}}'
        )
        opener = _fake_opener(vm_response, api_response)
        with patch.object(ACCEPTANCE, "build_opener", create=True, return_value=opener) as build_opener:
            self.assertEqual(ACCEPTANCE.request("http://127.0.0.1:8428", "/write"), b"accepted")
            self.assertTrue(ACCEPTANCE.api_contains_max(
                "http://127.0.0.1:8080", "synthetic_gauge", "synthetic", 1000, 2000, 999
            ))
        self.assertEqual(build_opener.call_count, 2)
        for call in build_opener.call_args_list:
            handlers = call.args
            self.assertTrue(any(isinstance(handler, ProxyHandler) and handler.proxies == {} for handler in handlers))
            self.assertTrue(any(isinstance(handler, ACCEPTANCE._NoRedirectHandler) for handler in handlers))

    def test_main_requires_explicit_disposable_url_and_confirmation_before_http(self):
        cases = (
            ["--confirm-disposable-vm"],
            ["--url", "http://127.0.0.1:8428"],
        )
        for arguments in cases:
            with self.subTest(arguments=arguments):
                with patch.object(sys, "argv", [str(SCRIPT), *arguments]):
                    with patch.object(ACCEPTANCE, "request", side_effect=AssertionError("HTTP write attempted")):
                        with self.assertRaises(SystemExit):
                            ACCEPTANCE.main()

    def test_parser_preserves_duplicate_original_timestamps(self):
        response = (
            b'{"metric":{"device":"synthetic","homemonitor_kind":"gauge","homemonitor_unit":"celsius"},"values":[10,10],"timestamps":[1234,1234]}\n'
        )
        self.assertEqual(
            ACCEPTANCE.parse_exported_points(response, "synthetic", {"homemonitor_kind": "gauge", "homemonitor_unit": "celsius"}),
            [(1234, 10.0), (1234, 10.0)],
        )

    def test_parser_rejects_lost_rollup_identity_labels(self):
        response = b'{"metric":{"device":"synthetic","homemonitor_kind":"gauge"},"values":[10],"timestamps":[1234]}\n'
        with self.assertRaisesRegex(ValueError, "identity labels"):
            ACCEPTANCE.parse_exported_points(response, "synthetic", {"homemonitor_kind": "gauge", "homemonitor_unit": "celsius"})

    def test_victoria_metrics_service_template_deduplicates_replayed_samples(self):
        template = (SCRIPT.parents[1] / "deploy" / "victoriametrics.service.example").read_text()
        self.assertNotIn("-streamAggr.dedupInterval=", template)
        self.assertIn("-dedup.minScrapeInterval=1ms", template)

    def test_rollup_rules_preserve_device_and_unit_identity(self):
        config = (SCRIPT.parents[1] / "deploy" / "aggregation.yaml.example").read_text()
        rules = [part for part in config.split("- match:")[1:]]
        self.assertEqual(len(rules), 6)
        for rule in rules:
            with self.subTest(rule=rule.splitlines()[0]):
                self.assertRegex(rule, r"(?m)^  by: \[.*\bdevice\b.*\]")
                self.assertRegex(rule, r"(?m)^  by: \[.*\bhomemonitor_unit\b.*\]")
                self.assertRegex(rule, r"(?m)^  by: \[.*\bhomemonitor_kind\b.*\]")
                self.assertNotRegex(rule, r"(?m)^  dedup_interval:")

    def test_parser_rejects_mismatched_values_and_timestamps(self):
        response = b'{"metric":{"device":"synthetic"},"values":[10],"timestamps":[]}\n'
        with self.assertRaisesRegex(ValueError, "mismatched"):
            ACCEPTANCE.parse_exported_points(response, "synthetic")

    def test_parser_rejects_invalid_timestamp(self):
        response = b'{"metric":{"device":"synthetic"},"values":[10],"timestamps":["1234"]}\n'
        with self.assertRaisesRegex(ValueError, "timestamp"):
            ACCEPTANCE.parse_exported_points(response, "synthetic")

    def test_exported_metric_name_diagnostics_are_sorted_and_unique(self):
        response = b'{"status":"success","data":[{"__name__":"rollup"},{"__name__":"raw"},{"__name__":"rollup"}]}'
        with patch.object(ACCEPTANCE, "request", return_value=response) as request:
            self.assertEqual(ACCEPTANCE.exported_metric_names("http://127.0.0.1:8428"), ["raw", "rollup"])
        request.assert_called_once_with(
            "http://127.0.0.1:8428", "/api/v1/series", {"match[]": '{__name__!=""}'}
        )

    def test_stream_aggregation_diagnostics_select_only_related_metrics(self):
        response = b"# HELP vm_streamaggr_flush_total flushes\nvm_streamaggr_flush_total 2\nvm_rows_added_total 4\n"
        with patch.object(ACCEPTANCE, "request", return_value=response) as request:
            self.assertEqual(ACCEPTANCE.stream_aggr_metrics("http://127.0.0.1:8428"), [
                "# HELP vm_streamaggr_flush_total flushes", "vm_streamaggr_flush_total 2"
            ])
        request.assert_called_once_with("http://127.0.0.1:8428", "/metrics")

    def test_write_pacing_skips_only_exact_timestamp_replays(self):
        self.assertFalse(ACCEPTANCE.needs_dedup_wait(1234, 1234))
        self.assertTrue(ACCEPTANCE.needs_dedup_wait(1234, 1235))


class APIFallbackResponseTest(unittest.TestCase):
    def test_graph_parser_finds_expected_maximum_and_skips_gaps(self):
        response = b'{"status":"success","data":{"resultType":"homemonitor","result":[{"max":[[1,null],[2,"999"]]}]}}'
        self.assertTrue(ACCEPTANCE.graph_contains_max(response, 999))

    def test_graph_parser_does_not_accept_missing_maximum(self):
        response = b'{"status":"success","data":{"resultType":"homemonitor","result":[{"max":[[1,"1"]]}]}}'
        self.assertFalse(ACCEPTANCE.graph_contains_max(response, 999))


class LateWindowScheduleTest(unittest.TestCase):
    def test_interval_milliseconds_bounds_supported_units(self):
        for raw, expected in (("250ms", 250), ("5s", 5000), ("5m", 300000), ("1h", 3600000)):
            with self.subTest(raw=raw):
                self.assertEqual(ACCEPTANCE.interval_milliseconds(raw), expected)
        for raw in ("0s", "-1s", "5d", "25h"):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                ACCEPTANCE.interval_milliseconds(raw)

    def test_next_window_start_always_moves_forward_to_boundary(self):
        self.assertEqual(ACCEPTANCE.next_window_start_ms(300001, 300000), 600000)
        self.assertEqual(ACCEPTANCE.next_window_start_ms(600000, 300000), 900000)

    def test_on_time_baseline_moves_out_of_a_nearly_closed_window(self):
        self.assertEqual(ACCEPTANCE.on_time_baseline_timestamp_ms(9500, 10000), 11000)

    def test_complete_window_baseline_skips_the_vm_startup_window(self):
        self.assertEqual(ACCEPTANCE.complete_window_baseline_timestamp_ms(2500, 10000), 21000)
        self.assertEqual(ACCEPTANCE.complete_window_baseline_timestamp_ms(9500, 10000), 21000)

    def test_late_sample_is_scheduled_after_maximum_window_delay(self):
        now_ms = 300001
        interval_ms = 300000
        at_ms = ACCEPTANCE.late_sample_after_closed_window_ms(now_ms, interval_ms)
        window_start_ms = ACCEPTANCE.next_window_start_ms(now_ms, interval_ms)
        self.assertGreater(at_ms, window_start_ms + interval_ms * 9 // 10)

    def test_on_time_baseline_uses_next_window_when_current_is_more_than_half_over(self):
        self.assertEqual(ACCEPTANCE.on_time_baseline_timestamp_ms(299000, 300000), 301000)
        self.assertEqual(ACCEPTANCE.on_time_baseline_timestamp_ms(20000, 300000), 1000)
        self.assertEqual(ACCEPTANCE.on_time_baseline_timestamp_ms(0, 250), 25)

if __name__ == "__main__":
    unittest.main()
