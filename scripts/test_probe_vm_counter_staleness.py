"""Unit tests for the disposable VictoriaMetrics counter staleness probe."""

import importlib.util
from pathlib import Path
import unittest


SCRIPT = Path(__file__).with_name("probe-vm-counter-staleness.py")
SPEC = importlib.util.spec_from_file_location("vm_counter_staleness_probe", SCRIPT)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("could not load VictoriaMetrics counter staleness probe")
PROBE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROBE)


class CounterStalenessProbeTest(unittest.TestCase):
    def test_only_plain_loopback_origins_are_accepted(self):
        self.assertEqual(PROBE.local_origin("http://127.0.0.1:8428/"), "http://127.0.0.1:8428")
        for value in ("https://127.0.0.1:8428", "http://example.test:8428", "http://user@127.0.0.1:8428", "http://127.0.0.1:8428/path"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                PROBE.local_origin(value)

    def test_export_filters_for_this_run_and_separates_counter_rules(self):
        body = b'\n'.join([
            b'{"metric":{"__name__":"homemonitor_staleness_probe_total:10s_by_probe_run_id_increase_prometheus","probe":"default","run_id":"run1"},"timestamps":[10,20],"values":[10,0]}',
            b'{"metric":{"__name__":"homemonitor_staleness_probe_total:10s_by_probe_run_id_increase_prometheus","probe":"extended","run_id":"run1"},"timestamps":[10,20],"values":[10,10]}',
            b'{"metric":{"__name__":"homemonitor_staleness_probe_total:10s_by_probe_run_id_increase_prometheus","probe":"default","run_id":"other"},"timestamps":[10],"values":[999]}',
        ])
        points = PROBE.parse_export(body, "homemonitor_staleness_probe_total:10s_by_probe_run_id_increase_prometheus", "run1")
        self.assertEqual(PROBE.check_last_increases(points), {"default": 0.0, "extended": 10.0})

    def test_probe_fails_when_default_rule_does_not_demonstrate_expiry(self):
        points = {"default": [(20, 10.0)], "extended": [(20, 10.0)]}
        with self.assertRaisesRegex(ValueError, "default last increase expected 0"):
            PROBE.check_last_increases(points)

    def test_fixture_timing_fits_inside_explicit_staleness_budget(self):
        self.assertGreater(PROBE.GAP_SECONDS, PROBE.INTERVAL_SECONDS * 2)
        self.assertLess(PROBE.GAP_SECONDS, 40)


if __name__ == "__main__":
    unittest.main()
