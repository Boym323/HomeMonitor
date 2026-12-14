#!/usr/bin/env python3
"""Verify retry deduplication, gauge rollups, and counter resets on isolated vmsingle."""

import argparse
from datetime import datetime, timezone
import json
import math
import os
import re
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def _open_request(request: Request, timeout: int = 5):
    opener = build_opener(ProxyHandler({}), _NoRedirectHandler())
    return opener.open(request, timeout=timeout)


def local_origin(raw: str) -> str:
    parsed = urlsplit(raw)
    if parsed.scheme != "http" or parsed.username or parsed.password or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("URL must be a plain local HTTP origin")
    if parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise ValueError("synthetic aggregation test is restricted to loopback")
    return raw.rstrip("/")


def interval_milliseconds(raw: str) -> int:
    match = re.fullmatch(r"([1-9][0-9]*)(ms|s|m|h)", raw)
    if match is None:
        raise ValueError("invalid aggregation interval")
    value = int(match.group(1))
    scale = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000}[match.group(2)]
    interval = value * scale
    if interval > 24 * 60 * 60 * 1000:
        raise ValueError("aggregation interval is too large")
    return interval


def next_window_start_ms(now_ms: int, interval_ms: int) -> int:
    return (now_ms // interval_ms + 1) * interval_ms


def on_time_baseline_timestamp_ms(now_ms: int, interval_ms: int) -> int:
    window_start_ms = now_ms - now_ms % interval_ms
    if now_ms - window_start_ms > interval_ms // 2:
        window_start_ms += interval_ms
    baseline_offset_ms = max(3, min(1000, interval_ms // 10))
    return window_start_ms + baseline_offset_ms


def complete_window_baseline_timestamp_ms(now_ms: int, interval_ms: int) -> int:
    baseline_offset_ms = max(3, min(1000, interval_ms // 10))
    return next_window_start_ms(now_ms, interval_ms) + interval_ms + baseline_offset_ms


def late_sample_after_closed_window_ms(now_ms: int, interval_ms: int) -> int:
    window_start_ms = next_window_start_ms(now_ms, interval_ms)
    maximum_delay_ms = interval_ms * 9 // 10
    margin_ms = max(1000, interval_ms // 20)
    return window_start_ms + maximum_delay_ms + margin_ms


def request(base: str, path: str, query: dict[str, str] | None = None, body: bytes | None = None) -> bytes:
    url = base + path
    if query:
        url += "?" + urlencode(query)
    headers = {"Content-Type": "text/plain; version=0.0.4"} if body else {}
    with _open_request(Request(url, data=body, headers=headers), timeout=5) as response:
        data = response.read((2 << 20) + 1)
        if len(data) > 2 << 20:
            raise RuntimeError("VictoriaMetrics response exceeds 2 MiB")
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f"VictoriaMetrics returned HTTP {response.status}")
        return data


def parse_exported_points(data: bytes, device: str, identity: dict[str, str] | None = None) -> list[tuple[int, float]]:
    points = []
    for line in data.splitlines():
        if not line:
            continue
        record = json.loads(line)
        if record.get("metric", {}).get("device") != device:
            continue
        labels = record["metric"]
        if identity and any(labels.get(name) != value for name, value in identity.items()):
            raise ValueError(f"VictoriaMetrics changed rollup identity labels: {labels}")
        timestamps = record.get("timestamps")
        values = record.get("values")
        if not isinstance(timestamps, list) or not isinstance(values, list) or len(timestamps) != len(values):
            raise ValueError("VictoriaMetrics export returned mismatched values and timestamps")
        for timestamp, value in zip(timestamps, values, strict=True):
            if type(timestamp) is not int:
                raise ValueError("VictoriaMetrics export returned an invalid timestamp")
            numeric_value = float(value)
            if not math.isfinite(numeric_value):
                raise ValueError("VictoriaMetrics export returned a non-finite value")
            points.append((timestamp, numeric_value))
    return points


def graph_contains_max(data: bytes, expected: float) -> bool:
    response = json.loads(data)
    if not isinstance(response, dict) or response.get("status") != "success":
        raise ValueError("HomeMonitor API returned an unsuccessful graph response")
    result = response.get("data", {}).get("result")
    if not isinstance(result, list):
        raise ValueError("HomeMonitor API returned an invalid graph result")
    for series in result:
        if not isinstance(series, dict) or not isinstance(series.get("max"), list):
            continue
        for point in series["max"]:
            if not isinstance(point, list) or len(point) < 2 or point[1] is None:
                continue
            try:
                value = float(point[1])
            except (TypeError, ValueError):
                continue
            if math.isfinite(value) and math.isclose(value, expected, rel_tol=1e-9, abs_tol=1e-9):
                return True
    return False


def api_contains_max(base: str, metric: str, device: str, from_ms: int, to_ms: int, expected: float) -> bool:
    from_time = datetime.fromtimestamp(from_ms / 1000, timezone.utc).isoformat().replace("+00:00", "Z")
    to_time = datetime.fromtimestamp(to_ms / 1000, timezone.utc).isoformat().replace("+00:00", "Z")
    query = urlencode({"metric": metric, "device": device, "from": from_time, "to": to_time, "width": "1500", "kind": "gauge"})
    with _open_request(Request(base + "/api/v1/metrics?" + query), timeout=5) as response:
        data = response.read((2 << 20) + 1)
        if response.status != 200 or len(data) > 2 << 20:
            raise RuntimeError("HomeMonitor API returned an invalid response")
    return graph_contains_max(data, expected)


def exported_points(base: str, metric: str, device: str, identity: dict[str, str] | None = None) -> list[tuple[int, float]]:
    data = request(base, "/api/v1/export", {"match[]": metric, "extra_label": f"device={device}"})
    return parse_exported_points(data, device, identity)


def exported_values(base: str, metric: str, device: str, identity: dict[str, str] | None = None) -> list[float]:
    return [value for _, value in exported_points(base, metric, device, identity)]


def needs_dedup_wait(previous_timestamp: int | None, timestamp: int) -> bool:
    return previous_timestamp is not None and previous_timestamp != timestamp


def exported_metric_names(base: str) -> list[str]:
    data = request(base, "/api/v1/series", {"match[]": '{__name__!=""}'})
    records = json.loads(data)
    if isinstance(records, dict) and records.get("status") == "success":
        records = records.get("data")
    if not isinstance(records, list):
        raise ValueError("VictoriaMetrics series response is invalid")
    return sorted({record.get("__name__", "") for record in records if isinstance(record, dict)})


def stream_aggr_metrics(base: str) -> list[str]:
    data = request(base, "/metrics")
    return [line for line in data.decode("utf-8", errors="replace").splitlines() if "streamaggr" in line.lower()]


def close(actual: float, expected: float) -> bool:
    return math.isclose(actual, expected, rel_tol=1e-9, abs_tol=1e-9)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="explicit loopback origin of a disposable VictoriaMetrics instance")
    parser.add_argument(
        "--confirm-disposable-vm", action="store_true",
        help="confirm that --url points to an isolated instance safe for synthetic writes",
    )
    parser.add_argument("--api-url", help="loopback HomeMonitor API origin for optional raw-fallback verification")
    parser.add_argument("--interval", default="5m", help="interval used by the loaded stream aggregation config")
    parser.add_argument("--wait-seconds", type=int, default=660)
    parser.add_argument(
        "--check-late-window", action="store_true",
        help="verify on an isolated VM that a sample from a closed window does not enter a later rollup",
    )
    parser.add_argument(
        "--check-api-fallback", action="store_true",
        help="verify the HomeMonitor API returns a retained late raw sample omitted from its rollup",
    )
    args = parser.parse_args()
    if not args.confirm_disposable_vm:
        parser.error("--confirm-disposable-vm is required because this check writes synthetic samples")
    try:
        interval_ms = interval_milliseconds(args.interval)
    except ValueError:
        parser.error("interval is outside the allowed range")
    if not 1 <= args.wait_seconds <= 1200:
        parser.error("interval or wait-seconds is outside the allowed range")
    if args.check_late_window and interval_ms > 5 * 60 * 1000:
        parser.error("late-window check supports intervals up to 5m; use a throwaway VM with a shorter matching rule")
    if args.check_api_fallback and not args.api_url:
        parser.error("--check-api-fallback requires --api-url")
    if args.check_api_fallback and interval_ms > 5 * 60 * 1000:
        parser.error("API fallback check supports intervals up to 5m")
    base = local_origin(args.url)
    api_base = local_origin(args.api_url) if args.api_url else None
    suffix = f"{os.getpid():x}{time.time_ns() & 0xFFFFFF:x}"
    device = "synthetic-" + suffix
    gauge = "homemonitor_test_gauge_" + suffix
    counter = "homemonitor_test_counter_total_" + suffix
    replay_metric = "homemonitor_test_replay_" + suffix
    unit = "synthetic-unit"

    # Keep samples in the current or next fixed window. A fixed five-second
    # offset can cross into an already closed window for short CI intervals.
    base_timestamp = complete_window_baseline_timestamp_ms(int(time.time() * 1000), interval_ms)
    samples = [
        (gauge, "gauge", 10, base_timestamp),
        (gauge, "gauge", 20, base_timestamp + 1500),
        (gauge, "gauge", 5, base_timestamp + 3000),
        (gauge, "gauge", 15, base_timestamp + 4500),
        (counter, "counter", 100, base_timestamp + 1000),
        (counter, "counter", 110, base_timestamp + 2500),
        (counter, "counter", 5, base_timestamp + 4000),
        (counter, "counter", 8, base_timestamp + 5500),
    ]
    last_timestamp_by_metric: dict[str, int] = {}
    for metric, kind, value, timestamp in samples:
        previous_timestamp = last_timestamp_by_metric.get(metric)
        if needs_dedup_wait(previous_timestamp, timestamp):
            time.sleep(1.05)
        line = f'{metric}{{device="{device}",homemonitor_kind="{kind}",homemonitor_unit="{unit}"}} {value} {timestamp}\n'
        request(base, "/api/v1/import/prometheus", body=line.encode())
        last_timestamp_by_metric[metric] = timestamp

    # Test storage dedup on an unmatched raw series. Stream aggregation itself
    # has no exactly-once dedup guarantee, so retries are not mixed into rollups.
    replay_timestamp = base_timestamp + 7000
    replay_line = f'{replay_metric}{{device="{device}",homemonitor_kind="replay",homemonitor_unit="{unit}"}} 42 {replay_timestamp}\n'.encode()
    request(base, "/api/v1/import/prometheus", body=replay_line)
    request(base, "/api/v1/import/prometheus", body=replay_line)

    outputs = {
        "minimum": gauge + f":{args.interval}_by_device_homemonitor_kind_homemonitor_unit_min",
        "maximum": gauge + f":{args.interval}_by_device_homemonitor_kind_homemonitor_unit_max",
        "sum": gauge + f":{args.interval}_by_device_homemonitor_kind_homemonitor_unit_sum_samples",
        "count": gauge + f":{args.interval}_by_device_homemonitor_kind_homemonitor_unit_count_samples",
        "counter_delta": counter + f":{args.interval}_by_device_homemonitor_kind_homemonitor_unit_increase_prometheus",
    }
    expected = {"minimum": 5, "maximum": 20, "sum": 50, "count": 4, "counter_delta": 18}
    expected_identity = {
        "minimum": {"homemonitor_kind": "gauge", "homemonitor_unit": unit},
        "maximum": {"homemonitor_kind": "gauge", "homemonitor_unit": unit},
        "sum": {"homemonitor_kind": "gauge", "homemonitor_unit": unit},
        "count": {"homemonitor_kind": "gauge", "homemonitor_unit": unit},
        "counter_delta": {"homemonitor_kind": "counter", "homemonitor_unit": unit},
    }
    deadline = time.monotonic() + args.wait_seconds
    observed = {}
    while time.monotonic() < deadline:
        observed = {name: exported_values(base, metric, device, expected_identity[name]) for name, metric in outputs.items()}
        if all(observed[name] for name in outputs):
            break
        time.sleep(1)
    errors = []
    for name, wanted in expected.items():
        values = observed.get(name, [])
        actual = sum(values) if name in ("sum", "count", "counter_delta") else (min(values) if name == "minimum" and values else max(values) if values else math.nan)
        if not close(actual, wanted):
            errors.append(f"{name}: expected {wanted}, got {values}")
    raw_gauge = exported_points(base, gauge, device, {"homemonitor_kind": "gauge", "homemonitor_unit": unit})
    raw_counter = exported_points(base, counter, device, {"homemonitor_kind": "counter", "homemonitor_unit": unit})
    expected_gauge = sorted([
        (base_timestamp, 10.0),
        (base_timestamp + 1500, 20.0), (base_timestamp + 3000, 5.0), (base_timestamp + 4500, 15.0),
    ])
    expected_counter = sorted([
        (base_timestamp + 1000, 100.0),
        (base_timestamp + 2500, 110.0),
        (base_timestamp + 4000, 5.0), (base_timestamp + 5500, 8.0),
    ])
    if sorted(raw_gauge) != expected_gauge or sorted(raw_counter) != expected_counter:
        errors.append(f"raw samples were not kept: gauge={raw_gauge} counter={raw_counter}")
    raw_replay = exported_points(base, replay_metric, device, {"homemonitor_kind": "replay", "homemonitor_unit": unit})
    if raw_replay != [(replay_timestamp, 42.0)]:
        errors.append(f"storage did not deduplicate exact raw replay: {raw_replay}")
    if any(not observed[name] for name in outputs):
        errors.append(f"available metric names: {exported_metric_names(base)}")
        errors.append(f"stream aggregation self-metrics: {stream_aggr_metrics(base)}")

    late_observation = None
    if args.check_late_window or args.check_api_fallback:
        late_metric = gauge + "_late"
        now_ms = int(time.time() * 1000)
        baseline_target_ms = on_time_baseline_timestamp_ms(now_ms, interval_ms)
        while now_ms < baseline_target_ms:
            time.sleep(min(0.25, max(0.001, (baseline_target_ms - now_ms) / 1000)))
            now_ms = int(time.time() * 1000)
        baseline_timestamp = now_ms - 1
        late_timestamp = baseline_timestamp - 1
        baseline_line = f'{late_metric}{{device="{device}",homemonitor_kind="gauge",homemonitor_unit="{unit}"}} 1 {baseline_timestamp}\n'
        request(base, "/api/v1/import/prometheus", body=baseline_line.encode())
        wait_until = late_sample_after_closed_window_ms(now_ms, interval_ms)
        while int(time.time() * 1000) < wait_until:
            time.sleep(min(0.25, max(0.01, (wait_until - int(time.time() * 1000)) / 1000)))
        line = f'{late_metric}{{device="{device}",homemonitor_kind="gauge",homemonitor_unit="{unit}"}} 999 {late_timestamp}\n'
        request(base, "/api/v1/import/prometheus", body=line.encode())
        raw_deadline = time.monotonic() + args.wait_seconds
        raw_late = False
        while time.monotonic() < raw_deadline:
            raw_late = (late_timestamp, 999.0) in exported_points(base, late_metric, device)
            if raw_late:
                break
            time.sleep(1)
        if not raw_late:
            errors.append("late raw sample was not retained with its original timestamp")
        late_rollup = late_metric + f":{args.interval}_by_device_homemonitor_kind_homemonitor_unit_count_samples"
        deadline = time.monotonic() + args.wait_seconds
        rolled_values = []
        while time.monotonic() < deadline:
            rolled_values = exported_values(base, late_rollup, device, {"homemonitor_kind": "gauge", "homemonitor_unit": unit})
            if rolled_values:
                break
            time.sleep(1)
        if not rolled_values:
            errors.append("late-window acceptance produced no count rollup before timeout")
        elif not close(sum(rolled_values), 1):
            errors.append(f"closed-window late sample changed the on-time count rollup: {rolled_values}")
        api_fallback = None
        if args.check_api_fallback and api_base:
            api_fallback = api_contains_max(
                api_base, late_metric, device,
                late_timestamp - 20 * 60 * 1000, int(time.time() * 1000), 999,
            )
            if not api_fallback:
                errors.append("HomeMonitor API did not return the retained late raw sample through fallback")
        late_observation = {
            "raw_original_timestamp_retained": raw_late,
            "on_time_count_rollup": rolled_values,
            "api_raw_fallback_includes_late_max": api_fallback,
        }
    if errors:
        raise SystemExit("stream aggregation check failed: " + "; ".join(errors))
    print(json.dumps({"status": "pass", "device": device, "outputs": observed, "late_window": late_observation}, sort_keys=True))


if __name__ == "__main__":
    main()
